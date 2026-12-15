package lvm

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/types/known/emptypb"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/longhorn/types/pkg/generated/enginerpc"

	lhexec "github.com/longhorn/go-common-libs/exec"
	lhtypes "github.com/longhorn/go-common-libs/types"
	rpc "github.com/longhorn/types/pkg/generated/imrpc"
)

const (
	// VGOpaquePrefix names the volume groups Longhorn creates from empty block
	// devices.
	VGOpaquePrefix = "longhorn-vg-"
	// VGTag marks every volume group the local data engine created; it is
	// what makes a volume group a Longhorn disk.
	VGTag = "longhorn-local-data-engine"
	// DiskPathSeparator separates the block devices of a multi-device disk
	// path.
	DiskPathSeparator = ";"
	// DevicesFileName is persisted by the local IM under the host control path.
	DevicesFileName = "longhorn.devices"
	DevicesFilePath = "/etc/lvm/devices/" + DevicesFileName
	ThinPoolName    = "longhorn-thin-pool"

	ProvisioningModeThick = "thick"
	ProvisioningModeThin  = "thin"

	// ThinPoolReserveBytes is volume group capacity a thin disk keeps out of
	// the pool's data LV. lvcreate carves the pool's metadata LV and the
	// hidden pmspare LV out of it, and what remains stays free for growing
	// the metadata as the pool fills and for lvconvert --repair, which
	// rebuilds metadata into free extents. lvcreate's automatic metadata
	// sizing stays under about 1 GiB even for multi-TiB pools, and pmspare
	// mirrors the metadata LV, so 5 GiB leaves both room to more than
	// double while the pool's data takes every other extent of the group.
	ThinPoolReserveBytes int64 = 5 * 1024 * 1024 * 1024

	lvmDiskStateReady = "ready"

	// The local instance manager bind-mounts the host /dev into its mount
	// namespace. Let LVM synchronously manage device nodes there instead of
	// depending on host udev rules or udev cookie synchronization. LVM
	// serializes metadata updates per volume group through file locks in
	// locking_dir, and the instance manager's own /run is invisible to the
	// host, so the lock must live on the host's /run (mounted at /host) or
	// a host-side LVM command racing Longhorn's silently loses updates.
	// activation/monitoring is off so activating a pool or LV does not
	// register it with dmeventd, which would run its policy commands with
	// the container's lvm.conf instead of this configuration.
	lvmConfig = `devices { external_device_info_source = "none" } activation { udev_sync = 0 udev_rules = 0 monitoring = 0 } global { locking_dir = "/host/run/lock/lvm" }`
)

// normalizeProvisioningMode applies the API default: an unset mode means
// thick. Any other unknown value is rejected.
func normalizeProvisioningMode(mode string) (string, error) {
	if mode == "" {
		return ProvisioningModeThick, nil
	}
	if !IsProvisioningMode(mode) {
		return "", errors.Errorf("invalid local provisioning mode %q", mode)
	}
	return mode, nil
}

func IsProvisioningMode(mode string) bool {
	switch mode {
	case ProvisioningModeThick, ProvisioningModeThin:
		return true
	default:
		return false
	}
}

func IsThinProvisioningMode(mode string) bool {
	return mode == ProvisioningModeThin
}

// lvmOperationLock serializes the operations that change LVM state. Every
// operation is a multi-command read-check-write sequence, and LVM's own
// locking only serializes individual commands, so concurrent gRPC calls (a
// manager retry racing the original, for instance) could interleave: a
// rollback could remove devices-file entries a concurrent creation just
// started using, and two engine creations could both pass the attachment
// check and tag the same replica twice.
var lvmOperationLock sync.Mutex

type Disk struct {
	executor       lhexec.ExecuteInterface
	metricsSampler *KernelBlockMetricsSampler
	deviceNumbers  deviceNumbersFunc
	readDeviceHead headReaderFunc
}

func NewDisk() Disk {
	return Disk{
		executor:       NewExecutor(),
		metricsSampler: NewKernelBlockMetricsSampler(),
		deviceNumbers:  lookupDeviceNumbers,
		readDeviceHead: readDeviceStart,
	}
}

// deviceNumbersFunc reports the major and minor numbers of the block device a
// path names, following symlinks. found is false whenever the path does not
// name a block device: nothing there, or a directory or other non-device file
// (an active volume group's /dev/<vg> is a directory of LV links).
// parseDiskPath rejects such an element, while parseDiskPathForDeletion
// keeps it as a vanished device whose entry can still leave the devices
// file.
type deviceNumbersFunc func(devPath string) (major, minor int64, found bool, err error)

func lookupDeviceNumbers(devPath string) (int64, int64, bool, error) {
	var stat unix.Stat_t
	if err := unix.Stat(devPath, &stat); err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) {
			return 0, 0, false, nil
		}
		return 0, 0, false, errors.Wrapf(err, "failed to stat device %v", devPath)
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFBLK {
		return 0, 0, false, nil
	}
	return int64(unix.Major(uint64(stat.Rdev))), int64(unix.Minor(uint64(stat.Rdev))), true, nil
}

// headReaderFunc reads up to n bytes from the start of a device. A device
// shorter than n yields what it holds.
type headReaderFunc func(devPath string, n int) ([]byte, error)

func readDeviceStart(devPath string, n int) ([]byte, error) {
	device, err := os.Open(devPath)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to open device %v", devPath)
	}
	defer func() {
		if closeErr := device.Close(); closeErr != nil {
			logrus.WithError(closeErr).Warnf("Failed to close device %v", devPath)
		}
	}()
	head := make([]byte, n)
	read, err := io.ReadFull(device, head)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		return nil, errors.Wrapf(err, "failed to read the start of device %v", devPath)
	}
	return head[:read], nil
}

// InitializeDevicesFile creates the devices file when it does not already exist.
func InitializeDevicesFile() error {
	created, err := createDevicesFileIfMissing(DevicesFilePath)
	if err != nil {
		return err
	}
	log := logrus.WithField("devicesFile", DevicesFilePath)
	if created {
		log.Info("Created LVM devices file")
	} else {
		log.Info("Using existing LVM devices file")
	}
	return nil
}

func createDevicesFileIfMissing(path string) (bool, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if os.IsExist(err) {
		return false, nil
	}
	if err != nil {
		return false, errors.Wrapf(err, "failed to create LVM devices file %v", path)
	}
	if err := file.Close(); err != nil {
		return false, errors.Wrapf(err, "failed to close LVM devices file %v", path)
	}
	return true, nil
}

// CommandArgs limits an LVM command to Longhorn's persistent devices file,
// makes its device-node management independent of udev, and takes the LVM
// locks where the host takes them.
func CommandArgs(args ...string) []string {
	return append([]string{"--devicesfile", DevicesFileName, "--config", lvmConfig}, args...)
}

func newVGName() string {
	return VGOpaquePrefix + strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
}

// VGNameForDiskUUID resolves the volume group a Longhorn disk UUID names. The
// disk UUID of a local data engine disk is the UUID of its volume group.
func VGNameForDiskUUID(executor lhexec.ExecuteInterface, diskUUID string) (string, error) {
	vg, err := getVGByUUID(executor, diskUUID)
	if err != nil {
		return "", err
	}
	if vg == nil {
		return "", errors.Errorf("cannot find volume group %v", diskUUID)
	}
	return vg.Name, nil
}

// getVGByUUID returns the volume group with that UUID, or nil when none is
// visible through the devices file.
func getVGByUUID(executor lhexec.ExecuteInterface, vgUUID string) (*lvmVG, error) {
	if !isValidLVMUUID(vgUUID) {
		return nil, errors.Errorf("invalid volume group UUID %q", vgUUID)
	}
	vgs, err := queryVGs(executor, "vg_uuid="+vgUUID)
	if err != nil {
		return nil, err
	}
	switch len(vgs) {
	case 0:
		return nil, nil
	case 1:
		return &vgs[0], nil
	default:
		return nil, errors.Errorf("volume group UUID %v matched several volume groups", vgUUID)
	}
}

// ensureThinPool brings a thin disk's volume group to a healthy managed thin
// pool: it keeps a valid existing pool active, recreates an invalid pool that
// holds no thin volume, and creates the pool when the group has none. pool is
// the group's current pool, or nil, as the caller found it.
func ensureThinPool(executor lhexec.ExecuteInterface, vg *lvmVG, pool *LogicalVolume) (*LogicalVolume, error) {
	if pool != nil {
		validationErr := validateThinPool(pool)
		if validationErr == nil {
			return ensureThinPoolActive(executor, pool)
		}
		if err := removeThinPoolIfUnused(executor, vg.Name); err != nil {
			return nil, errors.Wrapf(err, "%v; failed to remove the empty thin pool", validationErr)
		}
		remaining, err := GetLogicalVolume(executor, vg.Name, ThinPoolName)
		if err != nil {
			return nil, err
		}
		if remaining != nil {
			// The pool holds thin volumes, so it cannot be recreated. Keep
			// the disk and its volumes usable; creating new replicas on it
			// fails with the same validation error until it is resolved.
			logrus.WithError(validationErr).WithField("vgName", vg.Name).Warn("Keeping a thin pool that holds thin volumes but fails validation")
			return remaining, nil
		}
		// lvremove released the removed pool's extents, so vg.Free is stale
		// and the new pool would be undersized or fail the reserve check.
		if vg, err = requireVG(executor, vg.Name); err != nil {
			return nil, err
		}
	}
	return createThinPool(executor, vg)
}

func createThinPool(executor lhexec.ExecuteInterface, vg *lvmVG) (*LogicalVolume, error) {
	poolDataSize := ((vg.Free - ThinPoolReserveBytes) / vg.ExtentSize) * vg.ExtentSize
	if poolDataSize <= 0 {
		return nil, errors.Errorf("volume group %v has %v bytes free, not enough to retain the %v-byte thin-pool reserve", vg.Name, vg.Free, ThinPoolReserveBytes)
	}

	if _, err := executor.Execute(nil, "lvcreate", CommandArgs(
		"-y", "--type", "thin-pool", "-n", ThinPoolName,
		"-L", fmt.Sprintf("%vb", poolDataSize), "--zero", "y", vg.Name), lhtypes.ExecuteDefaultTimeout); err != nil {
		return nil, errors.Wrapf(err, "failed to create thin pool %v/%v", vg.Name, ThinPoolName)
	}

	pool, err := GetLogicalVolume(executor, vg.Name, ThinPoolName)
	if err != nil {
		return nil, err
	}
	if pool == nil {
		return nil, errors.Errorf("thin pool %v/%v is absent after creation", vg.Name, ThinPoolName)
	}
	if err := validateThinPool(pool); err != nil {
		return nil, err
	}
	logrus.WithFields(logrus.Fields{
		"dataSize": pool.Size,
		"vgName":   vg.Name,
	}).Info("Created local data engine thin pool")
	return pool, nil
}

// ensureThinPoolActive activates a managed thin pool that is inactive and
// returns its refreshed report. The kernel maintains a pool's usage only
// while the pool is active: lvs reports an empty data_percent for an
// inactive pool, which would be read as an empty pool and advertise the
// disk's full capacity. Autoactivation is off for the whole volume group, so
// after a node reboot the pool stays inactive until Longhorn activates it
// here. Activating a pool does not activate the thin volumes inside it, so
// detached replicas stay down.
func ensureThinPoolActive(executor lhexec.ExecuteInterface, pool *LogicalVolume) (*LogicalVolume, error) {
	if pool.Active {
		return pool, nil
	}
	if err := activateLogicalVolume(executor, pool.VGName, pool.Name); err != nil {
		return nil, err
	}
	refreshed, err := GetLogicalVolume(executor, pool.VGName, pool.Name)
	if err != nil {
		return nil, err
	}
	if refreshed == nil || !refreshed.Active {
		return nil, errors.Errorf("thin pool %v/%v is not active after activation", pool.VGName, pool.Name)
	}
	logrus.WithField("vgName", pool.VGName).Info("Activated the local data engine thin pool to read its usage")
	return refreshed, nil
}

// removeThinPoolIfUnused removes a managed thin pool that holds no thin
// volume, while ensureThinPool recreates an invalid pool.
func removeThinPoolIfUnused(executor lhexec.ExecuteInterface, vgName string) error {
	lvs, err := listVGLogicalVolumes(executor, vgName)
	if err != nil {
		return err
	}
	var pool *LogicalVolume
	for i := range lvs {
		if lvs[i].IsThinVolume() {
			return nil
		}
		if lvs[i].Name == ThinPoolName {
			pool = &lvs[i]
		}
	}
	if pool == nil {
		return nil
	}
	if !pool.IsThinPool() {
		return errors.Errorf("refusing to remove unmanaged logical volume %v/%v", vgName, ThinPoolName)
	}
	if _, err := executor.Execute(nil, "lvremove", CommandArgs("-y", vgName+"/"+ThinPoolName), lhtypes.ExecuteDefaultTimeout); err != nil {
		return errors.Wrapf(err, "failed to remove empty thin pool %v/%v", vgName, ThinPoolName)
	}
	logrus.WithField("vgName", vgName).Info("Deleted empty local data engine thin pool")
	return nil
}

func validateThinPool(pool *LogicalVolume) error {
	if !pool.IsThinPool() {
		return errors.Errorf("logical volume %v/%v is not the expected thin pool", pool.VGName, pool.Name)
	}
	zeroed := len(pool.Attr) > 7 && pool.Attr[7] == 'z'
	if !zeroed {
		return errors.Errorf("thin pool %v/%v has zeroing disabled", pool.VGName, pool.Name)
	}
	return nil
}

// diskPath is a parsed local data engine disk path: the block devices that
// form, or are to form, one volume group.
type diskPath struct {
	devices []diskDevice
}

type diskDevice struct {
	path  string
	major int64
	minor int64
}

func (dp *diskPath) String() string {
	return joinDevicePaths(dp.devices)
}

func (dp *diskPath) devicePaths() []string {
	paths := make([]string, 0, len(dp.devices))
	for _, device := range dp.devices {
		paths = append(paths, device.path)
	}
	return paths
}

// parseDiskPath accepts `dev[;dev...]`, where every element is an absolute
// block device path.
func (ops Disk) parseDiskPath(path string) (*diskPath, error) {
	var elements []string
	for _, element := range strings.Split(path, DiskPathSeparator) {
		if element = strings.TrimSpace(element); element != "" {
			elements = append(elements, element)
		}
	}
	if len(elements) == 0 {
		return nil, errors.New("disk path is required")
	}

	dp := &diskPath{}
	for _, element := range elements {
		major, minor, found, err := ops.deviceNumbers(element)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, errors.Errorf("%v in disk path %v is not a block device", element, path)
		}
		if !filepath.IsAbs(element) {
			return nil, errors.Errorf("device path %v in disk path %v must be an absolute path", element, path)
		}
		dp.devices = append(dp.devices, diskDevice{path: element, major: major, minor: minor})
	}
	return dp, nil
}

// lvmVG is the vgs report of one volume group.
type lvmVG struct {
	Name           string
	UUID           string
	Tags           []string
	LVCount        int
	Size           int64
	Free           int64
	ExtentSize     int64
	MissingPVCount int
}

// lvmVGFields is the vgs report queryVGs parses; parseVolumeGroup follows its
// order.
const lvmVGFields = "vg_name,vg_uuid,vg_tags,lv_count,vg_size,vg_free,vg_extent_size,vg_missing_pv_count"

// managedByLonghorn reports whether the local data engine owns the volume
// group, which it marks with a tag.
func (vg *lvmVG) managedByLonghorn() bool {
	return slices.Contains(vg.Tags, VGTag)
}

func queryVGs(executor lhexec.ExecuteInterface, selection string) ([]lvmVG, error) {
	args := []string{"--noheadings", "--units", "b", "--nosuffix", "--separator", ";"}
	if selection != "" {
		args = append(args, "--select", selection)
	}
	args = append(args, "-o", lvmVGFields)
	output, err := executor.Execute(nil, "vgs", CommandArgs(args...), lhtypes.ExecuteDefaultTimeout)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to list volume groups")
	}
	vgs := []lvmVG{}
	for _, line := range strings.Split(output, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		vg, err := parseVolumeGroup(line)
		if err != nil {
			return nil, err
		}
		vgs = append(vgs, *vg)
	}
	return vgs, nil
}

func parseVolumeGroup(output string) (*lvmVG, error) {
	fields := strings.Split(strings.TrimSpace(output), ";")
	if len(fields) != 8 {
		return nil, errors.Errorf("unexpected volume-group output: %v", output)
	}
	for i := range fields {
		fields[i] = strings.TrimSpace(fields[i])
	}
	vg := &lvmVG{Name: fields[0], UUID: fields[1], Tags: parseLVMTags(fields[2])}
	var err error
	if vg.LVCount, err = strconv.Atoi(fields[3]); err != nil {
		return nil, errors.Wrapf(err, "failed to parse the logical volume count of volume group %v", vg.Name)
	}
	if vg.Size, err = strconv.ParseInt(fields[4], 10, 64); err != nil {
		return nil, errors.Wrapf(err, "failed to parse the size of volume group %v", vg.Name)
	}
	if vg.Free, err = strconv.ParseInt(fields[5], 10, 64); err != nil {
		return nil, errors.Wrapf(err, "failed to parse the free size of volume group %v", vg.Name)
	}
	if vg.ExtentSize, err = strconv.ParseInt(fields[6], 10, 64); err != nil || vg.ExtentSize <= 0 {
		return nil, errors.Errorf("failed to parse the extent size of volume group %v: %v", vg.Name, fields[6])
	}
	if vg.MissingPVCount, err = strconv.Atoi(fields[7]); err != nil {
		return nil, errors.Wrapf(err, "failed to parse the missing physical volume count of volume group %v", vg.Name)
	}
	return vg, nil
}

// getVG returns the volume group of that name, or nil when none is visible
// through the devices file.
func getVG(executor lhexec.ExecuteInterface, name string) (*lvmVG, error) {
	if !isValidLVMName(name) {
		return nil, errors.Errorf("invalid volume group name %q", name)
	}
	vgs, err := queryVGs(executor, "vg_name="+name)
	if err != nil {
		return nil, err
	}
	if len(vgs) == 0 {
		return nil, nil
	}
	return &vgs[0], nil
}

// requireVG returns the volume group of that name, or an error when it is not
// visible through the devices file.
func requireVG(executor lhexec.ExecuteInterface, name string) (*lvmVG, error) {
	vg, err := getVG(executor, name)
	if err != nil {
		return nil, err
	}
	if vg == nil {
		return nil, errors.Errorf("cannot find volume group %v", name)
	}
	return vg, nil
}

// resolveVG finds the volume group a disk path refers to: the one the block
// devices' physical volumes belong to. It returns nil when the path refers to
// no volume group yet.
func (ops Disk) resolveVG(dp *diskPath) (*lvmVG, error) {
	vg, _, err := ops.resolveDisk(dp)
	return vg, err
}

// errDiskPathMismatch reports a disk path whose devices only partly overlap
// the physical volumes of the volume group they resolve to: acting on that
// group would act on a different disk than the path names.
var errDiskPathMismatch = errors.New("the disk path does not list exactly the devices of the volume group")

// resolveDisk is resolveVG that also returns the physical volumes of the
// volume group it found. A disk path must name exactly the volume group's
// devices: a partial overlap wraps errDiskPathMismatch, or a subset path
// could resolve to, and act on, another disk's volume group.
func (ops Disk) resolveDisk(dp *diskPath) (*lvmVG, []lvmPV, error) {
	pvs, err := ops.queryPhysicalVolumes("")
	if err != nil {
		return nil, nil, err
	}
	vgName, err := commonVGName(pvs, dp.devices)
	if err != nil || vgName == "" {
		return nil, nil, err
	}
	vg, err := getVG(ops.executor, vgName)
	if err != nil || vg == nil {
		return nil, nil, err
	}
	members := []lvmPV{}
	for _, pv := range pvs {
		if pv.VGName == vgName {
			members = append(members, pv)
		}
	}
	if mismatch := diskDevicesMismatch(dp.devices, members); mismatch != "" {
		return nil, nil, errors.Wrapf(errDiskPathMismatch, "devices %v resolve to volume group %v, but %v", joinDevicePaths(dp.devices), vgName, mismatch)
	}
	return vg, members, nil
}

// diskDevicesMismatch describes how the requested devices differ from the
// volume group's physical volumes, empty when they are exactly the same set.
func diskDevicesMismatch(devices []diskDevice, pvs []lvmPV) string {
	matched := make([]bool, len(pvs))
	var missing []string
	for _, device := range devices {
		found := false
		for i := range pvs {
			if !matched[i] && findPV(pvs[i:i+1], device) != nil {
				matched[i] = true
				found = true
				break
			}
		}
		if !found {
			missing = append(missing, device.path)
		}
	}
	var extra []string
	for i := range pvs {
		if !matched[i] {
			extra = append(extra, pvs[i].Path)
		}
	}
	var parts []string
	if len(missing) > 0 {
		parts = append(parts, fmt.Sprintf("%v are not among its physical volumes", strings.Join(missing, DiskPathSeparator)))
	}
	if len(extra) > 0 {
		parts = append(parts, fmt.Sprintf("it also spans %v", strings.Join(extra, DiskPathSeparator)))
	}
	return strings.Join(parts, " and ")
}

// commonVGName is the volume group the devices' physical volumes belong to,
// empty when none of them is in a volume group; devices in different groups
// are an error.
func commonVGName(pvs []lvmPV, devices []diskDevice) (string, error) {
	vgName := ""
	for _, device := range devices {
		pv := findPV(pvs, device)
		if pv == nil || pv.VGName == "" {
			continue
		}
		if vgName != "" && vgName != pv.VGName {
			return "", errors.Errorf("devices %v belong to different volume groups %v and %v", joinDevicePaths(devices), vgName, pv.VGName)
		}
		vgName = pv.VGName
	}
	return vgName, nil
}

func joinDevicePaths(devices []diskDevice) string {
	paths := make([]string, 0, len(devices))
	for _, device := range devices {
		paths = append(paths, device.path)
	}
	return strings.Join(paths, DiskPathSeparator)
}

func (ops Disk) Create(req *rpc.DiskCreateRequest) (*rpc.Disk, error) {
	lvmOperationLock.Lock()
	defer lvmOperationLock.Unlock()

	dp, err := ops.parseDiskPath(req.DiskPath)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, err.Error())
	}
	mode, err := normalizeProvisioningMode(req.ProvisioningMode)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, err.Error())
	}

	vg, existed, undo, err := ops.createVolumeGroup(dp.devices)
	if err != nil {
		return nil, err
	}
	pool, err := ops.ensureProvisioningMode(vg, mode)
	if err != nil {
		// A volume group this call created is undone again, so the next
		// registration attempt starts clean instead of finding a
		// half-registered group.
		if undo != nil {
			logrus.WithField("vgName", vg.Name).Warn("Undoing the disk registration after settling its provisioning mode failed")
			undo()
		}
		return nil, err
	}
	if existed {
		// A disk registered again after the node resource was lost still holds
		// the volumes of attached engines; bring them back as a restart does.
		if err := ActivateAttachedLogicalVolumes(ops.executor); err != nil {
			logrus.WithError(err).WithField("vgName", vg.Name).Warn("Failed to reactivate every attached local replica of a re-registered disk")
		}
	}

	diskInfo, err := ops.getDiskInfo(vg, pool, req.DiskName, req.DiskPath)
	if err == nil {
		logrus.WithFields(logrus.Fields{
			"diskName":         req.DiskName,
			"diskPath":         req.DiskPath,
			"existed":          existed,
			"provisioningMode": mode,
			"vgName":           vg.Name,
			"vgUUID":           vg.UUID,
		}).Info("Registered LVM disk")
	}
	return diskInfo, err
}

// ensureProvisioningMode settles a registered volume group into the disk's
// immutable provisioning mode and returns its thin pool: a thin disk's volume
// group carries the managed thin pool for the disk's whole life, a thick
// disk's never does. A volume group whose contents contradict the requested
// mode belonged to a disk of the other mode and is rejected rather than
// converted.
func (ops Disk) ensureProvisioningMode(vg *lvmVG, mode string) (*LogicalVolume, error) {
	lvs, err := listVGLogicalVolumes(ops.executor, vg.Name)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	var pool *LogicalVolume
	hasOtherLVs := false
	for i := range lvs {
		if lvs[i].Name == ThinPoolName {
			pool = &lvs[i]
		} else {
			hasOtherLVs = true
		}
	}
	if !IsThinProvisioningMode(mode) {
		if pool != nil {
			return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "volume group %v carries the managed thin pool %v; it cannot be registered as a thick disk", vg.Name, ThinPoolName)
		}
		return nil, nil
	}
	if pool == nil && hasOtherLVs {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "volume group %v holds thick logical volumes; it cannot be registered as a thin disk", vg.Name)
	}
	pool, err = ensureThinPool(ops.executor, vg, pool)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	return pool, nil
}

// createVolumeGroup turns empty block devices into one tagged volume group.
// Devices that already form one Longhorn volume group are returned as they
// are, so registration is idempotent. On a partial failure the physical
// volumes and devices-file entries this call added are removed again. When a
// volume group was created, undo removes it again, for the caller's own
// later failures.
func (ops Disk) createVolumeGroup(devices []diskDevice) (vg *lvmVG, existed bool, undo func(), err error) {
	paths := strings.Split(joinDevicePaths(devices), DiskPathSeparator)
	// Only what this call changed is undone when it fails: devices already
	// listed in the devices file may back a volume group that is in use.
	var added, created []string
	rollback := func() {
		for _, path := range created {
			if _, err := ops.executor.Execute(nil, "pvremove", CommandArgs("-y", path), lhtypes.ExecuteDefaultTimeout); err != nil {
				logrus.WithError(err).Warnf("Failed to remove the physical volume label from %v while undoing disk creation", path)
			}
		}
		ops.forgetDevices(added)
	}
	// lvmdevices --adddev also succeeds for a device that is already listed,
	// so remember which devices the devices file held before this call: their
	// entries may back a volume group in use and must survive a rollback.
	listed, err := ops.queryPhysicalVolumes("")
	if err != nil {
		return nil, false, nil, grpcstatus.Errorf(grpccodes.Internal, "failed to inspect the physical volumes of %v: %v", joinDevicePaths(devices), err)
	}
	for _, device := range devices {
		if err := ops.addDevice(device.path); err != nil {
			rollback()
			return nil, false, nil, grpcstatus.Error(grpccodes.Internal, err.Error())
		}
		if findPV(listed, device) == nil {
			added = append(added, device.path)
		}
	}

	pvs, err := ops.queryPhysicalVolumes("")
	if err != nil {
		rollback()
		return nil, false, nil, grpcstatus.Errorf(grpccodes.Internal, "failed to inspect the physical volumes of %v: %v", joinDevicePaths(devices), err)
	}
	vgName, err := commonVGName(pvs, devices)
	if err != nil {
		rollback()
		return nil, false, nil, grpcstatus.Error(grpccodes.FailedPrecondition, err.Error())
	}
	var toCreate, members []string
	for _, device := range devices {
		switch pv := findPV(pvs, device); {
		case pv == nil:
			toCreate = append(toCreate, device.path)
		case pv.VGName == "":
			// A physical volume left behind by an interrupted creation; it is
			// reused instead of being labelled again.
		default:
			members = append(members, device.path)
		}
	}

	if vgName != "" {
		existing, err := requireVG(ops.executor, vgName)
		if err != nil {
			// The volume group vanished under the call; the rollback still
			// holds every entry this call listed, foreign members included.
			rollback()
			return nil, false, nil, grpcstatus.Error(grpccodes.Internal, err.Error())
		}
		if !existing.managedByLonghorn() {
			// Keeping the devices listed would make the foreign volume group
			// and its logical volumes visible to every later LVM command.
			ops.forgetDevices(paths)
			return nil, false, nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "devices %v belong to volume group %v, which Longhorn does not manage", joinDevicePaths(devices), vgName)
		}
		// From here the volume group is Longhorn's: entries that back it are
		// never dropped from the devices file, whether or not this call
		// listed them.
		added = slices.DeleteFunc(added, func(path string) bool { return !slices.Contains(toCreate, path) })
		if len(members) != len(devices) {
			rollback()
			return nil, false, nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "devices %v already belong to volume group %v, but %v do not; devices cannot be added to a registered volume group", strings.Join(members, DiskPathSeparator), vgName, strings.Join(toCreate, DiskPathSeparator))
		}
		vgPVCount := 0
		for _, pv := range pvs {
			if pv.VGName == vgName {
				vgPVCount++
			}
		}
		if vgPVCount != len(members) {
			rollback()
			return nil, false, nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "volume group %v spans more devices than the disk path %v lists", vgName, joinDevicePaths(devices))
		}
		return existing, true, nil, nil
	}

	// Nothing on these devices belongs to a volume group yet. Refuse any
	// device that is not empty before touching the others.
	for _, path := range toCreate {
		if err := ops.verifyDeviceEmpty(path); err != nil {
			rollback()
			return nil, false, nil, grpcstatus.Error(grpccodes.InvalidArgument, err.Error())
		}
	}
	for _, path := range toCreate {
		if _, err := ops.executor.Execute(nil, "pvcreate", CommandArgs(path), lhtypes.ExecuteDefaultTimeout); err != nil {
			rollback()
			return nil, false, nil, grpcstatus.Errorf(grpccodes.Internal, "failed to create physical volume on %v: %v", path, err)
		}
		created = append(created, path)
	}

	vgName = newVGName()
	// Autoactivation is disabled for the whole volume group, which covers
	// thick LVs, the thin pool and thin LVs (which cannot carry the flag
	// individually): host boot-time autoactivation must not bring detached
	// replicas back; ActivateAttachedLogicalVolumes reactivates selectively.
	args := []string{"--addtag", VGTag, "--setautoactivation", "n", vgName}
	if _, err := ops.executor.Execute(nil, "vgcreate", CommandArgs(append(args, paths...)...), lhtypes.ExecuteDefaultTimeout); err != nil {
		rollback()
		return nil, false, nil, grpcstatus.Errorf(grpccodes.Internal, "failed to create volume group %v on %v: %v", vgName, joinDevicePaths(devices), err)
	}
	vg, err = requireVG(ops.executor, vgName)
	if err != nil {
		return nil, false, nil, grpcstatus.Errorf(grpccodes.Internal, "volume group %v is absent after creation: %v", vgName, err)
	}
	logrus.WithFields(logrus.Fields{
		"devices": paths,
		"vgName":  vgName,
	}).Info("Created volume group")
	undo = func() {
		if _, err := ops.executor.Execute(nil, "vgremove", CommandArgs("-y", vgName), lhtypes.ExecuteDefaultTimeout); err != nil {
			logrus.WithError(err).Warnf("Failed to remove volume group %v while undoing disk registration", vgName)
			return
		}
		rollback()
	}
	return vg, false, undo, nil
}

func (ops Disk) Delete(req *rpc.DiskDeleteRequest) (*emptypb.Empty, error) {
	lvmOperationLock.Lock()
	defer lvmOperationLock.Unlock()

	// The UUID is the disk's identity; the path only locates a disk that was
	// registered without ever becoming ready, and may name devices that no
	// longer exist.
	vg, dp, err := ops.resolveDiskForDeletion(req)
	if err != nil {
		return nil, err
	}
	if vg == nil {
		// The volume group is gone, but a deletion that failed between
		// vgremove and its per-PV cleanup may have left physical volume
		// labels with no group on the devices. The retry strips those
		// orphans off before their entries leave the devices file, so the
		// disk ends with no PV signatures either way.
		if dp != nil {
			pvs, err := ops.queryPhysicalVolumes("")
			if err != nil {
				return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
			}
			for _, device := range dp.devices {
				pv := findPV(pvs, device)
				if pv == nil || pv.VGName != "" {
					continue
				}
				if _, err := ops.executor.Execute(nil, "pvremove", CommandArgs("-y", pv.Path), lhtypes.ExecuteDefaultTimeout); err != nil {
					return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to remove orphan physical volume %v: %v", pv.Path, err)
				}
			}
			ops.forgetDevices(dp.devicePaths())
		}
		logrus.WithFields(logrus.Fields{
			"diskName": req.DiskName,
			"diskPath": req.DiskPath,
			"diskUUID": req.DiskUuid,
		}).Info("Nothing left to remove for the LVM disk")
		return &emptypb.Empty{}, nil
	}
	if !vg.managedByLonghorn() {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "volume group %v is not managed by Longhorn, refusing to remove it", vg.Name)
	}

	lvs, err := listVGLogicalVolumes(ops.executor, vg.Name)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	for _, lv := range lvs {
		if !lv.IsThinPool() {
			return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "cannot remove disk %v while volume group %v contains logical volume %v", req.DiskName, vg.Name, lv.Name)
		}
	}
	for _, lv := range lvs {
		// Only the managed thin pool is left, holding no thin volume any more.
		if _, err := ops.executor.Execute(nil, "lvremove", CommandArgs("-y", vg.Name+"/"+lv.Name), lhtypes.ExecuteDefaultTimeout); err != nil {
			return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to remove empty thin pool %v/%v: %v", vg.Name, lv.Name, err)
		}
	}
	pvs, err := ops.listVGPhysicalVolumes(vg.Name)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}

	if _, err := ops.executor.Execute(nil, "vgremove", CommandArgs("-y", vg.Name), lhtypes.ExecuteDefaultTimeout); err != nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to remove volume group %v: %v", vg.Name, err)
	}
	for _, pv := range pvs {
		if pv.Major <= 0 {
			// The physical volume's device is missing and vgremove -y
			// skipped it: there is nothing to pvremove, and the devices-file
			// entry can only go by PVID, or a returning device would show up
			// as a fragment of the deleted volume group. pvs reports such a
			// PV as "[unknown]" with device numbers 0;0 (blank on other
			// versions, parsed as -1); a present device never has block
			// major 0.
			if err := ops.removeDeviceByPVID(pv.UUID); err != nil {
				return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
			}
			continue
		}
		if _, err := ops.executor.Execute(nil, "pvremove", CommandArgs("-y", pv.Path), lhtypes.ExecuteDefaultTimeout); err != nil {
			return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to remove physical volume %v: %v", pv.Path, err)
		}
		if err := ops.removeDevice(pv.Path); err != nil {
			return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
		}
	}
	logrus.WithFields(logrus.Fields{
		"diskName": req.DiskName,
		"diskPath": req.DiskPath,
		"vgName":   vg.Name,
		"vgUUID":   vg.UUID,
	}).Info("Deleted LVM disk")
	return &emptypb.Empty{}, nil
}

// parseDiskPathForDeletion parses a disk path for deletion. Deletion must
// still work when the path's devices have disappeared, so elements that are
// no longer block devices are kept as device paths, whose entries can still
// leave the devices file, instead of failing the parse.
func (ops Disk) parseDiskPathForDeletion(path string) (*diskPath, error) {
	dp, err := ops.parseDiskPath(path)
	if err == nil {
		return dp, nil
	}
	var devices []diskDevice
	for _, element := range strings.Split(path, DiskPathSeparator) {
		if element = strings.TrimSpace(element); element == "" {
			continue
		}
		if !filepath.IsAbs(element) {
			return nil, errors.Errorf("%v in disk path %v is not an absolute device path", element, path)
		}
		major, minor, found, err := ops.deviceNumbers(element)
		if err != nil {
			return nil, err
		}
		if !found {
			// The device is gone. The sentinel numbers match no physical
			// volume, while the path can still leave the devices file.
			major, minor = -1, -1
		}
		devices = append(devices, diskDevice{path: element, major: major, minor: minor})
	}
	if len(devices) == 0 {
		return nil, errors.New("disk path is required")
	}
	return &diskPath{devices: devices}, nil
}

// resolveDiskForDeletion finds the volume group a deletion request refers to:
// by UUID when the request carries one, otherwise by path. It returns a nil
// volume group when nothing is left to remove, with the parsed path when the
// path could be parsed.
func (ops Disk) resolveDiskForDeletion(req *rpc.DiskDeleteRequest) (*lvmVG, *diskPath, error) {
	var dp *diskPath
	if req.DiskPath != "" {
		parsed, err := ops.parseDiskPathForDeletion(req.DiskPath)
		if err != nil {
			if req.DiskUuid == "" {
				return nil, nil, grpcstatus.Error(grpccodes.InvalidArgument, err.Error())
			}
			logrus.WithError(err).Debugf("Ignoring the path of disk %v, which is deleted by UUID %v", req.DiskName, req.DiskUuid)
		} else {
			dp = parsed
		}
	}
	if req.DiskUuid == "" {
		if dp == nil {
			return nil, nil, nil
		}
		vg, err := ops.resolveVG(dp)
		if err != nil {
			if errors.Is(err, errDiskPathMismatch) {
				return nil, nil, grpcstatus.Error(grpccodes.NotFound, err.Error())
			}
			return nil, nil, grpcstatus.Error(grpccodes.Internal, err.Error())
		}
		return vg, dp, nil
	}
	if !isValidLVMUUID(req.DiskUuid) {
		return nil, nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid disk UUID %q", req.DiskUuid)
	}
	vg, err := getVGByUUID(ops.executor, req.DiskUuid)
	if err != nil {
		return nil, nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if vg != nil || dp == nil {
		return vg, dp, nil
	}
	// The disk's volume group is gone. Its devices may meanwhile back another
	// volume group, which must not lose its devices-file entries.
	other, err := ops.resolveVG(dp)
	if err != nil {
		if errors.Is(err, errDiskPathMismatch) {
			return nil, nil, grpcstatus.Error(grpccodes.FailedPrecondition, err.Error())
		}
		return nil, nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if other != nil {
		return nil, nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "disk %v has UUID %v but its path %v belongs to volume group %v (%v)", req.DiskName, req.DiskUuid, req.DiskPath, other.Name, other.UUID)
	}
	return nil, dp, nil
}

func (ops Disk) Get(req *rpc.DiskGetRequest) (*rpc.Disk, error) {
	// Get changes LVM state too: it activates the thin pool to read its
	// usage.
	lvmOperationLock.Lock()
	defer lvmOperationLock.Unlock()

	dp, err := ops.parseDiskPath(req.DiskPath)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, err.Error())
	}
	vg, err := ops.resolveVG(dp)
	if err != nil {
		if errors.Is(err, errDiskPathMismatch) {
			// Longhorn owns the volume group, so its devices diverging from
			// the path means it was modified on the host, which is not
			// supported.
			return nil, grpcstatus.Error(grpccodes.FailedPrecondition, err.Error())
		}
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if vg == nil || !vg.managedByLonghorn() {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find a managed volume group for %v", req.DiskPath)
	}
	pool, err := GetLogicalVolume(ops.executor, vg.Name, ThinPoolName)
	if err != nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to inspect thin pool in volume group %v: %v", vg.Name, err)
	}
	if pool != nil && pool.IsThinPool() {
		if pool, err = ensureThinPoolActive(ops.executor, pool); err != nil {
			return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to activate thin pool in volume group %v: %v", vg.Name, err)
		}
	}
	return ops.getDiskInfo(vg, pool, req.DiskName, req.DiskPath)
}

// Metrics reports the I/O of the disk's volume group as the sum over its
// physical volumes' block devices.
func (ops Disk) Metrics(req *rpc.DiskGetRequest) (*rpc.DiskMetricsGetReply, error) {
	dp, err := ops.parseDiskPath(req.DiskPath)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, err.Error())
	}
	vg, pvs, err := ops.resolveDisk(dp)
	if err != nil {
		if errors.Is(err, errDiskPathMismatch) {
			return nil, grpcstatus.Error(grpccodes.FailedPrecondition, err.Error())
		}
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if vg == nil || !vg.managedByLonghorn() {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find a managed volume group for %v", req.DiskPath)
	}
	total := &enginerpc.Metrics{}
	var readLatency, writeLatency latencyAverage
	sampled := 0
	for _, pv := range pvs {
		metrics, err := ops.metricsSampler.Sample("disk:"+vg.UUID+":"+pv.Path, pv.Path)
		if err != nil {
			// A physical volume whose device is gone must not hide the others.
			logrus.WithError(err).Warnf("Skipping the metrics of physical volume %v of volume group %v", pv.Path, vg.Name)
			continue
		}
		sampled++
		total.ReadThroughput += metrics.ReadThroughput
		total.WriteThroughput += metrics.WriteThroughput
		total.ReadIOPS += metrics.ReadIOPS
		total.WriteIOPS += metrics.WriteIOPS
		readLatency.add(metrics.ReadLatency, metrics.ReadIOPS)
		writeLatency.add(metrics.WriteLatency, metrics.WriteIOPS)
	}
	if sampled == 0 && len(pvs) > 0 {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "none of the physical volumes of volume group %v could be sampled", vg.Name)
	}
	total.ReadLatency = readLatency.value()
	total.WriteLatency = writeLatency.value()
	return &rpc.DiskMetricsGetReply{Metrics: total}, nil
}

// latencyAverage averages the latencies of several devices, weighted by their
// operation rates; when every rate rounds to zero it falls back to the plain
// average of the latencies seen, so a slow idle disk still reports one.
type latencyAverage struct {
	weighted, weight, plain, samples uint64
}

func (a *latencyAverage) add(latency, ops uint64) {
	if latency == 0 {
		return
	}
	a.weighted += latency * ops
	a.weight += ops
	a.plain += latency
	a.samples++
}

func (a *latencyAverage) value() uint64 {
	if a.weight > 0 {
		return a.weighted / a.weight
	}
	if a.samples > 0 {
		return a.plain / a.samples
	}
	return 0
}

// verifyDeviceEmpty rejects devices that carry an existing filesystem,
// partition table, or other signature.
func (ops Disk) verifyDeviceEmpty(devPath string) error {
	if _, _, found, err := ops.deviceNumbers(devPath); err != nil {
		return err
	} else if !found {
		return errors.Errorf("device %v does not exist", devPath)
	}

	output, err := ops.executor.Execute(nil, "wipefs", []string{"--noheadings", "--parsable", devPath}, lhtypes.ExecuteDefaultTimeout)
	if err != nil {
		return errors.Wrapf(err, "failed to check signatures on device %v", devPath)
	}
	if strings.TrimSpace(output) != "" {
		return errors.Errorf("device %v has an existing filesystem or partition table", devPath)
	}

	// An SPDK blobstore carries no signature wipefs recognizes, so a live v2
	// disk looks empty to it. Its super block starts the device with this
	// magic.
	head, err := ops.readDeviceHead(devPath, len(spdkBlobstoreSignature))
	if err != nil {
		return err
	}
	if string(head) == spdkBlobstoreSignature {
		return errors.Errorf("device %v holds an SPDK blobstore", devPath)
	}
	return nil
}

// spdkBlobstoreSignature is SPDK_BS_SUPER_BLOCK_SIG, the signature an SPDK
// blobstore super block starts its device with.
const spdkBlobstoreSignature = "SPDKBLOB"

type lvmPV struct {
	Path   string
	VGName string
	// Major and Minor are the device numbers LVM reports for the PV. For a
	// missing device LVM reports no usable numbers: 0;0 on lvm2 2.03.16,
	// blank on other versions (parsed as -1). Block major 0 is never a real
	// device, so Major <= 0 means the device is missing.
	Major int64
	Minor int64
	UUID  string
}

// lvmPVFields is the pvs report the PV helpers parse; parsePhysicalVolume
// follows its order.
const lvmPVFields = "pv_name,vg_name,pv_major,pv_minor,pv_uuid"

// findPV returns the PV on a device, matched by device numbers: the caller's
// path may be an alias such as /dev/disk/by-id/..., while LVM reports pv_name
// as its preferred name (usually the kernel name). A device whose numbers are
// unknown (it has vanished) matches no PV, in particular not a PV whose own
// device is missing.
func findPV(pvs []lvmPV, device diskDevice) *lvmPV {
	if device.major < 0 || device.minor < 0 {
		return nil
	}
	for i := range pvs {
		if pvs[i].Major == device.major && pvs[i].Minor == device.minor {
			return &pvs[i]
		}
	}
	return nil
}

func parsePhysicalVolume(output string) (*lvmPV, error) {
	fields := strings.Split(strings.TrimSpace(output), ";")
	if len(fields) != 5 {
		return nil, errors.Errorf("unexpected physical-volume output: %v", output)
	}
	return &lvmPV{
		Path:   strings.TrimSpace(fields[0]),
		VGName: strings.TrimSpace(fields[1]),
		Major:  parseDeviceNumber(fields[2]),
		Minor:  parseDeviceNumber(fields[3]),
		UUID:   strings.TrimSpace(fields[4]),
	}, nil
}

// parseDeviceNumber returns -1 for the blank or negative number LVM reports
// when a PV's device is missing, so such a PV never matches a real device.
func parseDeviceNumber(field string) int64 {
	number, err := strconv.ParseInt(strings.TrimSpace(field), 10, 64)
	if err != nil || number < 0 {
		return -1
	}
	return number
}

// queryPhysicalVolumes lists the PVs visible through the devices file, all of
// them when selection is empty.
func (ops Disk) queryPhysicalVolumes(selection string) ([]lvmPV, error) {
	args := []string{"--noheadings", "--separator", ";"}
	if selection != "" {
		args = append(args, "--select", selection)
	}
	args = append(args, "-o", lvmPVFields)
	output, err := ops.executor.Execute(nil, "pvs", CommandArgs(args...), lhtypes.ExecuteDefaultTimeout)
	if err != nil {
		return nil, err
	}
	pvs := []lvmPV{}
	for _, line := range strings.Split(output, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		pv, err := parsePhysicalVolume(line)
		if err != nil {
			return nil, err
		}
		pvs = append(pvs, *pv)
	}
	return pvs, nil
}

func (ops Disk) listVGPhysicalVolumes(vgName string) ([]lvmPV, error) {
	if !isValidLVMName(vgName) {
		return nil, errors.Errorf("invalid volume group name %q", vgName)
	}
	pvs, err := ops.queryPhysicalVolumes("vg_name=" + vgName)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to list physical volumes in volume group %v", vgName)
	}
	return pvs, nil
}

// getDiskInfo reports a volume group as a disk, with pool the group's managed
// thin pool or nil as the caller found it. A thin disk's capacity is its
// pool's.
func (ops Disk) getDiskInfo(vg *lvmVG, pool *LogicalVolume, diskName, diskPath string) (*rpc.Disk, error) {
	totalSize, freeSize := vg.Size, vg.Free
	if pool != nil {
		if !pool.IsThinPool() {
			return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "logical volume %v/%v is not the expected thin pool", vg.Name, ThinPoolName)
		}
		totalSize = pool.Size
		allocatedSize := int64(float64(pool.Size) * pool.DataUsagePercentage / 100)
		freeSize = max(totalSize-allocatedSize, 0)
		// TODO: Monitor thin-pool metadata usage and either stop scheduling near
		// exhaustion or expand metadata from the VG capacity reserved outside the pool.
	}

	return &rpc.Disk{
		Id:          vg.UUID,
		Uuid:        vg.UUID,
		Name:        diskName,
		Path:        diskPath,
		Type:        rpc.DiskType_lvm.String(),
		TotalSize:   totalSize,
		FreeSize:    freeSize,
		TotalBlocks: totalSize / vg.ExtentSize,
		FreeBlocks:  freeSize / vg.ExtentSize,
		BlockSize:   vg.ExtentSize,
		State:       lvmDiskStateReady,
	}, nil
}

// addDevice adds a device to the devices file; a device already listed there
// is left as it is, which lvmdevices itself treats as success.
func (ops Disk) addDevice(devicePath string) error {
	if _, err := ops.executor.Execute(nil, "lvmdevices", CommandArgs("--adddev", devicePath), lhtypes.ExecuteDefaultTimeout); err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "already") {
			return nil
		}
		return errors.Wrapf(err, "failed to add device %v to LVM devices file %v", devicePath, DevicesFileName)
	}
	logrus.WithFields(logrus.Fields{
		"devicePath":  devicePath,
		"devicesFile": DevicesFilePath,
	}).Info("Added device to LVM devices file")
	return nil
}

func (ops Disk) removeDevice(devicePath string) error {
	if _, err := ops.executor.Execute(nil, "lvmdevices", CommandArgs("--deldev", devicePath), lhtypes.ExecuteDefaultTimeout); err != nil {
		return errors.Wrapf(err, "failed to remove device %v from LVM devices file %v", devicePath, DevicesFileName)
	}
	logrus.WithFields(logrus.Fields{
		"devicePath":  devicePath,
		"devicesFile": DevicesFilePath,
	}).Info("Removed device from LVM devices file")
	return nil
}

// removeDeviceByPVID removes a devices-file entry by the UUID of its
// physical volume, for a PV whose device is gone and has no usable path.
func (ops Disk) removeDeviceByPVID(pvUUID string) error {
	if !isValidLVMUUID(pvUUID) {
		return errors.Errorf("invalid physical volume UUID %q", pvUUID)
	}
	if _, err := ops.executor.Execute(nil, "lvmdevices", CommandArgs("--delpvid", pvUUID), lhtypes.ExecuteDefaultTimeout); err != nil {
		return errors.Wrapf(err, "failed to remove physical volume %v from LVM devices file %v", pvUUID, DevicesFileName)
	}
	logrus.WithFields(logrus.Fields{
		"pvUUID":      pvUUID,
		"devicesFile": DevicesFilePath,
	}).Info("Removed missing physical volume from LVM devices file")
	return nil
}

// forgetDevices removes devices from the devices file while undoing a failed
// or empty registration; a device that is not listed is not an error here.
func (ops Disk) forgetDevices(devicePaths []string) {
	for _, devicePath := range devicePaths {
		if err := ops.removeDevice(devicePath); err != nil {
			logrus.WithError(err).Debugf("Device %v was not removed from the LVM devices file", devicePath)
		}
	}
}

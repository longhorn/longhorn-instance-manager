package lvm

import (
	"fmt"
	"math"
	"os"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	lhexec "github.com/longhorn/go-common-libs/exec"
	lhtypes "github.com/longhorn/go-common-libs/types"
	rpc "github.com/longhorn/types/pkg/generated/imrpc"
)

// Instance types and states of the imrpc contract: InstanceSpec.Type and
// InstanceStatus.State are plain strings on the wire, and these are the
// values the local data engine exchanges with its consumers.
const (
	InstanceTypeEngine  = "engine"
	InstanceTypeReplica = "replica"

	InstanceStateRunning = "running"
	InstanceStateStopped = "stopped"
)

// lvmEngineTagPrefix tags a replica LV with the engine instance attached to
// it, so that all local instance state survives an instance manager restart.
const lvmEngineTagPrefix = "longhorn-engine="

// Instance manages local data engine instances. A replica
// instance is an active LVM LV inside the disk's VG; an engine instance is
// an attachment record, not a process: an LVM tag "longhorn-engine=<name>" on
// the replica LV whose endpoint is the LV device path. There is no data-path
// process.
//
// An engine must be a named, monitorable, independently-revocable state
// entity, stored in a medium whose lifetime matches the data path's — the
// process table for v1, spdk_tgt memory for v2, LVM metadata here. The local
// data path is a kernel dm device that survives instance manager restarts, so
// engine state must too, or InstanceList would report a healthy attachment as
// dead. It must be a state slot separate from LV activation because detach
// stops the engine first and the replica only after the engine reports
// stopped; deriving one from the other deadlocks detach.
type Instance struct {
	executor lhexec.ExecuteInterface
	// deviceStatus is replaceable by unit tests. Production uses it only after
	// activation to ensure the host has exposed a usable block device.
	deviceStatus func(string) (exists, blockDevice bool, err error)
	// notify signals the instance watch stream after a successful state
	// change; LVM has no daemon to emit events, so the ops report their own.
	notify func()
}

func NewInstance(notify func()) Instance {
	return Instance{executor: NewExecutor(), notify: notify}
}

func (ops Instance) notifyChanged() {
	if ops.notify != nil {
		ops.notify()
	}
}

func (ops Instance) Create(req *rpc.InstanceCreateRequest) (*rpc.InstanceResponse, error) {
	lvmOperationLock.Lock()
	defer lvmOperationLock.Unlock()

	if req.Spec == nil {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "an instance specification is required")
	}
	spec := req.Spec.LocalInstanceSpec

	switch req.Spec.Type {
	case InstanceTypeReplica:
		if spec == nil || spec.DiskName == "" || spec.DiskUuid == "" || spec.Size == 0 {
			return nil, grpcstatus.Error(grpccodes.InvalidArgument, "disk name, disk UUID and size are required for local data engine replica creation")
		}
		if spec.Size > math.MaxInt64 {
			return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid local replica size %v", spec.Size)
		}
		mode, err := normalizeProvisioningMode(spec.ProvisioningMode)
		if err != nil {
			return nil, grpcstatus.Error(grpccodes.InvalidArgument, err.Error())
		}
		return ops.replicaCreate(req.Spec.Name, spec.DiskUuid, int64(spec.Size), mode)
	case InstanceTypeEngine:
		if spec == nil || spec.ReplicaName == "" {
			return nil, grpcstatus.Error(grpccodes.InvalidArgument, "replica name is required for local data engine engine creation")
		}
		return ops.engineCreate(req.Spec.Name, spec.ReplicaName)
	default:
		return nil, grpcstatus.Errorf(grpccodes.Unimplemented, "local data engine instance type %v is not supported", req.Spec.Type)
	}
}

func (ops Instance) replicaCreate(name, diskUUID string, size int64, mode string) (*rpc.InstanceResponse, error) {
	if !isValidLVMName(name) {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid local replica name %q", name)
	}
	if name == ThinPoolName {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "replica name %q is reserved for the local data engine thin pool", name)
	}
	vgName, err := VGNameForDiskUUID(ops.executor, diskUUID)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}

	lv, err := ops.findLV(name)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if lv == nil {
		// The disk's provisioning mode is settled at disk creation: a thin
		// disk's volume group carries the managed thin pool, a thick disk's
		// never does. The pool's presence must therefore agree with the
		// replica's mode, or the replica was scheduled onto a disk of the
		// other mode.
		pool, err := GetLogicalVolume(ops.executor, vgName, ThinPoolName)
		if err != nil {
			return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
		}
		// With udev disabled by CommandArgs, lvcreate synchronously creates the
		// device node and clears signatures before returning.
		args := []string{"-y", "-n", name}
		if IsThinProvisioningMode(mode) {
			if pool == nil {
				return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "volume group %v has no thin pool; a thin replica needs a thin disk", vgName)
			}
			if err := validateThinPool(pool); err != nil {
				return nil, grpcstatus.Error(grpccodes.FailedPrecondition, err.Error())
			}
			args = append(args, "-V", fmt.Sprintf("%vb", size), "-T", vgName+"/"+ThinPoolName)
		} else {
			if pool != nil {
				return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "volume group %v carries the thin pool %v; a thick replica needs a thick disk", vgName, ThinPoolName)
			}
			// Host boot-time autoactivation is disabled at the volume group
			// level (see createVolumeGroup), so no per-LV flag is needed here.
			args = append(args, "-L", fmt.Sprintf("%vb", size), vgName)
		}
		if _, err := ops.executor.Execute(nil, "lvcreate",
			CommandArgs(args...), lhtypes.ExecuteDefaultTimeout); err != nil {
			return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to create logical volume %v/%v: %v", vgName, name, err)
		}
	} else if lv.VGName != vgName {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "logical volume %v already exists in volume group %v", name, lv.VGName)
	} else {
		if IsThinProvisioningMode(mode) {
			if !lv.IsThinVolume() {
				return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "logical volume %v/%v is thick, not %v", vgName, name, mode)
			}
		} else if lv.IsThinVolume() {
			return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "logical volume %v/%v is thin, not %v", vgName, name, mode)
		}
		if !lv.Active {
			if err := ops.activateLV(vgName, name); err != nil {
				return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
			}
		}
	}
	readyLV, err := ops.confirmLV(vgName, name, true, size, true)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	ops.notifyChanged()
	logrus.WithFields(logrus.Fields{
		"devicePath":  readyLV.Path,
		"replicaName": name,
		"size":        readyLV.Size,
		"vgName":      readyLV.VGName,
	}).Info("Started local replica")

	return localReplicaInstanceResponse(name, InstanceStateRunning), nil
}

func (ops Instance) engineCreate(name, replicaName string) (*rpc.InstanceResponse, error) {
	if !isValidLVMName(name) {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid local engine name %q", name)
	}
	if !isValidLVMName(replicaName) {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid local replica name %q", replicaName)
	}
	// The engine attachment must be globally unique: a stale record on another
	// LV would make InstanceList report two engines under the same name,
	// racing over the endpoint.
	attached, err := ops.findEngineAttachment(name)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if attached != nil && attached.Name != replicaName {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "engine %v is already attached to replica logical volume %v", name, attached.Name)
	}

	lv, err := ops.findLV(replicaName)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if lv == nil {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "cannot find replica logical volume %v for engine %v", replicaName, name)
	}
	engineName := localLVEngineName(lv)
	if engineName != "" && engineName != name {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "replica logical volume %v is already attached to engine %v", replicaName, engineName)
	}
	if !lv.Active {
		if err := ops.activateLV(lv.VGName, lv.Name); err != nil {
			return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
		}
	}
	lv, err = ops.confirmLV(lv.VGName, lv.Name, true, lv.Size, true)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if engineName == "" {
		if err := ops.markEngineAttached(lv, name); err != nil {
			return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
		}
	}
	ops.notifyChanged()
	logrus.WithFields(logrus.Fields{
		"devicePath":  lv.Path,
		"engineName":  name,
		"replicaName": replicaName,
	}).Info("Started local engine")

	return localEngineInstanceResponse(name, InstanceStateRunning, lv.Path), nil
}

func (ops Instance) Delete(req *rpc.InstanceDeleteRequest) (*rpc.InstanceResponse, error) {
	lvmOperationLock.Lock()
	defer lvmOperationLock.Unlock()

	// Replica instance: the LV itself.
	lv, err := ops.findLV(req.Name)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if lv != nil {
		// The disk UUID is the only thing that ties the request to a VG. A
		// destructive request without it is refused rather than matched by
		// LV name alone.
		if req.CleanupRequired && req.DiskUuid == "" {
			return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "disk UUID is required to remove local replica logical volume %v", req.Name)
		}
		if req.DiskUuid != "" {
			vgName, err := VGNameForDiskUUID(ops.executor, req.DiskUuid)
			if err != nil {
				return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
			}
			if vgName != lv.VGName {
				return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "logical volume %v belongs to volume group %v, not the volume group %v for disk UUID %v", req.Name, lv.VGName, vgName, req.DiskUuid)
			}
		}
		if req.CleanupRequired {
			if _, err := ops.executor.Execute(nil, "lvremove", CommandArgs("-y", lv.VGName+"/"+lv.Name), lhtypes.ExecuteDefaultTimeout); err != nil {
				remaining, inspectErr := ops.getLV(lv.VGName, lv.Name)
				if inspectErr != nil || remaining != nil {
					return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to remove logical volume %v/%v: %v", lv.VGName, lv.Name, err)
				}
			}
			if err := ops.confirmLVAbsent(lv.VGName, lv.Name); err != nil {
				return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
			}
		} else {
			// Detach stops the engine first; a replica that still carries an
			// engine attachment would silently drop the engine from Get and
			// List while its tag survives on the inactive LV, only to come
			// back on the next instance manager start.
			if engineName := localLVEngineName(lv); engineName != "" {
				return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "cannot stop local replica %v while engine %v is attached to it", req.Name, engineName)
			}
			// Deactivate only; the data is preserved for the next attach.
			if _, err := ops.executor.Execute(nil, "lvchange", CommandArgs("-an", lv.VGName+"/"+lv.Name), lhtypes.ExecuteDefaultTimeout); err != nil {
				remaining, inspectErr := ops.getLV(lv.VGName, lv.Name)
				if inspectErr != nil || remaining == nil || remaining.Active {
					return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to deactivate logical volume %v/%v: %v", lv.VGName, lv.Name, err)
				}
			}
			if _, err := ops.confirmLV(lv.VGName, lv.Name, false, 0, false); err != nil {
				return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
			}
		}
		ops.notifyChanged()
		log := logrus.WithFields(logrus.Fields{
			"replicaName": req.Name,
			"vgName":      lv.VGName,
		})
		if req.CleanupRequired {
			log.Info("Deleted local replica")
		} else {
			log.Info("Stopped local replica")
		}
		return localReplicaInstanceResponse(req.Name, InstanceStateStopped), nil
	}

	// Engine instance: the engine attachment record on a replica LV.
	lv, err = ops.findEngineAttachment(req.Name)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if lv != nil {
		if err := ops.clearEngineAttachment(lv, req.Name); err != nil {
			return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
		}
		ops.notifyChanged()
		logrus.WithFields(logrus.Fields{
			"engineName":  req.Name,
			"replicaName": lv.Name,
		}).Info("Stopped local engine")
		return localEngineInstanceResponse(req.Name, InstanceStateStopped, ""), nil
	}

	// Nothing found: the instance is already gone. Answer with the type the
	// request named.
	if req.Type == InstanceTypeEngine {
		return localEngineInstanceResponse(req.Name, InstanceStateStopped, ""), nil
	}
	return localReplicaInstanceResponse(req.Name, InstanceStateStopped), nil
}

func (ops Instance) Get(req *rpc.InstanceGetRequest) (*rpc.InstanceResponse, error) {
	lv, err := ops.findLV(req.Name)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if lv != nil && lv.Active {
		return localReplicaInstanceResponse(lv.Name, InstanceStateRunning), nil
	}

	lv, err = ops.findEngineAttachment(req.Name)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if lv != nil && lv.Active {
		return localEngineInstanceResponse(req.Name, InstanceStateRunning, lv.Path), nil
	}

	return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find local data engine instance %v", req.Name)
}

func (ops Instance) List(instances map[string]*rpc.InstanceResponse) error {
	lvs, err := ops.listLVs()
	if err != nil {
		return grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	for _, lv := range lvs {
		if !lv.Active || lv.IsThinPool() {
			continue
		}
		instances[lv.Name] = localReplicaInstanceResponse(lv.Name, InstanceStateRunning)
		if engineName := localLVEngineName(&lv); engineName != "" {
			instances[engineName] = localEngineInstanceResponse(engineName, InstanceStateRunning, lv.Path)
		}
	}
	return nil
}

func (ops Instance) Replace(req *rpc.InstanceReplaceRequest) (*rpc.InstanceResponse, error) {
	lvmOperationLock.Lock()
	defer lvmOperationLock.Unlock()

	if req.Spec == nil || req.Spec.Type != InstanceTypeReplica || req.Spec.LocalInstanceSpec == nil {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "a local replica specification is required for local data engine instance replacement")
	}
	spec := req.Spec.LocalInstanceSpec
	if req.Spec.Name == "" || spec.DiskName == "" || spec.DiskUuid == "" || spec.Size == 0 {
		return nil, grpcstatus.Error(grpccodes.InvalidArgument, "name, disk name, disk UUID and size are required for local data engine replica expansion")
	}
	if spec.Size > math.MaxInt64 {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "invalid local replica size %v", spec.Size)
	}

	vg, err := getVGByUUID(ops.executor, spec.DiskUuid)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if vg == nil {
		return nil, grpcstatus.Errorf(grpccodes.Internal, "cannot find volume group %v", spec.DiskUuid)
	}
	vgName := vg.Name

	lv, err := ops.findLV(req.Spec.Name)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	if lv == nil {
		return nil, grpcstatus.Errorf(grpccodes.NotFound, "cannot find replica logical volume %v", req.Spec.Name)
	}
	if lv.VGName != vgName {
		return nil, grpcstatus.Errorf(grpccodes.FailedPrecondition, "logical volume %v belongs to volume group %v, not %v", lv.Name, lv.VGName, vgName)
	}
	// lvcreate and lvextend round sizes up to whole extents, so the LV may
	// be larger than the size it was created with. Compare the target
	// rounded the same way, or retrying an expansion idempotently would be
	// rejected as a shrink.
	targetSize := int64(spec.Size)
	if vg.ExtentSize > 0 && targetSize%vg.ExtentSize != 0 {
		targetSize += vg.ExtentSize - targetSize%vg.ExtentSize
	}
	if targetSize < lv.Size {
		return nil, grpcstatus.Errorf(grpccodes.InvalidArgument, "cannot shrink logical volume %v/%v from %v to %v bytes", vgName, lv.Name, lv.Size, targetSize)
	}
	if targetSize > lv.Size {
		if _, err := ops.executor.Execute(nil, "lvextend",
			CommandArgs("-y", "-L", fmt.Sprintf("%vb", targetSize), vgName+"/"+lv.Name), lhtypes.ExecuteDefaultTimeout); err != nil {
			return nil, grpcstatus.Errorf(grpccodes.Internal, "failed to expand logical volume %v/%v to %v bytes: %v", vgName, lv.Name, targetSize, err)
		}
	}

	resizedLV, err := ops.confirmLV(vgName, lv.Name, lv.Active, targetSize, lv.Active)
	if err != nil {
		return nil, grpcstatus.Error(grpccodes.Internal, err.Error())
	}
	ops.notifyChanged()
	logrus.WithFields(logrus.Fields{
		"replicaName": resizedLV.Name,
		"size":        resizedLV.Size,
		"vgName":      resizedLV.VGName,
	}).Info("Expanded local replica")
	state := InstanceStateStopped
	if resizedLV.Active {
		state = InstanceStateRunning
	}
	return localReplicaInstanceResponse(resizedLV.Name, state), nil
}

// listLVs returns all LVs in volume groups managed by the local data engine.
func (ops Instance) listLVs() ([]LogicalVolume, error) {
	return ListLogicalVolumes(ops.executor)
}

// getLV queries one LV without turning its absence into an LVM command error.
func (ops Instance) getLV(vgName, lvName string) (*LogicalVolume, error) {
	return GetLogicalVolume(ops.executor, vgName, lvName)
}

func localLVEngineName(lv *LogicalVolume) string {
	for _, tag := range lv.Tags {
		if strings.HasPrefix(tag, lvmEngineTagPrefix) {
			return strings.TrimPrefix(tag, lvmEngineTagPrefix)
		}
	}
	return ""
}

func (ops Instance) activateLV(vgName, lvName string) error {
	return activateLogicalVolume(ops.executor, vgName, lvName)
}

func activateLogicalVolume(executor lhexec.ExecuteInterface, vgName, lvName string) error {
	if _, err := executor.Execute(nil, "lvchange", CommandArgs("-ay", vgName+"/"+lvName), lhtypes.ExecuteDefaultTimeout); err != nil {
		lv, inspectErr := GetLogicalVolume(executor, vgName, lvName)
		if inspectErr != nil || lv == nil || !lv.Active {
			return errors.Wrapf(err, "failed to activate logical volume %v/%v", vgName, lvName)
		}
	}
	return nil
}

// ActivateAttachedLogicalVolumes activates every replica LV that still
// carries an engine attachment tag. Longhorn volume groups are created with
// host autoactivation off, so after a node reboot every LV of a volume that
// was attached is inactive and would drop out of InstanceList; the manager would
// then mark the engine and replica as errored with no path back short of a
// detach. Run before the gRPC servers serve, so the manager never sees an
// instance manager that is running while the LV it needs is inactive.
// Detached volumes have no tag and stay inactive. A failure is reported but
// does not stop the instance manager: the other volumes still need serving,
// and the manager surfaces the failed one as an errored instance.
func ActivateAttachedLogicalVolumes(executor lhexec.ExecuteInterface) error {
	lvs, err := ListLogicalVolumes(executor)
	if err != nil {
		return err
	}
	var failures []string
	for i := range lvs {
		lv := &lvs[i]
		if lv.Active || lv.IsThinPool() {
			continue
		}
		engineName := localLVEngineName(lv)
		if engineName == "" {
			continue
		}
		log := logrus.WithFields(logrus.Fields{
			"engineName":  engineName,
			"replicaName": lv.Name,
			"vgName":      lv.VGName,
		})
		if err := activateLogicalVolume(executor, lv.VGName, lv.Name); err != nil {
			log.WithError(err).Warn("Failed to reactivate the local replica of an attached engine")
			failures = append(failures, fmt.Sprintf("%v/%v: %v", lv.VGName, lv.Name, err))
			continue
		}
		log.Info("Reactivated the local replica of an attached engine")
	}
	if len(failures) > 0 {
		return errors.Errorf("failed to reactivate %d attached local replica(s): %v", len(failures), strings.Join(failures, "; "))
	}
	return nil
}

func (ops Instance) confirmLV(vgName, lvName string, active bool, minimumSize int64, requireDevice bool) (*LogicalVolume, error) {
	lv, err := ops.getLV(vgName, lvName)
	if err != nil {
		return nil, err
	}
	if lv == nil {
		return nil, errors.Errorf("logical volume %v/%v does not exist after the LVM operation completed", vgName, lvName)
	}
	if lv.Active != active {
		return nil, errors.Errorf("logical volume %v/%v active state is %v, expected %v", vgName, lvName, lv.Active, active)
	}
	if lv.Size < minimumSize {
		return nil, errors.Errorf("logical volume %v/%v size is %v, expected at least %v bytes", vgName, lvName, lv.Size, minimumSize)
	}
	if !requireDevice {
		return lv, nil
	}
	devicePath := lv.Path
	if devicePath == "" {
		devicePath = fmt.Sprintf("/dev/%s/%s", vgName, lvName)
	}
	deviceExists, blockDevice, err := ops.inspectDevice(devicePath)
	if err != nil {
		return nil, err
	}
	if !deviceExists || !blockDevice {
		return nil, errors.Errorf("logical volume device %v is not an available block device", devicePath)
	}
	return lv, nil
}

func (ops Instance) confirmLVAbsent(vgName, lvName string) error {
	lv, err := ops.getLV(vgName, lvName)
	if err != nil {
		return err
	}
	if lv != nil {
		return errors.Errorf("logical volume %v/%v still exists after removal", vgName, lvName)
	}
	return nil
}

// inspectDevice returns whether path exists and whether its resolved target is
// a block device. The two results distinguish a missing path from a dangling
// device symlink.
func (ops Instance) inspectDevice(path string) (bool, bool, error) {
	if ops.deviceStatus != nil {
		return ops.deviceStatus(path)
	}
	inspectPath := path
	// The IM bind-mounts host /dev onto /dev. Inspect the same device through
	// the existing /host mount so this check uses the host's persistent view.
	if strings.HasPrefix(path, "/dev/") {
		inspectPath = "/host" + path
	}
	if _, err := os.Lstat(inspectPath); os.IsNotExist(err) {
		return false, false, nil
	} else if err != nil {
		return false, false, errors.Wrapf(err, "failed to inspect logical volume device path %v", path)
	}
	info, err := os.Stat(inspectPath)
	if os.IsNotExist(err) {
		return true, false, nil
	}
	if err != nil {
		return true, false, errors.Wrapf(err, "failed to resolve logical volume device %v", path)
	}
	blockDevice := info.Mode()&os.ModeDevice != 0 && info.Mode()&os.ModeCharDevice == 0
	return true, blockDevice, nil
}

func (ops Instance) findLV(name string) (*LogicalVolume, error) {
	lvs, err := ops.listLVs()
	if err != nil {
		return nil, err
	}
	for i := range lvs {
		if lvs[i].IsThinPool() {
			continue
		}
		if lvs[i].Name == name {
			return &lvs[i], nil
		}
	}
	return nil, nil
}

// findEngineAttachment returns the replica LV the engine is attached to, or
// nil if the engine does not exist.
func (ops Instance) findEngineAttachment(engineName string) (*LogicalVolume, error) {
	lvs, err := ops.listLVs()
	if err != nil {
		return nil, err
	}
	for i := range lvs {
		if lvs[i].IsThinPool() {
			continue
		}
		if localLVEngineName(&lvs[i]) == engineName {
			return &lvs[i], nil
		}
	}
	return nil, nil
}

// markEngineAttached persists the engine attachment record on the replica LV.
func (ops Instance) markEngineAttached(lv *LogicalVolume, engineName string) error {
	if _, err := ops.executor.Execute(nil, "lvchange",
		CommandArgs("--addtag", lvmEngineTagPrefix+engineName, lv.VGName+"/"+lv.Name), lhtypes.ExecuteDefaultTimeout); err != nil {
		return errors.Wrapf(err, "failed to tag logical volume %v/%v for engine %v", lv.VGName, lv.Name, engineName)
	}
	return nil
}

// clearEngineAttachment removes the engine attachment record from the replica LV.
func (ops Instance) clearEngineAttachment(lv *LogicalVolume, engineName string) error {
	if _, err := ops.executor.Execute(nil, "lvchange",
		CommandArgs("--deltag", lvmEngineTagPrefix+engineName, lv.VGName+"/"+lv.Name), lhtypes.ExecuteDefaultTimeout); err != nil {
		return errors.Wrapf(err, "failed to untag logical volume %v/%v for engine %v", lv.VGName, lv.Name, engineName)
	}
	return nil
}

func localReplicaInstanceResponse(name, state string) *rpc.InstanceResponse {
	return &rpc.InstanceResponse{
		Spec: &rpc.InstanceSpec{
			Name:       name,
			Type:       InstanceTypeReplica,
			DataEngine: rpc.DataEngine_DATA_ENGINE_LOCAL,
		},
		Status: &rpc.InstanceStatus{
			State:      state,
			Conditions: make(map[string]bool),
		},
	}
}

func localEngineInstanceResponse(name, state, endpoint string) *rpc.InstanceResponse {
	return &rpc.InstanceResponse{
		Spec: &rpc.InstanceSpec{
			Name:       name,
			Type:       InstanceTypeEngine,
			DataEngine: rpc.DataEngine_DATA_ENGINE_LOCAL,
		},
		Status: &rpc.InstanceStatus{
			State:      state,
			Endpoint:   endpoint,
			Conditions: make(map[string]bool),
		},
	}
}

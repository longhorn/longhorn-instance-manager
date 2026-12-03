package cmd

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	_ "net/http/pprof" // for runtime profiling

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"github.com/urfave/cli/v3"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"k8s.io/mount-utils"

	"github.com/longhorn/go-lvm-helper/pkg/lvm"

	commonnet "github.com/longhorn/go-common-libs/net"
	engineutil "github.com/longhorn/longhorn-engine/pkg/util"
	spdk "github.com/longhorn/longhorn-spdk-engine/pkg/spdk"
	spdkutil "github.com/longhorn/longhorn-spdk-engine/pkg/util"
	rpc "github.com/longhorn/types/pkg/generated/imrpc"
	spdkrpc "github.com/longhorn/types/pkg/generated/spdkrpc"

	"github.com/longhorn/longhorn-instance-manager/pkg/disk"
	"github.com/longhorn/longhorn-instance-manager/pkg/health"
	"github.com/longhorn/longhorn-instance-manager/pkg/instance"
	"github.com/longhorn/longhorn-instance-manager/pkg/process"
	"github.com/longhorn/longhorn-instance-manager/pkg/proxy"
	"github.com/longhorn/longhorn-instance-manager/pkg/types"
	"github.com/longhorn/longhorn-instance-manager/pkg/util"
)

const (
	spdkTgtStopTimeout = 120 * time.Second
)

func StartCmd() *cli.Command {
	return &cli.Command{
		Name: "daemon",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:  "listen",
				Value: "localhost:8500",
				Usage: "specifies the server endpoint to listen on supported protocols are 'tcp' and 'unix'. The proxy server will be listening on the next port.",
			},
			&cli.StringFlag{
				Name:  "logs-dir",
				Value: "/var/log/instances",
			},
			&cli.StringFlag{
				Name:  "port-range",
				Value: "10000-20000",
			},
			&cli.StringFlag{
				Name:  "spdk-port-range",
				Value: "20001-30000",
			},
			&cli.StringFlag{
				Name:  "ip-family",
				Usage: "select the IP family of the V2 data engine instance addresses (empty, ipv4, or ipv6)",
			},
			&cli.BoolFlag{
				Name:  "spdk-enabled",
				Usage: "enable SPDK support",
			},
			&cli.BoolFlag{
				Name:  "spdk-initiator-only",
				Usage: "run as an initiator-only instance manager, which connects engine frontends to engines on other nodes from the host network namespace",
			},
			&cli.BoolFlag{
				Name:  "local-data-engine-enabled",
				Usage: "enable the LVM-backed local data engine",
			},
		},
		Action: func(_ context.Context, c *cli.Command) error {
			err := start(c)
			if err != nil {
				logrus.WithError(err).Fatal("Failed to run start command")
			}
			return err
		},
	}
}

func cleanup(pm *process.Manager) {
	logrus.Infof("Trying to gracefully shut down %v", types.ProcessManagerGrpcService)

	pmResp, err := pm.ProcessList(context.TODO(), &rpc.ProcessListRequest{})
	if err != nil {
		logrus.WithError(err).Errorf("Failed to list processes before shutting down %v", types.ProcessManagerGrpcService)
		return
	}
	for _, p := range pmResp.Processes {
		if _, err := pm.ProcessDelete(context.TODO(), &rpc.ProcessDeleteRequest{
			Name: p.Spec.Name,
		}); err != nil {
			logrus.WithError(err).Errorf("Failed to delete process %s", p.Spec.Name)
		}
	}

	for i := 0; i < types.WaitCount; i++ {
		pmResp, err := pm.ProcessList(context.TODO(), &rpc.ProcessListRequest{})
		if err != nil {
			logrus.WithError(err).Errorf("Failed to list processes when shutting down %v", types.ProcessManagerGrpcService)
			break
		}
		if len(pmResp.Processes) == 0 {
			logrus.Info("Shut down all processes successfully")
			return
		}
		time.Sleep(types.WaitInterval)
	}

	logrus.Errorf("Failed to clean up all processes for %s graceful shutdown", types.ProcessManagerGrpcService)
}

func unfreezeFilesystems() error {
	// We do not need to switch to the host mount namespace to get mount points here. Usually, longhorn-engine runs in a
	// container that has / bind mounted to /host with at least HostToContainer (rslave) propagation.
	// - If it does not, we likely can't do a namespace swap anyway, since we don't have access to /host/proc.
	// - If it does, we just need to know where in the container we can access the mount points to unfreeze the file
	//   system.
	mounter := mount.New("")
	mountPoints, err := mounter.List()
	if err != nil {
		return errors.Wrap(err, "failed to list mount points while starting up")
	}

	for _, mountPoint := range mountPoints {
		if strings.Contains(mountPoint.Device, engineutil.DevicePathPrefix) {
			// We do not actually expect any filesystems to be frozen. This is a best effort attempt to unfreeze them
			// if somehow instance manager crashed at the wrong moment during a snapshot.
			unfroze, err := engineutil.UnfreezeFilesystem(mountPoint.Path, nil)
			if err != nil {
				logrus.WithError(err).Warnf("Failed to unfreeze filesystem mounted at %v", mountPoint)
			}
			if unfroze {
				logrus.Warnf("Unfroze filesystem mounted at %v", mountPoint)
			}
		}
	}
	return nil
}

func start(c *cli.Command) (err error) {
	listen := c.String("listen")
	logsDir := c.String("logs-dir")
	processPortRange := c.String("port-range")
	spdkPortRange := c.String("spdk-port-range")
	spdkEnabled := c.Bool("spdk-enabled")
	spdkInitiatorOnly := c.Bool("spdk-initiator-only")
	localDataEngineEnabled := c.Bool("local-data-engine-enabled")
	// An initiator-only instance manager runs the spdk service for its engine frontends, but no spdk_tgt.
	spdkTgtEnabled := spdkEnabled && !spdkInitiatorOnly

	defer func() {
		if spdkTgtEnabled {
			logrus.Infof("Stopping spdk_tgt daemon")
			if err := spdkutil.StopSPDKTgtDaemon(spdkTgtStopTimeout); err != nil {
				logrus.WithError(err).Error("Failed to stop spdk_tgt daemon")
			}
		}
	}()

	ipFamily, err := commonnet.ParseIPFamily(c.String("ip-family"))
	if err != nil {
		return errors.Wrap(err, "invalid --ip-family: must be empty, ipv4, or ipv6")
	}

	if err := util.SetUpLogger(logsDir); err != nil {
		return err
	}
	if localDataEngineEnabled {
		if err := lvm.InitializeDevicesFile(); err != nil {
			return errors.Wrap(err, "failed to initialize local data engine")
		}
		// Before any gRPC server serves: the manager must never observe a
		// running instance manager whose attached LVs are still inactive.
		if err := lvm.ActivateAttachedLogicalVolumes(lvm.NewExecutor()); err != nil {
			logrus.WithError(err).Warn("Failed to reactivate every attached local replica after start")
		}
	}

	if !spdkEnabled {
		if err := unfreezeFilesystems(); err != nil {
			return err
		}
	}

	var serverTLSConfig *tls.Config
	var clientTLSConfig *tls.Config
	tlsDir := c.String("tls-dir")
	if tlsDir != "" {
		serverTLSConfig, clientTLSConfig, err = loadTLSConfigsFromDir(tlsDir)
		if err != nil {
			logrus.WithError(err).Warnf("Failed to initialize TLS from %v; starting without TLS", tlsDir)
		}
	}

	if serverTLSConfig != nil {
		logrus.Info("Creating gRPC server with mtls auth")
	} else {
		logrus.Info("Creating gRPC server with no auth")
	}

	go func() {
		debugAddress := ":6060"
		debugHandler := http.DefaultServeMux
		logrus.Infof("Debug pprof server listening on %s", debugAddress)
		if err := http.ListenAndServe(debugAddress, debugHandler); err != nil && err != http.ErrServerClosed {
			logrus.Errorf("ListenAndServe: %s", err)
		}
	}()

	addresses, err := getServiceAddresses(listen)
	if err != nil {
		logrus.WithError(err).Error("Failed to get service addresses")
		return err
	}

	// Create gRPC servers
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	servers := map[string]*grpc.Server{}
	listeners := map[string]net.Listener{}

	spdkClientAddr := toClientAddress(addresses[types.SpdkGrpcService])

	// Start disk server
	diskGRPCServer, diskGRPCListener, err := setupDiskGRPCServer(ctx, addresses[types.DiskGrpcService], spdkClientAddr, spdkTgtEnabled, localDataEngineEnabled, serverTLSConfig, clientTLSConfig)
	if err != nil {
		logrus.WithError(err).Errorf("Failed to setup %s", types.DiskGrpcService)
		return err
	}
	servers[types.DiskGrpcService] = diskGRPCServer
	listeners[types.DiskGrpcService] = diskGRPCListener

	// Start instance server
	instanceGRPCServer, instanceRPCListener, err := setupInstanceGRPCServer(ctx, logsDir,
		addresses[types.InstanceGrpcService], toClientAddress(addresses[types.ProcessManagerGrpcService]),
		spdkClientAddr, serverTLSConfig, clientTLSConfig, spdkEnabled, spdkInitiatorOnly, localDataEngineEnabled)
	if err != nil {
		logrus.WithError(err).Errorf("Failed to set up %s", types.InstanceGrpcService)
		return err
	}
	servers[types.InstanceGrpcService] = instanceGRPCServer
	listeners[types.InstanceGrpcService] = instanceRPCListener

	// Start proxy server
	proxyGRPCServer, proxyGRPCListener, err := setupProxyGRPCServer(ctx, logsDir,
		addresses[types.ProxyGRPCService], spdkClientAddr, serverTLSConfig, clientTLSConfig)
	if err != nil {
		logrus.WithError(err).Errorf("Failed to set up %s", types.ProxyGRPCService)
		return err
	}
	servers[types.ProxyGRPCService] = proxyGRPCServer
	listeners[types.ProxyGRPCService] = proxyGRPCListener

	// Start process-manager server
	pm, pmGRPCServer, pmGRPCListener, err := setupProcessManagerGRPCServer(ctx, processPortRange, logsDir, addresses[types.ProcessManagerGrpcService], serverTLSConfig)
	if err != nil {
		logrus.WithError(err).Errorf("Failed to set up %s", types.ProcessManagerGrpcService)
		return err
	}
	servers[types.ProcessManagerGrpcService] = pmGRPCServer
	listeners[types.ProcessManagerGrpcService] = pmGRPCListener

	// Start spdk server
	if spdkEnabled {
		spdkGRPCServer, spdkGRPCListener, err := setupSPDKGRPCServer(ctx, spdkPortRange, ipFamily, addresses[types.SpdkGrpcService], spdkInitiatorOnly, serverTLSConfig, clientTLSConfig)
		if err != nil {
			logrus.WithError(err).Errorf("Failed to set up %s", types.SpdkGrpcService)
			return err
		}
		servers[types.SpdkGrpcService] = spdkGRPCServer
		listeners[types.SpdkGrpcService] = spdkGRPCListener
	}

	g, _ := errgroup.WithContext(ctx)

	// Register signal handler
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	g.Go(func() error {
		sig := <-sigs
		logrus.Infof("Instance Manager received %v to exit", sig)

		for _, server := range servers {
			server.Stop()
		}
		return nil
	})

	// Start gRPC servers
	for name, server := range servers {
		name, server := name, server
		g.Go(func() error {
			defer func() {
				// Send SIGTERM to stop other grpc servers
				select {
				case sigs <- syscall.SIGTERM:
					logrus.Infof("Instance Manager sent %v to exit", syscall.SIGTERM)
				default:
					logrus.Infof("Instance Manager already sent %v to exit", syscall.SIGTERM)
				}
			}()

			listener := listeners[name]
			address := addresses[name]

			logrus.Infof("%s listening to %v", name, address)
			err := server.Serve(listener)
			if err != nil {
				logrus.WithError(err).Errorf("%s failed to serve", name)
			}

			if name == types.ProcessManagerGrpcService {
				cleanup(pm)
			}

			logrus.Infof("Stopped %s", name)
			return err
		})
	}

	if err := g.Wait(); err != nil {
		logrus.WithError(err).Error("Instance Manager exited with error")
	}

	return nil
}

func loadTLSConfigsFromDir(tlsDir string) (serverTLSConfig, clientTLSConfig *tls.Config, err error) {
	caFile := filepath.Join(tlsDir, types.TLSCAFile)
	certFile := filepath.Join(tlsDir, types.TLSCertFile)
	keyFile := filepath.Join(tlsDir, types.TLSKeyFile)

	serverTLSConfig, err = util.LoadServerTLS(caFile, certFile, keyFile, types.TLSPeerName)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "failed to initialize server TLS from %v", tlsDir)
	}
	clientTLSConfig, err = util.LoadClientTLS(caFile, certFile, keyFile, types.TLSPeerName)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "failed to initialize client TLS from %v", tlsDir)
	}
	return serverTLSConfig, clientTLSConfig, nil
}

func getServiceAddresses(listen string) (addresses map[string]string, err error) {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return nil, err
	}

	intPort, err := strconv.Atoi(port)
	if err != nil {
		return nil, err
	}

	return map[string]string{
		types.ProcessManagerGrpcService: net.JoinHostPort(host, strconv.Itoa(intPort)),
		types.ProxyGRPCService:          net.JoinHostPort(host, strconv.Itoa(intPort+1)),
		types.DiskGrpcService:           net.JoinHostPort(host, strconv.Itoa(intPort+2)),
		types.InstanceGrpcService:       net.JoinHostPort(host, strconv.Itoa(intPort+3)),
		types.SpdkGrpcService:           net.JoinHostPort(host, strconv.Itoa(intPort+4)),
	}, nil
}

// toClientAddress converts a server bind address to a local client dial address.
// Intra-pod clients must dial the loopback interface, not the bind-all wildcard.
func toClientAddress(serverAddr string) string {
	host, port, err := net.SplitHostPort(serverAddr)
	if err != nil {
		return serverAddr
	}
	switch host {
	case "0.0.0.0", "":
		host = "127.0.0.1"
	case "::":
		host = "::1"
	}
	return net.JoinHostPort(host, port)
}

func setupDiskGRPCServer(ctx context.Context, listen, spdkServiceAddress string, spdkEnabled, localDataEngineEnabled bool, serverTLSConfig, clientTLSConfig *tls.Config) (*grpc.Server, net.Listener, error) {
	srv, err := disk.NewServer(ctx, spdkEnabled, spdkServiceAddress, clientTLSConfig, localDataEngineEnabled)
	if err != nil {
		return nil, nil, err
	}
	hc := health.NewDiskHealthCheckServer(srv)

	grpcServer, rpcListener, err := util.NewServer(listen, serverTLSConfig,
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "failed to setup %s", types.DiskGrpcService)
	}

	rpc.RegisterDiskServiceServer(grpcServer, srv)
	healthpb.RegisterHealthServer(grpcServer, hc)
	reflection.Register(grpcServer)

	return grpcServer, rpcListener, nil
}

func setupSPDKGRPCServer(ctx context.Context, portRange string, ipFamily commonnet.IPFamily, listen string, initiatorOnly bool, serverTLSConfig, clientTLSConfig *tls.Config) (*grpc.Server, net.Listener, error) {
	portStart, portEnd, err := util.ParsePortRange(portRange)
	if err != nil {
		return nil, nil, err
	}

	var opts []spdk.ServerOption
	if initiatorOnly {
		opts = append(opts, spdk.WithInitiatorOnly())
	}
	srv, err := spdk.NewServer(ctx, portStart, portEnd, ipFamily, spdk.NewServiceClientFactory(clientTLSConfig), opts...)
	if err != nil {
		return nil, nil, err
	}
	hc := health.NewSPDKHealthCheckServer(srv)

	grpcServer, grpcListener, err := util.NewServer(listen, serverTLSConfig,
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "failed to setup %s", types.SpdkGrpcService)
	}

	spdkrpc.RegisterSPDKServiceServer(grpcServer, srv.Service())
	healthpb.RegisterHealthServer(grpcServer, hc)
	reflection.Register(grpcServer)

	return grpcServer, grpcListener, nil
}

func setupProxyGRPCServer(ctx context.Context, logsDir, listen, spdkServiceAddress string, serverTLSConfig, clientTLSConfig *tls.Config) (*grpc.Server, net.Listener, error) {
	// TODO: skip proxy for replica instance manager pod
	srv, err := proxy.NewProxy(ctx, logsDir, spdkServiceAddress, clientTLSConfig)
	if err != nil {
		return nil, nil, err
	}
	hc := health.NewProxyHealthCheckServer(srv)

	grpcProxyServer, grpcProxyListener, err := util.NewServer(listen, serverTLSConfig,
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "failed to setup %s", types.ProxyGRPCService)
	}

	rpc.RegisterProxyEngineServiceServer(grpcProxyServer, srv)
	healthpb.RegisterHealthServer(grpcProxyServer, hc)
	reflection.Register(grpcProxyServer)

	return grpcProxyServer, grpcProxyListener, nil
}

func setupProcessManagerGRPCServer(ctx context.Context, portRange, logsDir, listen string, tlsConfig *tls.Config) (*process.Manager, *grpc.Server, net.Listener, error) {
	srv, err := process.NewManager(ctx, portRange, logsDir)
	if err != nil {
		return nil, nil, nil, err
	}
	hc := health.NewHealthCheckServer(srv)

	grpcServer, grpcListener, err := util.NewServer(listen, tlsConfig,
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		return nil, nil, nil, errors.Wrapf(err, "failed to setup %s", types.ProcessManagerGrpcService)
	}

	rpc.RegisterProcessManagerServiceServer(grpcServer, srv)
	healthpb.RegisterHealthServer(grpcServer, hc)
	reflection.Register(grpcServer)

	return srv, grpcServer, grpcListener, nil
}

func setupInstanceGRPCServer(ctx context.Context, logsDir, listen, processManagerServiceAddress, spdkServiceAddress string, serverTLSConfig, clientTLSConfig *tls.Config, spdkEnabled, spdkInitiatorOnly, localDataEngineEnabled bool) (*grpc.Server, net.Listener, error) {
	srv, err := instance.NewServer(ctx, logsDir, processManagerServiceAddress, spdkServiceAddress, clientTLSConfig, spdkEnabled, spdkInitiatorOnly, localDataEngineEnabled)
	if err != nil {
		return nil, nil, err
	}
	hc := health.NewInstanceHealthCheckServer(srv)

	grpcServer, grpcListener, err := util.NewServer(listen, serverTLSConfig,
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		return nil, nil, errors.Wrapf(err, "failed to setup %s", types.InstanceGrpcService)
	}

	rpc.RegisterInstanceServiceServer(grpcServer, srv)
	healthpb.RegisterHealthServer(grpcServer, hc)
	reflection.Register(grpcServer)

	return grpcServer, grpcListener, nil
}

package instance

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"reflect"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	rpc "github.com/longhorn/types/pkg/generated/imrpc"

	"github.com/longhorn/longhorn-instance-manager/pkg/process"
	"github.com/longhorn/longhorn-instance-manager/pkg/types"
)

func buildTestTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	certPool := x509.NewCertPool()
	certPool.AppendCertsFromPEM(caPEM)
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    certPool,
	}
}

// TestV1DataEngineInstanceOps_StructureCorrect verifies that V1DataEngineInstanceOps
// has the correct fields and does NOT have spdkServiceAddress (which is only for V2).
func TestV1DataEngineInstanceOps_StructureCorrect(t *testing.T) {
	v1Ops := V1DataEngineInstanceOps{}

	v1Type := reflect.TypeOf(v1Ops)

	// V1 should have exactly 2 fields: processManagerServiceAddress and clientTLSConfig
	expectedFieldCount := 2
	actualFieldCount := v1Type.NumField()

	if actualFieldCount != expectedFieldCount {
		t.Errorf("V1DataEngineInstanceOps should have %d fields, but has %d", expectedFieldCount, actualFieldCount)
	}

	_, hasProcessManager := v1Type.FieldByName("processManagerServiceAddress")
	if !hasProcessManager {
		t.Error("V1DataEngineInstanceOps should have processManagerServiceAddress field")
	}

	_, hasClientTLS := v1Type.FieldByName("clientTLSConfig")
	if !hasClientTLS {
		t.Error("V1DataEngineInstanceOps should have clientTLSConfig field")
	}

	_, hasSPDK := v1Type.FieldByName("spdkServiceAddress")
	if hasSPDK {
		t.Error("V1DataEngineInstanceOps should NOT have spdkServiceAddress field (V1 data engine only uses ProcessManager)")
	}
}

// TestV1DataEngineInstanceOps_TLSConfigPropagation verifies that V1DataEngineInstanceOps
// receives the correct clientTLSConfig and processManagerServiceAddress when NewServer is called.
func TestV1DataEngineInstanceOps_TLSConfigPropagation(t *testing.T) {
	ctx := context.Background()
	logsDir := t.TempDir()
	processManagerServiceAddress := "localhost:8500"
	spdkServiceAddress := "localhost:8504"
	tlsConfig := buildTestTLSConfig(t)

	server, err := NewServer(ctx, logsDir, processManagerServiceAddress, spdkServiceAddress, tlsConfig, false, false, false)

	if err != nil {
		t.Fatalf("NewServer should succeed, but got error: %v", err)
	}
	if server == nil {
		t.Fatal("Server should not be nil")
	}

	v1Ops, ok := server.ops[rpc.DataEngine_DATA_ENGINE_V1].(V1DataEngineInstanceOps)
	if !ok {
		t.Fatal("ops[DATA_ENGINE_V1] should be V1DataEngineInstanceOps type")
	}

	if v1Ops.clientTLSConfig == nil {
		t.Error("V1 ops clientTLSConfig should not be nil when TLS is enabled")
	}

	if v1Ops.processManagerServiceAddress != processManagerServiceAddress {
		t.Errorf("V1 ops processManagerServiceAddress = %q, want %q", v1Ops.processManagerServiceAddress, processManagerServiceAddress)
	}
}

// TestV2DataEngineInstanceOps_TLSConfigPropagation verifies that V2DataEngineInstanceOps
// receives the correct spdkTLSConfig and spdkServiceAddress when NewServer is called.
func TestV2DataEngineInstanceOps_TLSConfigPropagation(t *testing.T) {
	ctx := context.Background()
	logsDir := t.TempDir()
	processManagerServiceAddress := "localhost:8500"
	spdkServiceAddress := "localhost:8504"
	tlsConfig := buildTestTLSConfig(t)

	server, err := NewServer(ctx, logsDir, processManagerServiceAddress, spdkServiceAddress, tlsConfig, true, false, false)

	if err != nil {
		t.Fatalf("NewServer should succeed, but got error: %v", err)
	}
	if server == nil {
		t.Fatal("Server should not be nil")
	}

	v2Ops, ok := server.ops[rpc.DataEngine_DATA_ENGINE_V2].(V2DataEngineInstanceOps)
	if !ok {
		t.Fatal("ops[DATA_ENGINE_V2] should be V2DataEngineInstanceOps type")
	}

	if v2Ops.spdkTLSConfig == nil {
		t.Error("V2 ops spdkTLSConfig should not be nil when TLS is enabled")
	}

	if v2Ops.spdkServiceAddress != spdkServiceAddress {
		t.Errorf("V2 ops spdkServiceAddress = %q, want %q", v2Ops.spdkServiceAddress, spdkServiceAddress)
	}
}

// TestNewServer_WithoutTLS verifies that Server can be created without TLS,
// ensuring backwards compatibility when no TLS config is provided.
func TestNewServer_WithoutTLS(t *testing.T) {
	ctx := context.Background()
	logsDir := t.TempDir()
	processManagerServiceAddress := "localhost:8500"
	spdkServiceAddress := "localhost:8504"

	server, err := NewServer(ctx, logsDir, processManagerServiceAddress, spdkServiceAddress, nil, false, false, false)

	if err != nil {
		t.Fatalf("NewServer should succeed without TLS, but got error: %v", err)
	}
	if server == nil {
		t.Fatal("Server should not be nil")
	}

	v1Ops, ok := server.ops[rpc.DataEngine_DATA_ENGINE_V1].(V1DataEngineInstanceOps)
	if !ok {
		t.Fatal("ops[DATA_ENGINE_V1] should be V1DataEngineInstanceOps type")
	}

	if v1Ops.clientTLSConfig != nil {
		t.Error("V1 ops clientTLSConfig should be nil when TLS is not provided")
	}

	v2Ops, ok := server.ops[rpc.DataEngine_DATA_ENGINE_V2].(V2DataEngineInstanceOps)
	if !ok {
		t.Fatal("ops[DATA_ENGINE_V2] should be V2DataEngineInstanceOps type")
	}

	if v2Ops.spdkTLSConfig != nil {
		t.Error("V2 ops spdkTLSConfig should be nil when TLS is not provided")
	}
}

func TestLocalDataEngineInstanceCreateRequiresSpec(t *testing.T) {
	server, err := NewServer(context.Background(), t.TempDir(), "localhost:8500", "localhost:8504", nil, false, false, true)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	_, err = server.InstanceCreate(context.Background(), &rpc.InstanceCreateRequest{
		Spec: &rpc.InstanceSpec{
			Name:       "test-local-instance",
			Type:       "replica",
			DataEngine: rpc.DataEngine_DATA_ENGINE_LOCAL,
		},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("InstanceCreate local error code = %v, want %v: %v", status.Code(err), codes.InvalidArgument, err)
	}
}

func TestLocalDataEngineOpsAreGated(t *testing.T) {
	server, err := NewServer(context.Background(), t.TempDir(), "localhost:8500", "localhost:8504", nil, false, false, false)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	if _, ok := server.ops[rpc.DataEngine_DATA_ENGINE_LOCAL]; ok {
		t.Fatal("local ops should not be registered when the local data engine is disabled")
	}

	_, err = server.InstanceCreate(context.Background(), &rpc.InstanceCreateRequest{
		Spec: &rpc.InstanceSpec{
			Name:       "test-local-instance",
			Type:       "replica",
			DataEngine: rpc.DataEngine_DATA_ENGINE_LOCAL,
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("InstanceCreate local error code = %v, want %v: %v", status.Code(err), codes.Unimplemented, err)
	}
}

func startPortArgsProcessManager(t *testing.T) (*process.Manager, string, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	manager, err := process.NewManager(ctx, "30000-30020", t.TempDir())
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	manager.Executor = &process.MockExecutor{}
	manager.HealthChecker = &process.MockHealthChecker{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	server := grpc.NewServer()
	rpc.RegisterProcessManagerServiceServer(server, manager)
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	cleanup := func() {
		defer cancel()
		defer func() {
			server.Stop()
			if err := <-serveErr; err != nil {
				t.Errorf("process manager gRPC server failed: %v", err)
			}
		}()
		if _, err := manager.ProcessGet(ctx, &rpc.ProcessGetRequest{Name: "engine"}); status.Code(err) == codes.NotFound {
			return
		}
		if _, err := manager.ProcessDelete(ctx, &rpc.ProcessDeleteRequest{Name: "engine"}); err != nil {
			t.Error(err)
			return
		}
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := manager.ProcessGet(ctx, &rpc.ProcessGetRequest{Name: "engine"}); status.Code(err) == codes.NotFound {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Error("process did not finish cleanup")
	}
	return manager, listener.Addr().String(), cleanup
}

// TestV1DataEngineInstanceOps_InstanceCreate makes sure that InstanceCreate
// sends the PortArgs of the caller to the process manager without a change.
func TestV1DataEngineInstanceOps_InstanceCreate(t *testing.T) {
	testV1PreservesPortArgs(t, false)
}

// TestV1DataEngineInstanceOps_InstanceReplace makes sure that InstanceReplace
// sends the PortArgs of the caller to the process manager without a change.
func TestV1DataEngineInstanceOps_InstanceReplace(t *testing.T) {
	testV1PreservesPortArgs(t, true)
}

func testV1PreservesPortArgs(t *testing.T, replace bool) {
	t.Helper()
	tests := []struct {
		name      string
		portCount int32
		portArgs  []string
		wantArgs  func(int32) []string
	}{
		{
			name:      "caller IPv6 wildcard template",
			portCount: 1, portArgs: []string{"--listen,[::]:"},
			wantArgs: func(port int32) []string { return []string{"base", "--listen", fmt.Sprintf("[::]:%d", port)} },
		},
		{
			name:      "caller unspecified wildcard template",
			portCount: 1, portArgs: []string{"--listen,:"},
			wantArgs: func(port int32) []string { return []string{"base", "--listen", fmt.Sprintf(":%d", port)} },
		},
		{
			name:      "caller host templates preserve multiple port positions",
			portCount: 2, portArgs: []string{"--metrics,:", "--listen,0.0.0.0:"},
			wantArgs: func(port int32) []string {
				return []string{"base", "--metrics", fmt.Sprintf(":%d", port), "--listen", fmt.Sprintf("0.0.0.0:%d", port+1)}
			},
		},
		{
			name:     "zero ports",
			wantArgs: func(int32) []string { return []string{"base"} },
		},
		{
			name:      "reserved ports without templates",
			portCount: 2,
			wantArgs:  func(int32) []string { return []string{"base"} },
		},
		{
			name:      "explicit host and nonstandard argument",
			portCount: 2, portArgs: []string{"--listen,192.0.2.10:", "--http-port,"},
			wantArgs: func(port int32) []string {
				return []string{"base", "--listen", fmt.Sprintf("192.0.2.10:%d", port), "--http-port", fmt.Sprint(port + 1)}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			manager, address, cleanup := startPortArgsProcessManager(t)
			defer cleanup()
			if replace {
				if _, err := manager.ProcessCreate(t.Context(), &rpc.ProcessCreateRequest{Spec: &rpc.ProcessSpec{
					Name: "engine", Binary: "old-engine",
				}}); err != nil {
					t.Fatal(err)
				}
				deadline := time.Now().Add(5 * time.Second)
				for {
					old, err := manager.ProcessGet(t.Context(), &rpc.ProcessGetRequest{Name: "engine"})
					if err != nil {
						t.Fatal(err)
					}
					if old.Status.State == types.ProcessStateRunning {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("initial process did not become running: %s", old.Status.State)
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			ops := V1DataEngineInstanceOps{processManagerServiceAddress: address}
			spec := &rpc.InstanceSpec{
				Name: "engine", Type: types.InstanceTypeEngine, DataEngine: rpc.DataEngine_DATA_ENGINE_V1,
				PortCount: test.portCount, PortArgs: test.portArgs,
				ProcessInstanceSpec: &rpc.ProcessInstanceSpec{Binary: "new-engine", Args: []string{"base"}},
			}
			original := slices.Clone(spec.PortArgs)
			var response *rpc.InstanceResponse
			var err error
			if replace {
				response, err = ops.InstanceReplace(&rpc.InstanceReplaceRequest{Spec: spec, TerminateSignal: "SIGHUP"})
			} else {
				response, err = ops.InstanceCreate(&rpc.InstanceCreateRequest{Spec: spec})
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := response.Spec.PortCount; got != test.portCount {
				t.Fatalf("port count = %d, want %d", got, test.portCount)
			}
			portStart, portEnd := response.Status.PortStart, response.Status.PortEnd
			if test.portCount == 0 {
				if portStart != 0 || portEnd != 0 {
					t.Fatalf("port range = %d-%d, want 0-0", portStart, portEnd)
				}
			} else if portStart < 30000 || portEnd > 30020 || portEnd-portStart+1 != test.portCount {
				t.Fatalf("port range = %d-%d, want %d ports in 30000-30020", portStart, portEnd, test.portCount)
			}
			if got, want := response.Spec.ProcessInstanceSpec.Args, test.wantArgs(response.Status.PortStart); !slices.Equal(got, want) {
				t.Fatalf("process argv = %q, want %q", got, want)
			}
			if !slices.Equal(spec.PortArgs, original) {
				t.Fatalf("caller port templates mutated: got %q, want %q", spec.PortArgs, original)
			}
		})
	}
}

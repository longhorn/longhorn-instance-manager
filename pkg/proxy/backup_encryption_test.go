package proxy

import (
	"os"
	"testing"

	btypes "github.com/longhorn/backupstore/types"
)

// TestSetEnv_DoesNotExportBackupEncryptionEntries guards against a backup encryption key
// leaking through the shared process environment into another volume's request.
func TestSetEnv_DoesNotExportBackupEncryptionEntries(t *testing.T) {
	for _, key := range []string{btypes.BackupEncryptionSecret, btypes.BackupEncryptionKey} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}

	envs := []string{
		btypes.BackupEncryptionSecret + "=secret-a",
		btypes.BackupEncryptionKey + "=a2V5",
	}
	if err := setEnv(envs); err != nil {
		t.Fatalf("setEnv rejected allowlisted encryption entries: %v", err)
	}
	for _, key := range []string{btypes.BackupEncryptionSecret, btypes.BackupEncryptionKey} {
		if _, exported := os.LookupEnv(key); exported {
			t.Fatalf("%v must not be exported into the process environment", key)
		}
	}
}

func TestWithRequestScopedBackupEnv(t *testing.T) {
	envs := []string{
		btypes.AWSAccessKey + "=ignored-here",
		btypes.BackupEncryptionSecret + "=secret-a",
		btypes.BackupEncryptionKey + "=a2V5",
	}

	// NFS targets produce a nil env-derived credential; the encryption entries must still arrive.
	got := withRequestScopedBackupEnv(nil, envs)
	if got[btypes.BackupEncryptionSecret] != "secret-a" || got[btypes.BackupEncryptionKey] != "a2V5" {
		t.Fatalf("encryption entries not forwarded for a nil credential: %v", got)
	}
	if _, ok := got[btypes.AWSAccessKey]; ok {
		t.Fatal("only request-scoped entries may be merged from envs")
	}

	base := map[string]string{btypes.AWSAccessKey: "access"}
	got = withRequestScopedBackupEnv(base, envs)
	if got[btypes.AWSAccessKey] != "access" {
		t.Fatal("existing credential entries must be preserved")
	}
	if _, mutated := base[btypes.BackupEncryptionKey]; mutated {
		t.Fatal("the input credential map must not be mutated")
	}

	// A request without encryption entries carries none, regardless of earlier requests.
	got = withRequestScopedBackupEnv(base, []string{btypes.AWSAccessKey + "=access"})
	if _, ok := got[btypes.BackupEncryptionKey]; ok {
		t.Fatal("an unencrypted request must not carry an encryption key")
	}
}

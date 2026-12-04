package lvm

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/cockroachdb/errors"

	lhtypes "github.com/longhorn/go-common-libs/types"
)

// Executor terminates the complete LVM process group on timeout, SIGTERM
// first, so a timed-out command cannot keep a volume-group lock after the
// caller returns and is never killed between a dm suspend and resume.
type Executor struct{}

func NewExecutor() *Executor {
	return &Executor{}
}

func (e *Executor) Execute(envs []string, binary string, args []string, timeout time.Duration) (string, error) {
	return e.execute(envs, binary, args, "", timeout)
}

func (e *Executor) ExecuteWithStdin(binary string, args []string, stdinString string, timeout time.Duration) (string, error) {
	return e.execute(nil, binary, args, stdinString, timeout)
}

func (e *Executor) ExecuteWithStdinPipe(binary string, args []string, stdinString string, timeout time.Duration) (string, error) {
	return e.execute(nil, binary, args, stdinString, timeout)
}

func (e *Executor) execute(envs []string, binary string, args []string, stdinString string, timeout time.Duration) (string, error) {
	ctx := context.Background()
	cancel := func() {}
	if timeout != lhtypes.ExecuteNoTimeout {
		ctx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()

	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = append(os.Environ(), envs...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		// SIGTERM first: LVM blocks catchable signals between a dm suspend
		// and resume, so an immediate SIGKILL could land inside that window
		// and leave a device suspended, freezing its I/O indefinitely.
		// SIGTERM is handled once the devices are resumed.
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}
	// A process that survives SIGTERM is killed by exec after this delay.
	cmd.WaitDelay = 30 * time.Second
	if stdinString != "" {
		cmd.Stdin = strings.NewReader(stdinString)
	}

	var output, stderr bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() == context.DeadlineExceeded {
		return "", errors.Errorf("timeout executing: %v %v, output %s, stderr %s", binary, args, output.String(), stderr.String())
	}
	if err != nil {
		return output.String(), errors.Wrapf(err, "failed to execute: %v %v, output %s, stderr %s", binary, args, output.String(), stderr.String())
	}
	return output.String(), nil
}

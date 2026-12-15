# Longhorn Instance Manager: guide for contributors and coding agents

This file is the single source of truth for humans and coding agents (GitHub
Copilot, Claude, Cursor, etc.) working on `longhorn-instance-manager`. When it
disagrees with a tool-specific file, this file wins.

Read [Rules for changes](#rules-for-changes), [Build, test and validate](#build-test-and-validate)
and [Commits and pull requests](#commits-and-pull-requests) before changing
anything, and [Code review](#code-review) before reviewing a pull request. The
rest is a map of the codebase.

## Project overview

Longhorn Instance Manager is the node-local data plane supervisor of
[Longhorn](https://github.com/longhorn/longhorn), a distributed block storage
system for Kubernetes. It runs as a privileged, root container in the instance
manager pods that `longhorn-manager` creates on each node, and manages the
engine and replica instances on that node. It ships as one static binary,
`longhorn-instance-manager`, with three subcommands:

- `daemon` (`app/cmd/start.go`): starts the gRPC servers described below.
- `process` (`app/cmd/process.go`): a small CLI client for the process manager
  (`create`, `delete`, `get`, `list`, `replace`).
- `version`: prints the version and the API versions.

The same binary serves three data engines, selected per pod by flags:

| Data engine | How instances run | Enabled by |
| --- | --- | --- |
| v1 | `longhorn-engine` processes spawned and supervised by the process manager | default |
| v2 | SPDK engine and replicas served by the in-process SPDK service, on top of the `spdk_tgt` daemon | `--spdk-enabled` |
| local | LVM-backed logical volumes | `--local-data-engine-enabled` |

The `daemon` command starts these gRPC servers on consecutive ports, counted up
from `--listen` (default `localhost:8500`). The constants live in `pkg/types/types.go`:

| Port | Service | Package |
| --- | --- | --- |
| 8500 | process manager | `pkg/process` |
| 8501 | proxy (engine operations on behalf of longhorn-manager: volume, replica, snapshot, backup, metrics) | `pkg/proxy` |
| 8502 | disk | `pkg/disk` |
| 8503 | instance (data-engine-agnostic instance API) | `pkg/instance` |
| 8504 | SPDK, only with `--spdk-enabled` | `longhorn-spdk-engine` (vendored) |

A pprof server listens on `:6060`.

The main issue tracker is `longhorn/longhorn`, not this repository. Design
context for a change usually lives in the linked issue.

## Repository structure

| Directory | Purpose |
| --- | --- |
| `main.go` | CLI entrypoint, global flags (`--url`, `--debug`, `--tls-dir`), logger setup, version ldflags |
| `app/cmd/` | Subcommands: `start.go` (`daemon`, server wiring, TLS loading, graceful shutdown), `process.go`, `version.go` |
| `pkg/process/` | Process manager (v1): process lifecycle, state machine, port allocation, log files, `Executor`/`HealthChecker` abstractions for tests |
| `pkg/instance/` | Instance service. `InstanceOps` is implemented per data engine (`V1DataEngineInstanceOps`, `V2DataEngineInstanceOps`, `LocalDataEngineInstanceOps`) |
| `pkg/proxy/` | Proxy service. `ProxyOps` is implemented per data engine. Volume, replica, snapshot, backup and backing-image calls. `env_allowlist.go` gates environment variables from callers |
| `pkg/disk/` | Disk service. `DiskOps` is implemented per disk type (filesystem, block via SPDK, LVM) |
| `pkg/health/` | gRPC health servers, one per service |
| `pkg/client/` | Go gRPC clients for the services above, used by the `process` CLI and by `longhorn-manager` |
| `pkg/api/` | Go models and RPC-to-model converters, used by `longhorn-manager` |
| `pkg/types/` | Service names, default ports, TLS file names, instance types, shared constants |
| `pkg/meta/` | Version output and the API versions used for the compatibility check with `longhorn-manager` |
| `pkg/util/` | gRPC server/client and TLS helpers, command execution, logging (`LonghornWriter`), `broadcaster/` for watch streams |
| `package/` | Image build (`Dockerfile`) and the shell scripts shipped in the image: `instance-manager` (entrypoint), `start-spdk-tgt`, `instance-manager-liveness-probe`, `instance-manager-v2-prestop`, `exec-logrotate` |
| `scripts/` | `build`, `validate`, `test`, `ci`, `package`, `version`, invoked by the Makefile and `Dockerfile` |
| `.github/` | CI workflows, PR template, Mergify config, and the `go-module-update` agent |
| `vendor/` | Vendored dependencies (checked in), including the generated gRPC code |

The `.proto` files and generated gRPC code (`imrpc`, `enginerpc`, `spdkrpc`)
are **not** in this repository. They live in `longhorn/types` and are
vendored under `vendor/github.com/longhorn/types/pkg/generated/`.

## Architecture notes

### Per-data-engine dispatch

`instance`, `proxy` and `disk` each keep a `map[rpc.DataEngine]...Ops` (or
`map[rpc.DiskType]DiskOps`) and dispatch each request to the implementation
for the requested engine. When you add or change an RPC:

- Update the `Ops` interface and **every** implementation, or return an explicit
  `Unimplemented`/`InvalidArgument` status where an engine cannot support it.
  Do not let one engine silently fall through to another.
- The local data engine ops are registered only when `--local-data-engine-enabled`
  is set, and the v2 ops only matter with `--spdk-enabled`. Keep v1 pods free of
  v2 and local dependencies (for example the `lvm2` tools).

### gRPC API and compatibility

- A new RPC or field starts in `longhorn/types`. Land it there first, then bump
  the dependency in `go.mod` and re-vendor.
- `longhorn-manager` imports `pkg/api`, `pkg/client`, `pkg/meta`, `pkg/types`
  and `pkg/util` from this repository. Treat their exported identifiers as a
  public API: renaming or changing signatures breaks `longhorn-manager`.
- `longhorn-manager` and instance manager pods are upgraded at different times,
  so old and new versions talk to each other. Keep RPCs backward compatible.
  `pkg/meta` carries `InstanceManagerAPIVersion`, `InstanceManagerProxyAPIVersion`
  and `InstanceManagerDiskServiceAPIVersion` (each with a `MinVersion`).
  Bump them only for a real API change, together with the matching
  `longhorn-manager` change, and never lower the minimum without checking what
  `longhorn-manager` still supports.
- Server methods return gRPC status errors, built with
  `grpcstatus.Error(grpccodes.X, errors.Wrapf(...).Error())` (the import aliases
  `grpccodes`/`grpcstatus` are the convention here). Pick the code
  deliberately (`NotFound`, `InvalidArgument`, `AlreadyExists`, `Internal`, ...)
  because callers branch on it.

### Process manager (v1)

- Lock order is documented in `pkg/process/process_manager.go`: `Manager.lock`
  first, then `Process.lock`. Never take them in the opposite order and never
  send on `UpdateCh` or call out to other services while holding a lock when
  it can be avoided.
- Process state moves through `starting`, `running`, `stopping`, `stopped`
  and `error` (`pkg/types`). State changes are broadcast to watchers
  through `pkg/util/broadcaster`, so every transition has to notify.
- Ports come from a bitmap allocated from `--port-range`. Every path that
  allocates a port must release it when the process stops or fails to start.
- External commands go through the `Executor` and `Command` interfaces, and
  health checks through `HealthChecker`, so tests can fake them.
- On shutdown `cleanup` in `app/cmd/start.go` deletes all processes and waits
  for them to stop. Keep that path bounded and idempotent.

### Watch streams

Process, instance and related `Watch` RPCs use the broadcaster. A watcher that
disconnects must be unsubscribed, a slow watcher must not block the sender,
and the goroutine count must not grow with the number of reconnects.

### TLS

`--tls-dir` (or `TLS_DIR`) points at a directory with `ca.crt`, `tls.crt` and
`tls.key`. When loading succeeds the servers use mutual TLS with the peer name
`types.TLSPeerName`, and the in-pod clients use the client config. When it
fails the daemon logs a warning and starts without TLS. Do not add code that
bypasses certificate verification.

### Shell scripts in `package/`

The scripts in `package/` are part of the runtime contract with `longhorn-manager`
(command-line flags, log paths under `/log`, probe behavior). Changing a flag
name or default there is a compatibility change. `instance-manager-liveness-probe`
hardcodes the service ports and must be kept in sync with `pkg/types/types.go`.

## Rules for changes

- Keep changes small and focused on the linked issue. Do not mix unrelated
  refactors with a fix.
- **Do not change behavior unintentionally.** For refactors and fixes, preserve
  existing logic, return values, gRPC status codes, error semantics and
  log/event text that other components match on, unless the issue says
  otherwise. When in doubt, add a test that pins the old behavior.
- Errors must not be dropped. Wrap them with actionable context using
  `github.com/cockroachdb/errors` (`errors.Wrapf`, `errors.Wrap`), which is what
  almost all existing code uses.
- Logging uses `logrus` (`logrus.WithError(err)`, `WithField`). Messages
  conventionally start with a component prefix (`Process Manager: ...`) or the
  service name from `pkg/types`. Do not log in tight loops or per-I/O paths.
- Be careful with concurrency: avoid goroutine leaks, always propagate `context`
  and stop channels, keep lock ordering consistent (see above), and never write
  to a closed channel.
- This is a long-lived, privileged process that supervises customer data
  paths. Avoid anything that grows with uptime (unbounded maps, un-stopped
  timers or goroutines, file descriptors, leaked ports) and anything that can
  take down all instances at once. A crash or hang here restarts or blocks every
  volume on the node.
- Distinguish retryable failures from terminal ones, and do not retry
  non-idempotent operations blindly.
- Treat gRPC request content as untrusted input, including process names,
  binary paths, arguments, environment variables and backup target settings.
  Validate it before it reaches `exec`, the file system or `os.Setenv`.
- Do not edit files under `vendor/` by hand. Change `go.mod`, then run
  `go mod tidy && go mod vendor`. Dependency bumps are normally done by Renovate
  or the `Update Go Module` workflow and are not part of feature or fix PRs.
- Do not add new dependencies without a clear need.
- Use `any` instead of `interface{}` in new code.
- Do not hand-edit generated code. A change to an RPC message or service belongs
  in `longhorn/types`.

## Code style

- Format with `gofmt`/`go fmt`; `go vet` and `golangci-lint` must pass
  (`scripts/validate`). There is no repository-specific golangci config, so the
  defaults of the version pinned in the `Dockerfile` apply.
- Imports are separated into blank-line-delimited groups. This is not enforced
  by a script here, so follow the surrounding files:
  1. standard library
  2. third-party (including `k8s.io/...`)
  3. third-party with an alias that is kept apart by convention
     (`grpccodes`, `grpcstatus`, `healthpb`)
  4. other Longhorn modules (`github.com/longhorn/...` except this repo),
     including aliased ones such as `rpc`, `spdkrpc` and `spdkclient`
  5. this repo (`github.com/longhorn/longhorn-instance-manager/...`)
- Comment only what needs clarification: non-obvious reasons, invariants,
  security constraints and workarounds. Do not narrate the code.
- Spell-check is enforced by `codespell` in CI on every PR. It skips `scripts/`,
  `vendor/`, YAML files, `go.mod` and `go.sum`.
- Shell scripts in `package/` and `scripts/` use bash. Follow the style of the
  neighboring script, and quote variables.

## Build, test and validate

Official builds run in Docker through `docker buildx`. The Go toolchain and
`golangci-lint` are pinned in the `Dockerfile`, which also builds `libqcow`:

```bash
make             # default target: ci = build + validate
make build       # build the static binary into ./bin/longhorn-instance-manager
make validate    # go vet, golangci-lint, go fmt
make test        # run all unit tests in a container, writes ./coverage.out
make package     # build the runtime image from package/Dockerfile (needs ./bin)
```

Notes:

- The Makefile reads the branch from `longhorn/dep-versions` over the network
  when it is evaluated, so `make` needs internet access.
- The vendored `longhorn-engine` code links against `libqcow` through cgo, which
  the `Dockerfile` builds. A plain `go build` or `go test` on a developer machine
  works only if `libqcow` is installed there. When in doubt, use `make build`
  and `make test`.
- `scripts/build` adds coverage flags on `master` and `v*.x` branches when HEAD
  has no tag, and `scripts/test` runs with `-race` only on `amd64`.

For quick iteration where Go (the version in `go.mod`) and `libqcow` are
installed, vendoring is on by default because `vendor/` exists:

```bash
go build ./...
go vet ./pkg/process/... ./pkg/proxy/...
go test ./pkg/proxy/ -run 'TestSetEnv' -count=1
go test ./pkg/process/ -check.f 'TestSuite.TestCRUD' -count=1   # check.v1 suite
go test ./pkg/util/... ./pkg/proxy/... -count=1
```

Always run the smallest relevant test selection first, then the whole package.

Before sending a PR run at least: the build, `go vet` on touched packages,
`gofmt -l` on touched files, and the tests of touched packages. If you touched
`package/*` scripts, run them with `bash -n` and exercise the changed branch.

## Testing

- Unit tests live next to the code (`*_test.go`). The standard `testing`
  package is used almost everywhere. `pkg/process` uses a `gopkg.in/check.v1`
  suite. `testify` is not used. Follow the style of the surrounding test file.
- Servers take their collaborators through small interfaces (`process.Executor`,
  `process.Command`, and a `HealthChecker` in `process`, `instance`, `proxy` and
  `disk`). Inject fakes instead of running real processes, SPDK, LVM or
  network calls.
- TLS tests generate certificates in memory (see `pkg/client/disk_tls_test.go`).
  Do not commit key material, even for tests.
- Prefer table-driven tests. Cover the success path, the error paths and the
  edge case that motivated the change. For lifecycle code, cover
  stop/failure/retry paths, not just the happy path.
- A bug fix should come with a test that fails without the fix. If the fix cannot
  be unit-tested (for example it needs SPDK, a real disk or a cluster), state
  how it was verified in the PR.
- End-to-end behavior is tested in `longhorn/longhorn-tests`, and engine-level
  behavior in `longhorn/longhorn-engine` and `longhorn/longhorn-spdk-engine`,
  not in this repo.

## Commits and pull requests

- Base branch is `master`. Backports to `v*` branches follow the Longhorn
  backport process (`.github/workflows/backport-pr.yml` links the backport PR
  and issue). Do not hand-copy changes between branches.
- Commit messages and PR titles follow Conventional Commits, and both are linted
  in CI (`commitlint` and `action-semantic-pull-request`). Allowed types:
  `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `chore`, `vendor`,
  `build`, `ci`, `revert`, `BREAKING`. Example:
  `fix(process): release the port when the process fails to start`
- Reference the issue in the commit body as `longhorn/longhorn-1234`. Do not
  write `longhorn/longhorn#1234`, `#1234`, or an issue or PR URL in a commit
  message: GitHub adds an entry to the timeline of the issue or PR for each
  push or rebase of the commit. The PR description keeps the `#` form.
- Sign off commits (`git commit -s`), following the existing history. PRs are
  merged by rebase, so every commit in the PR must be a valid, self-contained
  Conventional Commit.
- Commits generated by a coding agent must end with a `Co-authored-by:` trailer
  naming the agent and model, with the vendor's noreply email. Example:

  ```text
  Co-authored-by: Claude Opus 5.5 <noreply@anthropic.com>
  ```

  Keep the human author's `Signed-off-by:` line.
- Use the PR template (`.github/PULL_REQUEST_TEMPLATE.md`). In "Which issue(s)
  this PR fixes", write `Issue #<number>` or `Issue longhorn/longhorn#<number>`.
  **Do not** use `Fixes`/`Closes` keywords, because they would auto-close the
  issue before QA.
- Dependency update PRs are titled `chore(vendor): update dependencies` and touch
  only `go.mod`, `go.sum` and `vendor/`. See `.github/agents/go-module-update.agent.md`.
- Mergify merges a PR once the `Build AMD64 binaries` and `Build ARM64 binaries`
  checks pass and it has two approvals, including one from a Longhorn maintainer.
- Keep the PR description honest about scope, risk and how it was tested.

## Code review

Act as an expert reviewer for distributed systems, storage, and cloud-native Go
data plane services.

### Workflow

Follow this order strictly. Do not start line-by-line diff review before steps 1-4
are done.

1. Read the PR title and description.
2. Extract linked issue references (`Issue #1234`, `Issue longhorn/longhorn#1234`,
   an issue URL, `fixes/closes/resolves/refs`).
3. Read the linked issue(s) and confirm the problem statement, expected behavior
   and constraints.
4. Read the files modified in the diff and their direct callers/callees to learn
   the existing patterns.
5. Validate the implementation against the issue intent.
6. Perform the detailed code review and testing assessment.

### Source of truth and missing context

- The linked issue is the source of truth for intent.
- No issue linked: report `Missing issue reference`.
- Issue unavailable: report `Issue context unavailable`, perform a partial review
  limited to code correctness, and do not assess issue alignment.
- When context is missing, do not invent assumptions. Ask for it and limit the
  findings accordingly.

### What to check

Prioritize correctness, safety, stability and maintainability over style. Check
consistency with the existing per-data-engine `Ops` pattern and flag scope
expansion or refactors unrelated to the issue. Most important first:

- **Correctness and safety:** data loss, races, deadlocks, goroutine, port and
  file descriptor leaks, missing context propagation, unsafe state transitions,
  anything that can crash or hang the daemon.
- **Unintended behavior change:** compare old and new code for return values,
  gRPC status codes, error semantics, process states and log text that others
  rely on, especially in refactors. Say explicitly whether behavior is
  preserved.
- **Compatibility:** RPC and `pkg/api`, `pkg/client`, `pkg/types` changes versus
  older `longhorn-manager` and `longhorn-engine` versions, API version
  constants in `pkg/meta`, and flags or paths used by the `package/` scripts.
- **Data engine parity:** a change to one of v1, v2 and local that needs the
  others (or an explicit "not supported") is handled everywhere.
- **Security:** untrusted gRPC input reaching `exec`, paths or environment
  variables, the backup env allowlist, TLS verification, and secrets in logs.
- **Error handling:** no dropped errors, actionable context, correct gRPC code,
  cleanup on failure paths.
- **Resource use:** unbounded loops, retries or caches, repeated expensive calls,
  anything that grows with uptime or with the number of watchers.
- **Scope:** flag refactors unrelated to the issue.
- **Tests:** the fix has a test that would fail without it; edge cases and error
  paths are covered.

### Output format

Return the review in this order:

1. **Context Check**
2. **Issue Alignment**, one of:
   - `Fully aligned`: the implementation matches the linked issue intent and constraints.
   - `Partially aligned`: it addresses part of the intent but leaves meaningful gaps.
   - `Not aligned`: it does not solve the issue or conflicts with its intent.
   - `Unable to verify`: issue context is missing or unavailable.
3. **Key Findings**, ordered by severity:
   - Critical: correctness bugs, data loss risk, deadlock or race conditions,
     security issues.
   - Major: regression risk, compatibility breaks, missing error handling,
     unsafe state transitions.
   - Minor: maintainability issues, inconsistent patterns, suboptimal logic.
   - Informational: style and naming, reported last and briefly.
4. **Architectural and Logic Assessment**
5. **Testing Status**

Example:

```text
1. Context Check
The PR description references Issue longhorn/longhorn#1234 (engine process
leaks its port when the binary fails to start). The PR changes
pkg/process/process.go and pkg/process/process_manager.go.

2. Issue Alignment
Partially aligned: the port is released on a start failure, but not when the
process is replaced.

3. Key Findings
- Critical: pkg/process/process_manager.go:210 - Process.lock is taken before
  Manager.lock, which inverts the documented lock order and can deadlock with
  ProcessCreate.
- Major: pkg/process/process.go:95 - The error from the logger Close is
  dropped on the failure path.
- Minor: pkg/process/process_manager.go:260 - Log message lacks the
  "Process Manager:" prefix used by the neighboring code.

4. Architectural and Logic Assessment
- Follows the existing Executor/HealthChecker abstraction, so the new path is
  testable without real processes.
- The port release could move into the onStopped callback to cover every exit path.

5. Testing Status
- A unit test covers the start failure.
- Missing a test for the replace path, as described in the issue.
```

### Behavioral constraints

- Begin findings with the most severe issue found, not with style or lint feedback.
- Justify each correctness or safety assessment with a specific reason tied to the
  code or the linked issue.
- Claim issue resolution only after citing the issue requirement and the code that
  satisfies it.
- Do not report issues that `gofmt`, `go vet` or `golangci-lint` already catch.

## Security

- This process runs as root in a privileged container, and its gRPC ports are
  reachable by other pods unless mutual TLS is on. Assume any caller of a gRPC
  method can send hostile input.
- `pkg/proxy/env_allowlist.go` restricts which environment variables a caller may
  inject (see GHSA-wgh7-5vxp-4qr4). Do not widen the allowlist to loader or
  search-path variables such as `LD_PRELOAD`, `LD_LIBRARY_PATH` or `PATH`. New
  entries must be credentials or settings consumed by `backupstore` and must be
  validated before `os.Setenv`.
- Never commit secrets, tokens, kubeconfigs, private keys or backup target
  credentials.
- Do not log secret values (backup target credentials, TLS keys). Log names, not
  contents.
- Released images are signed with Cosign by `.github/workflows/build.yml` (see
  the README). Do not change the signing or provenance steps without a
  maintainer's review.
- Report vulnerabilities through the Longhorn security policy
  (<https://github.com/longhorn/longhorn/security>), not in public issues or PRs.

package util

import (
	commonns "github.com/longhorn/go-common-libs/ns"
	commontypes "github.com/longhorn/go-common-libs/types"
)

var executorNamespaces = []commontypes.Namespace{commontypes.NamespaceMnt, commontypes.NamespaceIpc, commontypes.NamespaceNet}

// NewExecutor creates a new namespaced executor
func NewExecutor(hostProc string) (*commonns.Executor, error) {
	return commonns.NewNamespaceExecutor(commontypes.ProcessNone, hostProc, executorNamespaces)
}

// NewHostNetworkExecutor creates a namespaced executor like NewExecutor, except that it runs
// commands in the network namespace of the host.
func NewHostNetworkExecutor(hostProc string) (*commonns.Executor, error) {
	return commonns.NewNamespaceExecutorWithProcDirectories(commontypes.ProcessNone, hostProc, executorNamespaces,
		map[commontypes.Namespace]string{commontypes.NamespaceNet: commontypes.HostProcDirectory})
}

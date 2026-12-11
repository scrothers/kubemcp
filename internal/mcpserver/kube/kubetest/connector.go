package kubetest

import (
	"sync"
	"sync/atomic"

	"github.com/scrothers/kubemcp/internal/registry"
)

// ConnectingCatalog is a FakeCatalog that discovers in the background,
// like the real registry: it has a status, a Ready channel the test closes
// with Finish, and counts Kick calls.
type ConnectingCatalog struct {
	*FakeCatalog

	ready  chan struct{}
	once   sync.Once
	mu     sync.Mutex
	status registry.Status
	kicks  atomic.Int32
}

// NewConnectingCatalog returns a catalog in state st whose first discovery
// hasn't finished.
func NewConnectingCatalog(st registry.Status, kinds ...registry.Kind) *ConnectingCatalog {
	return &ConnectingCatalog{FakeCatalog: NewFakeCatalog(kinds...), ready: make(chan struct{}), status: st}
}

// Finish ends the first discovery attempt in state st.
func (c *ConnectingCatalog) Finish(st registry.Status) {
	c.mu.Lock()
	c.status = st
	c.mu.Unlock()
	c.once.Do(func() { close(c.ready) })
}

// Ready implements kube.Connector.
func (c *ConnectingCatalog) Ready() <-chan struct{} { return c.ready }

// Status implements kube.Connector.
func (c *ConnectingCatalog) Status() registry.Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.status
}

// Kick records a request to rediscover.
func (c *ConnectingCatalog) Kick() { c.kicks.Add(1) }

// Kicks returns how many times Kick was called.
func (c *ConnectingCatalog) Kicks() int { return int(c.kicks.Load()) }

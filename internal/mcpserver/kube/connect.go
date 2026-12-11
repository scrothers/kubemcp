package kube

import (
	"context"
	"fmt"
	"strings"
	"time"

	"sigs.k8s.io/yaml"

	"github.com/scrothers/kubemcp/internal/registry"
)

// ConnectTimeout bounds how long a first use waits for a context's first
// discovery.
const ConnectTimeout = 30 * time.Second

// Connector is a Catalog that discovers in the background. A Catalog that
// isn't one counts as connected once its snapshot has kinds.
type Connector interface {
	// Ready is closed after the first discovery attempt, successful or not.
	Ready() <-chan struct{}
	Status() registry.Status
}

// kicker is a Connector that can be asked to rediscover now.
type kicker interface{ Kick() }

// Connect starts the backend's discovery on first use and waits for its
// first attempt, up to ConnectTimeout. It fails if the context can't be
// used: discovery hasn't succeeded, or is still running when time is up.
func (b *Backend) Connect(ctx context.Context) error {
	if b.Start != nil {
		b.startOnce.Do(b.Start)
	}
	conn, ok := b.Catalog.(Connector)
	if !ok {
		if b.Catalog.Snapshot().Len() == 0 {
			return fmt.Errorf("context %q: API discovery has not succeeded yet; retry shortly", b.Name)
		}
		return nil
	}
	select {
	case <-conn.Ready():
	default:
		timer := time.NewTimer(ConnectTimeout)
		defer timer.Stop()
		select {
		case <-conn.Ready():
		case <-timer.C:
		case <-ctx.Done():
			return fmt.Errorf("context %q: %w", b.Name, ctx.Err())
		}
	}
	st := conn.Status()
	switch st.State {
	case registry.StateReady:
		return nil
	case registry.StateFailed:
		// Rediscover now, so a retry after fixing credentials or the
		// network works without waiting for the next scheduled attempt.
		if k, ok := conn.(kicker); ok {
			k.Kick()
		}
		return fmt.Errorf("context %q: can't reach the cluster: %w\n  (kubemcp retries in the background; call again once it is fixed, or read %s for its status)",
			b.Name, b.Explain(st.LastError), ContextURI(b.Name))
	default:
		return fmt.Errorf("context %q: still connecting after %s; call again shortly, or read %s for its status", b.Name, ConnectTimeout, ContextURI(b.Name))
	}
}

// StatusReport describes the context's connection as YAML: its state,
// what discovery found and what failed. It doesn't connect the context.
func (b *Backend) StatusReport() string {
	snap := b.Catalog.Snapshot()
	report := struct {
		Context     string   `json:"context"`
		Server      string   `json:"server,omitempty"`
		Namespace   string   `json:"namespace"`
		State       string   `json:"state"`
		Kinds       int      `json:"kinds"`
		Generation  uint64   `json:"generation,omitempty"`
		LastSuccess string   `json:"lastSuccess,omitempty"`
		LastError   string   `json:"lastError,omitempty"`
		Failed      []string `json:"failedGroupVersions,omitempty"`
		Note        string   `json:"note,omitempty"`
	}{Context: b.Name, Namespace: b.Namespace, Kinds: snap.Len(), Generation: snap.Generation}
	if b.Config != nil {
		report.Server = b.Config.Host
	}
	if conn, ok := b.Catalog.(Connector); ok {
		st := conn.Status()
		report.State = st.State.String()
		if !st.LastSuccess.IsZero() {
			report.LastSuccess = st.LastSuccess.UTC().Format(time.RFC3339)
		}
		if st.LastError != nil {
			report.LastError = b.Explain(st.LastError).Error()
		}
		if st.State == registry.StateNotStarted {
			report.Note = "connects on first use, or with the connect tool"
		}
	} else {
		report.State = registry.StateReady.String()
		if snap.Len() == 0 {
			report.State = registry.StateConnecting.String()
		}
	}
	for _, f := range snap.Failed() {
		report.Failed = append(report.Failed, f.GroupVersion.String()+": "+f.Err)
	}
	if len(report.Failed) > 0 {
		report.Note = strings.TrimPrefix(report.Note+"; kinds of failed group-versions are from the last successful discovery", "; ")
	}
	out, err := yaml.Marshal(report)
	if err != nil { // a struct of strings and numbers always marshals
		return fmt.Sprintf("context: %s\nerror: %v\n", b.Name, err)
	}
	return string(out)
}

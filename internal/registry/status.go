package registry

import "time"

// State is where a registry is in reaching its cluster.
type State int

// The states a registry moves through. Once discovery has succeeded the
// registry stays Ready: a later failure keeps the last kinds and shows in
// Status.LastError.
const (
	// StateNotStarted means Run hasn't been called.
	StateNotStarted State = iota
	// StateConnecting means Run is making its first discovery attempt.
	StateConnecting
	// StateReady means discovery has succeeded at least once.
	StateReady
	// StateFailed means every discovery attempt so far has failed.
	StateFailed
)

func (s State) String() string {
	switch s {
	case StateConnecting:
		return "connecting"
	case StateReady:
		return "ready"
	case StateFailed:
		return "failed"
	default:
		return "not started"
	}
}

// Status reports how a registry is doing at reaching its cluster. The
// kinds themselves, and group-versions that failed discovery, are on the
// Snapshot.
type Status struct {
	State State
	// LastError is the most recent discovery failure, cleared by the next
	// success. Partial failures of some group-versions are not errors;
	// see Snapshot.Failed.
	LastError error
	// LastSuccess is when discovery last succeeded; zero if never.
	LastSuccess time.Time
}

// Status reports the registry's state.
func (r *Registry) Status() Status {
	r.statusMu.Lock()
	defer r.statusMu.Unlock()
	st := Status{LastError: r.lastErr, LastSuccess: r.lastOK}
	switch {
	case !r.started:
		st.State = StateNotStarted
	case !r.lastOK.IsZero():
		st.State = StateReady
	case r.lastErr != nil:
		st.State = StateFailed
	default:
		st.State = StateConnecting
	}
	return st
}

// recordAttempt notes the outcome of a discovery attempt for Status.
func (r *Registry) recordAttempt(err error) {
	r.statusMu.Lock()
	defer r.statusMu.Unlock()
	r.lastErr = err
	if err == nil {
		r.lastOK = r.now()
	}
}

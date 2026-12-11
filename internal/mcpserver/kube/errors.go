package kube

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// Explain adds what the model needs to act on an API error: why it
// happened and what to do next. Errors it doesn't recognize, and nil, pass
// through unchanged.
func (b *Backend) Explain(err error) error {
	if err == nil || b == nil {
		return err
	}
	if hint := b.hint(err); hint != "" {
		return fmt.Errorf("%w\n  (%s)", err, hint)
	}
	return err
}

func (b *Backend) hint(err error) string {
	if h := b.pluginHint(err.Error()); h != "" {
		return h
	}
	switch {
	case apierrors.IsResourceExpired(err):
		return "continue token expired; repeat the call without continue"
	case isTimeout(err):
		limit := "the request timeout"
		if b.Timeout > 0 {
			limit = b.Timeout.String() + " (--request-timeout)"
		}
		return fmt.Sprintf("context %q: the API server did not answer within %s; check the network or VPN, or that the cluster is up", b.Name, limit)
	case apierrors.IsTooManyRequests(err):
		retry := "in a few seconds"
		if s, ok := apierrors.SuggestsClientDelay(err); ok && s > 0 {
			retry = "in " + (time.Duration(s) * time.Second).String()
		}
		return fmt.Sprintf("the API server is throttling requests (429); retry %s, or narrow the request", retry)
	case apierrors.IsUnauthorized(err):
		return fmt.Sprintf("credentials for context %q were rejected (401): log in again, e.g. aws sso login, gcloud auth login, az login or kubelogin, then retry", b.Name)
	case apierrors.IsForbidden(err):
		return "RBAC denies this; kubemcp acts as your kubeconfig user"
	}
	return ""
}

// isTimeout reports whether err is a request that ran out of time, on the
// client (the request timeout) or the server (504 and timeout statuses).
func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// Transient reports whether err is worth retrying: throttling, a server
// error or a timeout, rather than an answer like not-found or forbidden.
// Pollers keep going through these until their own deadline.
func Transient(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if isTimeout(err) || apierrors.IsTooManyRequests(err) {
		return true
	}
	var status apierrors.APIStatus
	return errors.As(err, &status) && status.Status().Code >= http.StatusInternalServerError
}

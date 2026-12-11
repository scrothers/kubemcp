package read

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/output"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/jsonpath"
)

const (
	defaultWaitTimeout = 30 * time.Second
	maxWaitTimeout     = 5 * time.Minute
)

const waitDescription = "Like `kubectl wait`: block until objects reach a state, up to timeout (default 30s, " +
	"at most 5m). for is `delete`, `create`, `condition=Ready`, `condition=Available=false`, or " +
	"`jsonpath={.status.phase}=Running` (without =VALUE, waits for the field to exist)."

// errWaitTimeout reports a wait that ran out of time.
var errWaitTimeout = errors.New("timed out waiting for the condition")

type waitInput struct {
	Context       string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource      string `json:"resource" jsonschema:"TYPE [NAME...] or TYPE/NAME..."`
	For           string `json:"for" jsonschema:"--for: delete, create, condition=NAME[=VALUE] or jsonpath={EXPR}[=VALUE]"`
	Namespace     string `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	AllNamespaces bool   `json:"allNamespaces,omitempty" jsonschema:"-A: with selector or all, across all namespaces"`
	Selector      string `json:"selector,omitempty" jsonschema:"-l: wait for the objects matching this label selector"`
	All           bool   `json:"all,omitempty" jsonschema:"--all: wait for every object of the type in the namespace"`
	Timeout       string `json:"timeout,omitempty" jsonschema:"--timeout: e.g. 60s or 2m"`
}

// waitCondition checks one object; obj is nil when it doesn't exist.
type waitCondition struct {
	describe string
	met      func(obj *unstructured.Unstructured, uid types.UID) (bool, error)
}

func parseWaitFor(s string) (waitCondition, error) {
	switch {
	case s == "delete":
		return waitCondition{"deleted", func(obj *unstructured.Unstructured, uid types.UID) (bool, error) {
			return obj == nil || (uid != "" && obj.GetUID() != uid), nil
		}}, nil
	case s == "create":
		return waitCondition{"created", func(obj *unstructured.Unstructured, _ types.UID) (bool, error) {
			return obj != nil, nil
		}}, nil
	case strings.HasPrefix(s, "condition="):
		name, value, _ := strings.Cut(strings.TrimPrefix(s, "condition="), "=")
		if name == "" {
			return waitCondition{}, fmt.Errorf("%w: for %q: want condition=NAME[=VALUE]", kube.ErrArgs, s)
		}
		value = cmp.Or(value, "True")
		return waitCondition{"condition met", func(obj *unstructured.Unstructured, _ types.UID) (bool, error) {
			return obj != nil && conditionIs(obj, name, value), nil
		}}, nil
	case strings.HasPrefix(s, "jsonpath="):
		return parseJSONPathWait(strings.TrimPrefix(s, "jsonpath="))
	default:
		return waitCondition{}, fmt.Errorf("%w: for %q: want delete, create, condition=NAME or jsonpath={EXPR}", kube.ErrArgs, s)
	}
}

// conditionIs reports whether status.conditions has a condition of the
// given type (case-insensitive) with the given status, observed for the
// object's current generation when the condition records one.
func conditionIs(obj *unstructured.Unstructured, name, value string) bool {
	conds, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, c := range conds {
		m, ok := c.(map[string]any)
		if !ok || !strings.EqualFold(fmt.Sprint(m["type"]), name) {
			continue
		}
		if g, ok := m["observedGeneration"].(int64); ok && g < obj.GetGeneration() {
			return false
		}
		return strings.EqualFold(fmt.Sprint(m["status"]), value)
	}
	return false
}

func parseJSONPathWait(s string) (waitCondition, error) {
	expr, value, hasValue := s, "", false
	if i := strings.LastIndex(s, "}="); i >= 0 {
		expr, value, hasValue = s[:i+1], s[i+2:], true
	}
	if !strings.HasPrefix(expr, "{") || !strings.HasSuffix(expr, "}") {
		return waitCondition{}, fmt.Errorf("%w: jsonpath %q: want {EXPR} or {EXPR}=VALUE", kube.ErrArgs, s)
	}
	jp := jsonpath.New("wait").AllowMissingKeys(true)
	if err := jp.Parse(expr); err != nil {
		return waitCondition{}, fmt.Errorf("%w: jsonpath %q: %w", kube.ErrArgs, expr, err)
	}
	return waitCondition{"condition met", func(obj *unstructured.Unstructured, _ types.UID) (bool, error) {
		if obj == nil {
			return false, nil
		}
		// A path that doesn't resolve yet is "not met", not a failure.
		results, _ := jp.FindResults(obj.Object)
		for _, rs := range results {
			for _, r := range rs {
				if !r.IsValid() || r.Interface() == nil {
					continue // an unset field is not a value
				}
				got := fmt.Sprint(r.Interface())
				if (!hasValue && got != "") || (hasValue && got == value) {
					return true, nil
				}
			}
		}
		return false, nil
	}}, nil
}

// redactedWait evaluates met against a redacted copy of each object, so a
// jsonpath condition can't confirm a guess at a Secret value.
func redactedWait(met func(*unstructured.Unstructured, types.UID) (bool, error)) func(*unstructured.Unstructured, types.UID) (bool, error) {
	return func(obj *unstructured.Unstructured, uid types.UID) (bool, error) {
		if obj != nil && isSecret(obj) {
			obj = obj.DeepCopy()
			output.Clean(obj, false)
		}
		return met(obj, uid)
	}
}

func (s *Tools) wait(ctx context.Context, req *mcp.CallToolRequest, in waitInput) (*mcp.CallToolResult, any, error) {
	cond, err := parseWaitFor(in.For)
	if err != nil {
		return nil, nil, err
	}
	if !s.RevealSecrets {
		cond.met = redactedWait(cond.met)
	}
	timeout := defaultWaitTimeout
	if in.Timeout != "" {
		if timeout, err = time.ParseDuration(in.Timeout); err != nil {
			return nil, nil, fmt.Errorf("timeout: %w", err)
		}
	}
	timeout = min(timeout, maxWaitTimeout)
	b, targets, err := s.Clusters.ResolveTargets(ctx, in.Context, in.Resource)
	if err != nil {
		return nil, nil, err
	}
	if in.For == "create" && (in.Selector != "" || in.All) {
		return nil, nil, fmt.Errorf("%w: for=create needs object names", kube.ErrArgs)
	}
	qs, err := kube.Select(ctx, b, targets, kube.Selection{
		Verb: "get", Namespace: in.Namespace, AllNamespaces: in.AllNamespaces, Selector: in.Selector, All: in.All,
	})
	if err != nil {
		return nil, nil, err
	}
	if len(qs) == 0 {
		return nil, nil, errors.New("no matching resources found")
	}

	deadline := time.Now().Add(timeout)
	prog := tools.NewProgress(req, timeout)
	ws := make([]*waiter, len(qs))
	for i, q := range qs {
		ws[i] = &waiter{q: q, ref: kube.KindRef(q.Kind) + "/" + q.Name}
	}
	s.waitAll(ctx, ws, cond, deadline, func(w *waiter, more int) {
		msg := "waiting for " + w.ref + ": " + in.For
		if more > 0 {
			msg += fmt.Sprintf(" (and %d more)", more)
		}
		prog.Report(ctx, msg)
	})

	var out strings.Builder
	failed := false
	for _, w := range ws {
		if w.err != nil {
			failed = true
			fmt.Fprintf(&out, "Error: %s: %v\n", w.ref, w.err)
			continue
		}
		fmt.Fprintf(&out, "%s %s\n", w.ref, cond.describe)
	}
	res := tools.Text(out.String())
	res.IsError = failed
	return res, nil, nil
}

// waiter is one object being waited on.
type waiter struct {
	q       kube.Query
	ref     string
	uid     types.UID
	seen    bool  // an answer has come back
	lastErr error // the last transient error, for a timeout
	done    bool
	err     error // why the wait ended unmet, once done
}

// waitParallel is how many objects one polling round checks at once.
const waitParallel = 8

// waitAll polls every waiter in rounds, a few requests at a time, until
// each has met cond, failed, or the shared deadline passes, so a target
// that never settles can't starve the others of their checks. tick is
// called after each round with the first waiter still pending.
func (s *Tools) waitAll(ctx context.Context, ws []*waiter, cond waitCondition, deadline time.Time, tick func(w *waiter, more int)) {
	ticker := time.NewTicker(s.Poll)
	defer ticker.Stop()
	for {
		var pending []*waiter
		for _, w := range ws {
			if !w.done {
				pending = append(pending, w)
			}
		}
		if len(pending) == 0 {
			return
		}
		sem := make(chan struct{}, waitParallel)
		var wg sync.WaitGroup
		for _, w := range pending {
			wg.Go(func() {
				sem <- struct{}{}
				defer func() { <-sem }()
				w.check(ctx, cond)
			})
		}
		wg.Wait()

		pending = slices.DeleteFunc(pending, func(w *waiter) bool { return w.done })
		if len(pending) == 0 {
			return
		}
		if !time.Now().Before(deadline) {
			for _, w := range pending {
				w.finish(errWaitTimeout)
				if w.lastErr != nil {
					w.err = fmt.Errorf("%w; last error: %w", errWaitTimeout, w.q.WrapErr(w.lastErr))
				}
			}
			return
		}
		tick(pending[0], len(pending)-1)
		select {
		case <-ctx.Done():
			for _, w := range pending {
				w.finish(ctx.Err())
			}
			return
		case <-ticker.C:
		}
	}
}

func (w *waiter) finish(err error) { w.done, w.err = true, err }

// check polls the object once, ending the wait if cond is met or the
// answer is final.
func (w *waiter) check(ctx context.Context, cond waitCondition) {
	obj, err := w.q.Client().Get(ctx, w.q.Name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		obj, w.seen = nil, true
	case kube.Transient(err):
		// Keep polling through throttling and server hiccups.
		w.lastErr = err
	case err != nil:
		w.finish(w.q.WrapErr(err))
		return
	case !w.seen:
		w.uid, w.seen = obj.GetUID(), true
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return
	}
	met, err := cond.met(obj, w.uid)
	if err != nil || met {
		w.finish(err)
	}
}

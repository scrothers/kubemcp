package kubetest

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// FakeAPI is a minimal kube-apiserver stand-in. Routes are keyed by
// "METHOD MODE PATH", where MODE is "table" for requests asking for
// server-side Table rendering and "json" otherwise.
type FakeAPI struct {
	*httptest.Server

	mu       sync.Mutex
	routes   map[string]string
	handlers map[string]http.HandlerFunc
	requests []RecordedRequest
}

// RecordedRequest is a request FakeAPI received.
type RecordedRequest struct {
	Method, Path, Query, ContentType, Body string
}

func defaultRoutes() map[string]string {
	return map[string]string{
		"GET table /api/v1/namespaces/default/pods":                 PodTable,
		"GET table /api/v1/pods":                                    PodTableAllNS,
		"GET table /api/v1/namespaces/default/pods/web-1":           PodTable,
		"GET table /api/v1/namespaces/default/secrets":              SecretTable,
		"GET json /api/v1/namespaces/default/pods":                  PodList,
		"GET json /api/v1/namespaces/default/pods/web-1":            Pod,
		"GET json /api/v1/namespaces/default/pods/multi":            MultiPod,
		"GET json /apis/apps/v1/namespaces/default/deployments/web": Deployment,
		"GET json /api/v1/namespaces/default/secrets/db":            Secret,
		"GET table /apis/metrics.k8s.io/v1beta1/nodes":              NodeMetricsList,
		"GET table /apis/example.com/v1/namespaces/default/widgets": `{"kind":"Table","apiVersion":"meta.k8s.io/v1","columnDefinitions":[{"name":"Name"}],"rows":[]}`,
		"GET json /apis/example.com/v1/namespaces/default/widgets":  `{"kind":"WidgetList","apiVersion":"example.com/v1","metadata":{},"items":[]}`,
		"GET json /api/v1/namespaces/default/events":                EventList,
		"GET json /api/v1/events":                                   `{"kind":"EventList","apiVersion":"v1","items":[]}`,
	}
}

// NewFakeAPI starts a FakeAPI with the default routes, closed when the
// test ends.
func NewFakeAPI(t *testing.T) *FakeAPI {
	t.Helper()
	f := &FakeAPI{routes: defaultRoutes(), handlers: map[string]http.HandlerFunc{}}
	f.Server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.Close)
	return f
}

// Handle overrides one route with a handler.
func (f *FakeAPI) Handle(key string, h http.HandlerFunc) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handlers[key] = h
}

// Route sets one route's response body.
func (f *FakeAPI) Route(key, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[key] = body
}

// Recorded returns requests other than GETs, in order.
func (f *FakeAPI) Recorded() []RecordedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []RecordedRequest
	for _, r := range f.requests {
		if r.Method != http.MethodGet {
			out = append(out, r)
		}
	}
	return out
}

func (f *FakeAPI) serve(w http.ResponseWriter, r *http.Request) {
	mode := "json"
	if strings.Contains(r.Header.Get("Accept"), "as=Table") {
		mode = "table"
	}
	key := r.Method + " " + mode + " " + r.URL.Path
	body, _ := io.ReadAll(r.Body)

	f.mu.Lock()
	f.requests = append(f.requests, RecordedRequest{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Content-Type"), string(body)})
	h, hasHandler := f.handlers[key]
	resp, hasRoute := f.routes[key]
	f.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.URL.Query().Get("continue") == LastPageToken:
		// Like a real server: the page after the fixtures' is the last.
		_, _ = io.WriteString(w, `{"kind":"List","apiVersion":"v1","metadata":{},"items":[]}`)
	case r.URL.Query().Get("continue") == "boom":
		w.WriteHeader(http.StatusInternalServerError)
	case hasHandler:
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		h(w, r)
	case hasRoute:
		_, _ = io.WriteString(w, resp)
	default:
		WriteStatus(w, http.StatusNotFound, "NotFound", "not found: "+r.URL.Path)
	}
}

// WriteStatus writes a Kubernetes Status error response.
func WriteStatus(w http.ResponseWriter, code int, reason, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"`+reason+`","code":`+strconv.Itoa(code)+`,"message":"`+msg+`"}`) //nolint:gosec // test server; the message comes from the test
}

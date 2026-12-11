package write

import (
	"net/http"
	"strings"
	"testing"
)

const dbSecret = `{"kind":"Secret","apiVersion":"v1","metadata":{"name":"db","namespace":"default","annotations":{"kubectl.kubernetes.io/last-applied-configuration":"{\"data\":{\"password\":\"c2VjcmV0\"}}"}},"data":{"password":"c2VjcmV0"}}`

func TestPatchRefusesSecretReads(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/secrets/db", dbSecret)
	runToolCases(t, e, "patch", []toolCase{
		{Name: "copy data", Args: map[string]any{"resource": "secret/db", "type": "json", "dryRun": true, "patch": `[{"op":"copy","from":"/data/password","path":"/type"}]`}, WantErr: true, Want: []string{"would read Secret data"}},
		{Name: "move stringData", Args: map[string]any{"resource": "secret/db", "type": "json", "dryRun": true, "patch": `[{"op":"move","from":"/stringData","path":"/metadata/labels"}]`}, WantErr: true, Want: []string{"would read Secret data"}},
		{Name: "copy parent", Args: map[string]any{"resource": "secret/db", "type": "json", "dryRun": true, "patch": `[{"op":"copy","from":"/metadata","path":"/metadata/labels/x"}]`}, WantErr: true, Want: []string{"would read Secret data"}},
		{Name: "copy root", Args: map[string]any{"resource": "secret/db", "type": "json", "dryRun": true, "patch": `[{"op":"copy","from":"","path":"/type"}]`}, WantErr: true, Want: []string{"would read Secret data"}},
		{Name: "test data", Args: map[string]any{"resource": "secret/db", "type": "json", "dryRun": true, "patch": `[{"op":"test","path":"/data/password","value":"c2VjcmV0"}]`}, WantErr: true, Want: []string{"would read Secret data"}},
		{Name: "not a list", Args: map[string]any{"resource": "secret/db", "type": "json", "dryRun": true, "patch": `{"op":"copy"}`}, WantErr: true, Want: []string{"list of operations"}},
	})
}

func TestPatchSecretAllowedOps(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		patch  string
		reveal bool
	}{
		{"replace data", `[{"op":"replace","path":"/data/password","value":"bmV3"}]`, false},
		{"copy label", `[{"op":"copy","from":"/metadata/labels/a","path":"/metadata/labels/b"}]`, false},
		{"reveal allows copy", `[{"op":"copy","from":"/data/password","path":"/type"}]`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var e *env
			if tc.reveal {
				e = newEnv(t, revealSecrets)
			} else {
				e = newEnv(t)
			}
			e.api.Route("GET json /api/v1/namespaces/default/secrets/db", dbSecret)
			e.api.Handle("PATCH json /api/v1/namespaces/default/secrets/db", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(dbSecret))
			})
			got, isErr := e.call(t, "patch", map[string]any{"resource": "secret/db", "type": "json", "dryRun": true, "patch": tc.patch})
			if isErr || strings.Contains(got, "would read Secret data") {
				t.Errorf("patch refused: %s", got)
			}
		})
	}
}

func TestAnnotateDoesNotEchoOldValue(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/secrets/db", dbSecret)
	got, isErr := e.call(t, "annotate", map[string]any{"resource": "secret/db", "dryRun": true, "changes": []string{"kubectl.kubernetes.io/last-applied-configuration=x"}})
	if !isErr || !strings.Contains(got, "already has a value") || strings.Contains(got, "c2VjcmV0") {
		t.Errorf("annotate refusal = %q, %v; want the refusal without the value", got, isErr)
	}
}

func TestConfirmIDBindsPayload(t *testing.T) {
	t.Parallel()
	a, b := confirmID("Patch 1 object(s)?", []byte(`{"a":1}`)), confirmID("Patch 1 object(s)?", []byte(`{"a":2}`))
	if a == b {
		t.Errorf("different payloads share confirmation id %s", a)
	}
	if again := confirmID("Patch 1 object(s)?", []byte(`{"a":1}`)); again != a {
		t.Errorf("confirmation id not stable: %s then %s", a, again)
	}
	if confirmID("ab", nil) == confirmID("a", []byte("b")) {
		t.Error("message and payload aren't separated")
	}
}

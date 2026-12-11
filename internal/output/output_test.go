package output

import (
	"errors"
	"maps"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestParseFormat(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in      string
		want    Format
		wantErr error
	}{
		{"", FormatTable, nil},
		{" YAML ", FormatYAML, nil},
		{"json", FormatJSON, nil},
		{"wide", FormatWide, nil},
		{"name", "", ErrFormat}, // not in the allowed list below
		{"xml", "", ErrFormat},
	}
	for _, tt := range tests {
		got, err := ParseFormat(tt.in, FormatTable, FormatTable, FormatWide, FormatYAML, FormatJSON)
		if got != tt.want || !errors.Is(err, tt.wantErr) {
			t.Errorf("ParseFormat(%q) = %q, %v; want %q, %v", tt.in, got, err, tt.want, tt.wantErr)
		}
	}
}

func object(apiVersion, kind string, extra map[string]any) *unstructured.Unstructured {
	obj := map[string]any{
		"apiVersion": apiVersion,
		"kind":       kind,
		"metadata": map[string]any{
			"name":          "x",
			"managedFields": []any{map[string]any{"manager": "kubectl"}},
			"annotations":   map[string]any{lastAppliedAnnotation: "{}"},
		},
	}
	maps.Copy(obj, extra)
	return &unstructured.Unstructured{Object: obj}
}

func TestCleanStripsNoise(t *testing.T) {
	t.Parallel()
	u := object("apps/v1", "Deployment", nil)
	Clean(u, false)
	if _, found, _ := unstructured.NestedFieldNoCopy(u.Object, "metadata", "managedFields"); found {
		t.Error("managedFields kept")
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(u.Object, "metadata", "annotations"); found {
		t.Error("empty annotations map kept")
	}

	u = object("apps/v1", "Deployment", nil)
	u.SetAnnotations(map[string]string{lastAppliedAnnotation: "{}", "keep": "me"})
	Clean(u, false)
	if got := u.GetAnnotations(); len(got) != 1 || got["keep"] != "me" {
		t.Errorf("annotations = %v, want only keep", got)
	}
}

func TestCleanRedactsSecrets(t *testing.T) {
	t.Parallel()
	secret := func() *unstructured.Unstructured {
		return object("v1", "Secret", map[string]any{
			"data":       map[string]any{"password": "aHVudGVyMg==", "token": "YWJj"}, // "hunter2", "abc"
			"stringData": map[string]any{"plain": "hello"},
		})
	}

	u := secret()
	Clean(u, false)
	data := u.Object["data"].(map[string]any)
	if data["password"] != "<redacted: 7 bytes>" || data["token"] != "<redacted: 3 bytes>" {
		t.Errorf("data = %v", data)
	}
	if got := u.Object["stringData"].(map[string]any)["plain"]; got != "<redacted: 5 bytes>" {
		t.Errorf("stringData.plain = %v", got)
	}

	u = secret()
	Clean(u, true)
	if got := u.Object["data"].(map[string]any)["password"]; got != "aHVudGVyMg==" {
		t.Errorf("revealSecrets: password = %v, want original", got)
	}

	// Only core/v1 Secrets are redacted; a CRD named Secret is not.
	u = object("example.com/v1", "Secret", map[string]any{"data": map[string]any{"k": "v"}})
	Clean(u, false)
	if got := u.Object["data"].(map[string]any)["k"]; got != "v" {
		t.Errorf("non-core Secret redacted: %v", got)
	}
}

func TestEncode(t *testing.T) {
	t.Parallel()
	v := map[string]any{"a": 1}
	if got, err := Encode(v, FormatYAML); err != nil || got != "a: 1\n" {
		t.Errorf("Encode(yaml) = %q, %v", got, err)
	}
	if got, err := Encode(v, FormatJSON); err != nil || got != "{\n  \"a\": 1\n}" {
		t.Errorf("Encode(json) = %q, %v", got, err)
	}
	if _, err := Encode(v, FormatTable); !errors.Is(err, ErrFormat) {
		t.Errorf("Encode(table) error = %v, want ErrFormat", err)
	}
	if _, err := Encode(make(chan int), FormatJSON); err == nil {
		t.Error("Encode(chan, json) error = nil")
	}
	if _, err := Encode(make(chan int), FormatYAML); err == nil {
		t.Error("Encode(chan, yaml) error = nil")
	}
}

func TestTable(t *testing.T) {
	t.Parallel()
	tbl := &metav1.Table{
		ColumnDefinitions: []metav1.TableColumnDefinition{
			{Name: "Name"}, {Name: "Ready"}, {Name: "Node", Priority: 1},
		},
		Rows: []metav1.TableRow{
			{Cells: []any{"web-1", true, "n1"}, Object: runtime.RawExtension{Raw: []byte(`{"metadata":{"namespace":"prod"}}`)}},
			{Cells: []any{"web-2", nil}},
		},
	}

	got := Table(tbl, TableOptions{})
	want := "NAME   READY\nweb-1  true\nweb-2  <none>\n"
	if got != want {
		t.Errorf("Table() =\n%s\nwant\n%s", got, want)
	}

	got = Table(tbl, TableOptions{Wide: true, Namespace: true})
	want = "NAMESPACE  NAME   READY   NODE\nprod       web-1  true    n1\n           web-2  <none>  <none>\n"
	if got != want {
		t.Errorf("Table(wide, ns) =\n%s\nwant\n%s", got, want)
	}
}

func TestCell(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in   any
		want string
	}{
		{nil, "<none>"},
		{"a\tb\n  c", "a b c"},
		{float64(3), "3"},
		{1.5, "1.5"},
		{int64(7), "7"},
		{false, "false"},
		{[]int{1}, "[1]"},
	}
	for _, tt := range tests {
		if got := Cell(tt.in); got != tt.want {
			t.Errorf("Cell(%#v) = %q, want %q", tt.in, got, tt.want)
		}
	}
	if !strings.Contains(Cell(1e20), "e+20") {
		t.Errorf("Cell(1e20) = %q", Cell(1e20))
	}
}

func TestColumns(t *testing.T) {
	t.Parallel()
	got := Columns([]string{"NAME", "IMAGE"}, [][]string{{"web", "nginx:1.27"}, {"database", "<none>"}})
	want := "NAME      IMAGE\nweb       nginx:1.27\ndatabase  <none>\n"
	if got != want {
		t.Errorf("Columns =\n%s\nwant\n%s", got, want)
	}
}

func TestEncodeJSONKeepsAngleBrackets(t *testing.T) {
	t.Parallel()
	got, err := Encode(map[string]any{"k": "<redacted: 7 bytes> & more"}, FormatJSON)
	if err != nil {
		t.Fatal(err)
	}
	if want := "{\n  \"k\": \"<redacted: 7 bytes> & more\"\n}"; got != want {
		t.Errorf("Encode = %q, want %q", got, want)
	}
}

func TestRedactedSize(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		v    any
		b64  bool
		want int
	}{
		{"padded", "aHVudGVyMg==", true, 7},
		{"unpadded", "aHVudGVyMg", true, 7},
		{"invalid", "!!!", true, 3},
		{"plain", "hello", false, 5},
		{"number", 12345, false, 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := redactedSize(tt.v, tt.b64); got != tt.want {
				t.Errorf("redactedSize(%v) = %d, want %d", tt.v, got, tt.want)
			}
		})
	}
}

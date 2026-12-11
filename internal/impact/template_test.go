package impact

import "testing"

func deploy(replicas, image, extra string) string {
	return `kind: Deployment
metadata: {name: web, namespace: default}
spec:
  replicas: ` + replicas + `
` + extra + `
  template:
    spec:
      containers: [{name: app, image: ` + image + `}]
`
}

func TestTemplateChange(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		before, after string
		want          []string
	}{
		{"image", deploy("3", "app:1", ""), deploy("3", "app:2", ""),
			[]string{"rolling restart of 3 pods (Deployment web)", "image app: app:1 → app:2"}},
		{"single replica", deploy("1", "app:1", ""), deploy("1", "app:2", ""), []string{"rolling restart of 1 pod", "image app"}},
		{"unchanged", deploy("3", "app:1", ""), deploy("5", "app:1", ""), nil},
		{"recreate", deploy("2", "app:1", ""), deploy("2", "app:2", "  strategy: {type: Recreate}"),
			[]string{"rolling restart of 2 pods", "strategy is Recreate", "image app"}},
		{"paused", deploy("2", "app:1", ""), deploy("2", "app:2", "  paused: true"),
			[]string{"rolling restart", "is paused", "image app"}},
		{"statefulset on delete",
			"kind: StatefulSet\nmetadata: {name: db}\nspec: {updateStrategy: {type: OnDelete}, template: {spec: {containers: [{name: c, image: a}]}}}",
			"kind: StatefulSet\nmetadata: {name: db}\nspec: {updateStrategy: {type: OnDelete}, template: {spec: {containers: [{name: c, image: b}]}}}",
			[]string{"updateStrategy is OnDelete", "image c: a → b"}},
		{"daemonset",
			"kind: DaemonSet\nmetadata: {name: agent}\nspec: {template: {spec: {containers: [{name: c, image: a}]}}}",
			"kind: DaemonSet\nmetadata: {name: agent}\nspec: {template: {spec: {containers: [{name: c, image: a}], initContainers: [{name: i, image: z}]}}}",
			[]string{"rolling restart of one pod per node", "image i: added (z)"}},
		{"container removed",
			"kind: Deployment\nmetadata: {name: web}\nspec: {template: {spec: {containers: [{name: a, image: x1}, {name: b, image: y1}]}}}",
			"kind: Deployment\nmetadata: {name: web}\nspec: {template: {spec: {containers: [{name: a, image: x1}], tolerations: [{key: k}]}}}",
			[]string{"rolling restart of 1 pod", "image b: removed (y1)"}},
		{"other kind", "kind: ConfigMap\nmetadata: {name: c}", "kind: ConfigMap\nmetadata: {name: c}\ndata: {a: b}", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			wantFindings(t, TemplateChange(obj(t, tt.before), obj(t, tt.after)), tt.want...)
		})
	}
	if got := TemplateChange(nil, obj(t, deploy("1", "a", ""))); got != nil {
		t.Errorf("create reported %v", got)
	}
}

package impact

import "testing"

func pdb(name string, allowed string, extra string) string {
	status := ""
	if allowed != "" {
		status = "\nstatus: {disruptionsAllowed: " + allowed + "}"
	}
	return "kind: PodDisruptionBudget\nmetadata: {name: " + name + ", namespace: default}\nspec:\n  selector: {matchLabels: {app: web}}\n" + extra + status
}

func pod(name, labels string) string {
	return "kind: Pod\nmetadata: {name: " + name + ", namespace: default, labels: {" + labels + "}}"
}

func TestEviction(t *testing.T) {
	t.Parallel()
	pods := objs(t, pod("a", "app: web"), pod("b", "app: web"), pod("c", "app: other"))
	tests := []struct {
		name  string
		pdbs  []string
		evict bool
		want  []string
	}{
		{"blocks", []string{pdb("web", "0", "")}, true, []string{"risk: PodDisruptionBudget default/web allows 0 disruptions"}},
		{"partial", []string{pdb("web", "1", "")}, true, []string{"warn: PodDisruptionBudget default/web allows 1 disruption(s) but 2 of its pods"}},
		{"enough", []string{pdb("web", "2", "")}, true, nil},
		{"unknown status", []string{pdb("web", "", "")}, true, nil},
		{"delete bypasses", []string{pdb("web", "0", "")}, false, []string{"warn: deleting bypasses PodDisruptionBudget default/web, which covers 2"}},
		{"not covered", []string{"kind: PodDisruptionBudget\nmetadata: {name: x, namespace: default}\nspec: {selector: {matchLabels: {app: nope}}}\nstatus: {disruptionsAllowed: 0}"}, true, nil},
		{"other namespace", []string{"kind: PodDisruptionBudget\nmetadata: {name: x, namespace: other}\nspec: {selector: {matchLabels: {app: web}}}\nstatus: {disruptionsAllowed: 0}"}, true, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			wantFindings(t, Eviction(objs(t, tt.pdbs...), pods, tt.evict), tt.want...)
		})
	}
}

func TestScaleChange(t *testing.T) {
	t.Parallel()
	web := obj(t, "kind: Deployment\nmetadata: {name: web, namespace: default}\nspec: {replicas: 3, template: {metadata: {labels: {app: web}}}}")
	budgets := objs(t, pdb("min", "1", "  minAvailable: 2"), pdb("pct", "1", "  minAvailable: 50%"),
		"kind: PodDisruptionBudget\nmetadata: {name: elsewhere, namespace: other}\nspec: {minAvailable: 5, selector: {matchLabels: {app: web}}}")
	tests := []struct {
		name string
		to   int64
		want []string
	}{
		{"down", 1, []string{"info: scaling Deployment web down from 3 to 1 removes 2 pod(s)", "warn: 1 replicas is below minAvailable 2 of PodDisruptionBudget default/min"}},
		{"to zero", 0, []string{"warn: scaling Deployment web to 0 stops all of its 3 pod(s)", "below minAvailable 2"}},
		{"up", 5, []string{"info: scaling Deployment web up from 3 to 5 adds 2 pod(s)"}},
		{"same", 3, nil},
		{"down within budget", 2, []string{"removes 1 pod(s)"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			wantFindings(t, ScaleChange(web, tt.to, budgets), tt.want...)
		})
	}
}

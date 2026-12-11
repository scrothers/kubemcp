package impact

import "testing"

func TestLabelChange(t *testing.T) {
	t.Parallel()
	sel := Selectors{
		Services:        objs(t, "kind: Service\nmetadata: {name: web}\nspec: {selector: {app: web}}", "kind: Service\nmetadata: {name: headless}\nspec: {}"),
		NetworkPolicies: objs(t, "kind: NetworkPolicy\nmetadata: {name: deny}\nspec: {podSelector: {matchLabels: {tier: fe}}}", "kind: NetworkPolicy\nmetadata: {name: all}\nspec: {podSelector: {}}"),
		PDBs:            objs(t, "kind: PodDisruptionBudget\nmetadata: {name: web}\nspec: {selector: {matchLabels: {app: web}}}"),
		Owners:          objs(t, "kind: ReplicaSet\nmetadata: {name: web-abc}\nspec: {selector: {matchLabels: {app: web}}}"),
	}
	got := LabelChange("pod web-1", map[string]string{"app": "web", "tier": "fe"}, map[string]string{"tier": "fe"}, sel)
	wantFindings(t, Sort(got),
		"risk: pod web-1: no longer matches the selector of ReplicaSet web-abc",
		"warn: pod web-1: leaves PodDisruptionBudget web",
		"warn: pod web-1: leaves Service web")

	// Changing an unrelated label moves nothing; "all" and "headless" never move.
	wantFindings(t, LabelChange("pod web-1", map[string]string{"app": "web"}, map[string]string{"app": "web", "x": "y"}, sel))

	// Gaining labels joins selectors.
	got = LabelChange("pods of Deployment web", map[string]string{"tier": "be"}, map[string]string{"app": "web", "tier": "fe"}, Selectors{
		Services: sel.Services, NetworkPolicies: sel.NetworkPolicies, PDBs: sel.PDBs, Owners: sel.Owners,
	})
	wantFindings(t, Sort(got),
		"info: pods of Deployment web: joins NetworkPolicy deny",
		"info: pods of Deployment web: joins PodDisruptionBudget web",
		"info: pods of Deployment web: joins Service web",
		"info: pods of Deployment web: starts matching the selector of ReplicaSet web-abc")

	// A template relabel has no owners to release it.
	wantFindings(t, LabelChange("pods of Deployment web", map[string]string{"app": "web"}, map[string]string{"app": "api"}, Selectors{Services: sel.Services}),
		"warn: pods of Deployment web: leaves Service web")
}

func TestServiceSelector(t *testing.T) {
	t.Parallel()
	pods := objs(t, pod("a", "app: web"), pod("b", "app: web"), pod("c", "app: api"))
	svc := func(selector string) string {
		return "kind: Service\nmetadata: {name: web, namespace: default}\nspec: {selector: {" + selector + "}}"
	}
	tests := []struct {
		name          string
		before, after string
		want          []string
	}{
		{"moves", svc("app: web"), svc("app: api"), []string{"info: Service web selector change: matches 1 pod(s) instead of 2"}},
		{"to nothing", svc("app: web"), svc("app: gone"), []string{"risk: Service web selector matches no pods after this change (it matched 2)"}},
		{"removed", svc("app: web"), "kind: Service\nmetadata: {name: web}\nspec: {}", []string{"risk: Service web has no selector after this change"}},
		{"unchanged", svc("app: web"), svc("app: web"), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			wantFindings(t, ServiceSelector(obj(t, tt.before), obj(t, tt.after), pods), tt.want...)
		})
	}
	if got := ServiceSelector(nil, obj(t, svc("app: web")), pods); got != nil {
		t.Errorf("create reported %v", got)
	}
}

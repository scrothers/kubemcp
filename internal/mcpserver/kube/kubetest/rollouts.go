package kubetest

import "fmt"

// appTemplate is the pod template of revision n of the "app" deployment.
func appTemplate(n int, hash bool) string {
	labels := `"app": "app"`
	if hash {
		labels += fmt.Sprintf(`, "pod-template-hash": "h%d"`, n)
	}
	return fmt.Sprintf(`{"metadata": {"labels": {%s}}, "spec": {"containers": [{"name": "app", "image": "app:%d"}]}}`, labels, n)
}

func appDeployment(name string, paused bool) string {
	return fmt.Sprintf(`{"kind": "Deployment", "apiVersion": "apps/v1",
  "metadata": {"name": %q, "namespace": "default", "uid": "uid-app", "annotations": {"deployment.kubernetes.io/revision": "2", "team": "a"}},
  "spec": {"paused": %t, "selector": {"matchLabels": {"app": "app"}}, "template": %s}}`, name, paused, appTemplate(2, false))
}

func appReplicaSet(n int, cause, owner string) string {
	return fmt.Sprintf(`{"kind": "ReplicaSet", "apiVersion": "apps/v1",
  "metadata": {"name": "app-h%d", "namespace": "default",
    "annotations": {"deployment.kubernetes.io/revision": "%d", "kubernetes.io/change-cause": %q, "deployment.kubernetes.io/desired-replicas": "1"},
    "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment", "name": "app", "uid": %q, "controller": true}]},
  "spec": {"template": %s}}`, n, n, cause, owner, appTemplate(n, true))
}

func dbRevision(n int) string {
	return fmt.Sprintf(`{"kind": "ControllerRevision", "apiVersion": "apps/v1",
  "metadata": {"name": "db-%d", "namespace": "default",
    "ownerReferences": [{"apiVersion": "apps/v1", "kind": "StatefulSet", "name": "db", "uid": "uid-db", "controller": true}]},
  "revision": %d,
  "data": {"spec": {"template": {"$patch": "replace", "metadata": {"labels": {"app": "db"}}, "spec": {"containers": [{"name": "db", "image": "db:%d"}]}}}}}`, n, n, n)
}

// RolloutRoutes serves rollout histories:
//   - deployment "app" at revision 2 (image app:2), with ReplicaSets for
//     revisions 1 (change cause "first") and 2, and one it doesn't control;
//   - deployment "frozen", the same but paused;
//   - statefulset "db" at revision 2 (image db:2), with
//     ControllerRevisions 1 and 2.
//
// PATCHes to them succeed and are recorded.
func RolloutRoutes(api *FakeAPI) {
	const deps = "/apis/apps/v1/namespaces/default/deployments/"
	api.Route("GET json "+deps+"app", appDeployment("app", false))
	api.Route("GET json "+deps+"frozen", appDeployment("frozen", true))
	api.Route("PATCH json "+deps+"app", appDeployment("app", false))
	api.Route("PATCH json "+deps+"frozen", appDeployment("frozen", true))
	api.Route("GET json /apis/apps/v1/namespaces/default/replicasets", `{"kind": "ReplicaSetList", "apiVersion": "apps/v1", "metadata": {}, "items": [`+
		appReplicaSet(2, "", "uid-app")+`,`+appReplicaSet(1, "first", "uid-app")+`,`+appReplicaSet(7, "stray", "uid-other")+`]}`)
	sts := `{"kind": "StatefulSet", "apiVersion": "apps/v1",
  "metadata": {"name": "db", "namespace": "default", "uid": "uid-db"},
  "spec": {"selector": {"matchLabels": {"app": "db"}}, "template": {"metadata": {"labels": {"app": "db"}}, "spec": {"containers": [{"name": "db", "image": "db:2"}]}}},
  "status": {"updateRevision": "db-2"}}`
	api.Route("GET json /apis/apps/v1/namespaces/default/statefulsets/db", sts)
	api.Route("PATCH json /apis/apps/v1/namespaces/default/statefulsets/db", sts)
	api.Route("GET json /apis/apps/v1/namespaces/default/controllerrevisions", `{"kind": "ControllerRevisionList", "apiVersion": "apps/v1", "metadata": {}, "items": [`+
		dbRevision(1)+`,`+dbRevision(2)+`]}`)
}

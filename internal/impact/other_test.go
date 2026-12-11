package impact

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestHPAOverride(t *testing.T) {
	t.Parallel()
	web := obj(t, "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: web, namespace: default}")
	hpas := objs(t,
		"kind: HorizontalPodAutoscaler\nmetadata: {name: web, namespace: default}\nspec: {minReplicas: 2, maxReplicas: 10, scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: web}}",
		"kind: HorizontalPodAutoscaler\nmetadata: {name: nomin, namespace: default}\nspec: {maxReplicas: 4, scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: web}}",
		"kind: HorizontalPodAutoscaler\nmetadata: {name: other, namespace: default}\nspec: {maxReplicas: 4, scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: api}}",
		"kind: HorizontalPodAutoscaler\nmetadata: {name: wrongkind, namespace: default}\nspec: {maxReplicas: 4, scaleTargetRef: {apiVersion: apps/v1, kind: StatefulSet, name: web}}",
		"kind: HorizontalPodAutoscaler\nmetadata: {name: wronggroup, namespace: default}\nspec: {maxReplicas: 4, scaleTargetRef: {apiVersion: example.com/v1, kind: Deployment, name: web}}",
		"kind: HorizontalPodAutoscaler\nmetadata: {name: elsewhere, namespace: other}\nspec: {maxReplicas: 4, scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: web}}",
	)
	wantFindings(t, HPAOverride(web, hpas),
		"warn: HorizontalPodAutoscaler web (2 to 10 replicas) manages Deployment web and will override a replica change",
		"warn: HorizontalPodAutoscaler nomin (1 to 4 replicas)")
	wantFindings(t, HPAOverride(web, nil))
}

func TestGitOps(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		manifest string
		want     []string
	}{
		{"argo tracking id", "kind: Deployment\nmetadata: {name: a, annotations: {argocd.argoproj.io/tracking-id: 'shop:apps/Deployment:default/a'}}",
			[]string{"warn: managed by Argo CD application shop; self-heal"}},
		{"argo label", "kind: Deployment\nmetadata: {name: a, labels: {argocd.argoproj.io/instance: shop}}", []string{"Argo CD application shop"}},
		{"argo manager only", "kind: Deployment\nmetadata: {name: a, managedFields: [{manager: argocd-controller}]}", []string{"warn: managed by Argo CD;"}},
		{"argo app controller", "kind: Deployment\nmetadata: {name: a, managedFields: [{manager: argocd-application-controller}]}", []string{"managed by Argo CD;"}},
		{"flux kustomize", "kind: Deployment\nmetadata: {name: a, labels: {kustomize.toolkit.fluxcd.io/name: apps, kustomize.toolkit.fluxcd.io/namespace: flux-system}}",
			[]string{"warn: managed by Flux Kustomization flux-system/apps; the next reconcile"}},
		{"flux kustomize manager", "kind: Deployment\nmetadata: {name: a, managedFields: [{manager: kustomize-controller}]}", []string{"warn: managed by Flux; the next reconcile"}},
		{"flux helm", "kind: Deployment\nmetadata: {name: a, labels: {helm.toolkit.fluxcd.io/name: shop, helm.toolkit.fluxcd.io/namespace: default}}",
			[]string{"managed by Flux HelmRelease default/shop"}},
		{"flux helm no namespace", "kind: Deployment\nmetadata: {name: a, labels: {helm.toolkit.fluxcd.io/name: shop}}", []string{"managed by Flux HelmRelease shop"}},
		{"flux helm manager", "kind: Deployment\nmetadata: {name: a, managedFields: [{manager: helm-controller}]}", []string{"managed by Flux;"}},
		{"helm", "kind: Deployment\nmetadata: {name: a, labels: {app.kubernetes.io/managed-by: Helm}, annotations: {meta.helm.sh/release-name: shop}}",
			[]string{"info: installed by Helm release shop"}},
		{"helm annotation without the label", "kind: Deployment\nmetadata: {name: a, annotations: {meta.helm.sh/release-name: shop}}", nil},
		{"kubectl only", "kind: Deployment\nmetadata: {name: a, managedFields: [{manager: kubectl-client-side-apply}]}", nil},
		{"hostile text", "kind: Deployment\nmetadata:\n  name: a\n  annotations:\n    argocd.argoproj.io/tracking-id: \"x\\nrisk: forged:y\"", []string{"Argo CD application x risk"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := GitOps(obj(t, tt.manifest))
			wantFindings(t, got, tt.want...)
			for _, f := range got {
				if strings.Contains(f.Text, "\n") {
					t.Errorf("finding spans lines: %q", f.Text)
				}
			}
		})
	}
}

func TestDeleteCascade(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		manifest string
		orphan   bool
		want     []string
	}{
		{"deployment", "kind: Deployment\nmetadata: {name: web}\nspec: {replicas: 3}", false, []string{"warn: deleting Deployment web also deletes its ReplicaSets and 3 pod(s)"}},
		{"deployment default replicas", "kind: Deployment\nmetadata: {name: web}", false, []string{"1 pod(s)"}},
		{"replicaset", "kind: ReplicaSet\nmetadata: {name: web-1}\nspec: {replicas: 2}", false, []string{"its 2 pod(s)"}},
		{"statefulset", "kind: StatefulSet\nmetadata: {name: db}\nspec: {replicas: 3}", false, []string{"3 pod(s); the PersistentVolumeClaims it created are kept"}},
		{"daemonset", "kind: DaemonSet\nmetadata: {name: agent}\nstatus: {desiredNumberScheduled: 5}", false, []string{"its 5 pod(s), one per node"}},
		{"cronjob", "kind: CronJob\nmetadata: {name: nightly}", false, []string{"its Jobs and their pods"}},
		{"job", "kind: Job\nmetadata: {name: j}", false, []string{"its pods"}},
		{"orphan", "kind: Deployment\nmetadata: {name: web}", true, []string{"warn: cascade=orphan leaves the dependents of Deployment web running"}},
		{"namespace", "kind: Namespace\nmetadata: {name: prod}", false, []string{"risk: deleting Namespace prod deletes every object in it"}},
		{"crd", "kind: CustomResourceDefinition\nmetadata: {name: widgets.example.com}\nspec: {group: example.com, names: {kind: Widget}}", false,
			[]string{"risk: deleting the CRD deletes every Widget.example.com object"}},
		{"managed pod", "kind: Pod\nmetadata: {name: p, ownerReferences: [{kind: ReplicaSet, name: web-1, controller: true}]}", false, []string{"info: ReplicaSet web-1 manages this pod and will create a replacement"}},
		{"bare pod", "kind: Pod\nmetadata: {name: p, ownerReferences: [{kind: Foo, name: x}]}", false, []string{"warn: Pod p has no controller"}},
		{"other kind", "kind: ConfigMap\nmetadata: {name: c}", false, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			wantFindings(t, DeleteCascade(obj(t, tt.manifest), tt.orphan), tt.want...)
		})
	}
}

func TestPVCReclaim(t *testing.T) {
	t.Parallel()
	pvc := obj(t, "kind: PersistentVolumeClaim\nmetadata: {name: data}")
	pvFor := func(policy string) string {
		return "kind: PersistentVolume\nmetadata: {name: pv-1}\nspec: {persistentVolumeReclaimPolicy: " + policy + "}"
	}
	tests := []struct {
		name string
		pv   *string
		want []string
	}{
		{"delete", ptr(pvFor("Delete")), []string{"risk: PersistentVolume pv-1 has reclaimPolicy Delete: the volume and its data are destroyed"}},
		{"retain", ptr(pvFor("Retain")), []string{"info: PersistentVolume pv-1 has reclaimPolicy Retain"}},
		{"recycle", ptr(pvFor("Recycle")), []string{"warn: PersistentVolume pv-1 has reclaimPolicy Recycle"}},
		{"unset", ptr("kind: PersistentVolume\nmetadata: {name: pv-1}"), nil},
		{"unbound", nil, []string{"info: PersistentVolumeClaim data is not bound"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var pv *unstructured.Unstructured
			if tt.pv != nil {
				pv = obj(t, *tt.pv)
			}
			wantFindings(t, PVCReclaim(pvc, pv), tt.want...)
		})
	}
}

func ptr[T any](v T) *T { return &v }

func TestIngressBackends(t *testing.T) {
	t.Parallel()
	svc := obj(t, "kind: Service\nmetadata: {name: web, namespace: default}")
	ingresses := objs(t,
		"kind: Ingress\nmetadata: {name: site, namespace: default}\nspec: {rules: [{http: {paths: [{backend: {service: {name: api}}}, {backend: {service: {name: web}}}]}}]}",
		"kind: Ingress\nmetadata: {name: fallback, namespace: default}\nspec: {defaultBackend: {service: {name: web}}}",
		"kind: Ingress\nmetadata: {name: unrelated, namespace: default}\nspec: {rules: [{host: x}, {http: {paths: [{backend: {service: {name: api}}}]}}]}",
		"kind: Ingress\nmetadata: {name: elsewhere, namespace: other}\nspec: {defaultBackend: {service: {name: web}}}",
	)
	wantFindings(t, Sort(IngressBackends(svc, ingresses)),
		"risk: Ingress fallback routes to Service web",
		"risk: Ingress site routes to Service web")
}

func TestCordon(t *testing.T) {
	t.Parallel()
	pods := objs(t,
		"kind: Pod\nmetadata: {name: a}\nstatus: {phase: Running}",
		"kind: Pod\nmetadata: {name: b, ownerReferences: [{kind: DaemonSet, name: agent, controller: true}]}\nstatus: {phase: Running}",
		"kind: Pod\nmetadata: {name: c}\nstatus: {phase: Succeeded}",
	)
	wantFindings(t, Cordon("n1", true, pods), "info: node n1 stops taking new pods; its 2 pod(s) keep running (1 from DaemonSets)")
	wantFindings(t, Cordon("n1", false, pods), "info: node n1 accepts new pods again")
}

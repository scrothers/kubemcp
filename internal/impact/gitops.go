package impact

import (
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Labels and annotations the GitOps tools stamp on what they manage.
const (
	argoTrackingID  = "argocd.argoproj.io/tracking-id"
	argoInstance    = "argocd.argoproj.io/instance"
	fluxKustomize   = "kustomize.toolkit.fluxcd.io"
	fluxHelm        = "helm.toolkit.fluxcd.io"
	helmReleaseName = "meta.helm.sh/release-name"
)

// GitOps reports the controllers that manage obj and may revert a change
// made outside their source: Argo CD, Flux's kustomize and helm
// controllers, and Helm itself. It reads the object's tracking labels and
// annotations and the field managers in its managedFields.
func GitOps(obj *unstructured.Unstructured) []Finding {
	managers := fieldManagers(obj)
	lbls, anns := obj.GetLabels(), obj.GetAnnotations()
	var out []Finding

	argoApp := argoApplication(lbls, anns)
	if argoApp != "" || slices.Contains(managers, "argocd-controller") || slices.Contains(managers, "argocd-application-controller") {
		who := "Argo CD"
		if argoApp != "" {
			who += " application " + clean(argoApp)
		}
		out = append(out, Finding{Warn, "managed by " + who + "; self-heal or the next sync may revert this change"})
	}
	if name := lbls[fluxKustomize+"/name"]; name != "" || slices.Contains(managers, "kustomize-controller") {
		out = append(out, Finding{Warn, "managed by Flux" + fluxRef(" Kustomization", lbls, fluxKustomize) + "; the next reconcile may revert this change"})
	}
	if name := lbls[fluxHelm+"/name"]; name != "" || slices.Contains(managers, "helm-controller") {
		out = append(out, Finding{Warn, "managed by Flux" + fluxRef(" HelmRelease", lbls, fluxHelm) + "; the next reconcile may revert this change"})
	}
	if release := anns[helmReleaseName]; release != "" && lbls["app.kubernetes.io/managed-by"] == "Helm" {
		out = append(out, Finding{Info, fmt.Sprintf("installed by Helm release %s; the next helm upgrade overwrites changes made outside the chart", clean(release))})
	}
	return out
}

// argoApplication names the Argo CD application tracking an object: from
// the tracking-id annotation ("app:group/Kind:namespace/name") or the
// instance label.
func argoApplication(lbls, anns map[string]string) string {
	if id := anns[argoTrackingID]; id != "" {
		app, _, _ := strings.Cut(id, ":")
		return app
	}
	return lbls[argoInstance]
}

// fluxRef renders " kind namespace/name" from a Flux controller's labels.
func fluxRef(kind string, lbls map[string]string, prefix string) string {
	name := lbls[prefix+"/name"]
	if name == "" {
		return ""
	}
	if ns := lbls[prefix+"/namespace"]; ns != "" {
		name = ns + "/" + name
	}
	return kind + " " + clean(name)
}

func fieldManagers(obj *unstructured.Unstructured) []string {
	fields := obj.GetManagedFields()
	out := make([]string, 0, len(fields))
	for _, mf := range fields {
		out = append(out, mf.Manager)
	}
	return out
}

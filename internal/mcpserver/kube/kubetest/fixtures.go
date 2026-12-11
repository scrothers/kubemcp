package kubetest

// API server response fixtures, served by FakeAPI's default routes.

// PodTable is a pod list rendered as a Table.
const PodTable = `{
  "kind": "Table", "apiVersion": "meta.k8s.io/v1",
  "columnDefinitions": [
    {"name": "Name", "type": "string", "priority": 0},
    {"name": "Ready", "type": "string", "priority": 0},
    {"name": "Node", "type": "string", "priority": 1}
  ],
  "rows": [{"cells": ["web-1", "1/1", "node-a"], "object": {"metadata": {"name": "web-1", "namespace": "default"}}}]
}`

// PodTableAllNS is PodTable across namespaces.
const PodTableAllNS = `{
  "kind": "Table", "apiVersion": "meta.k8s.io/v1",
  "metadata": {"continue": "next-page"},
  "columnDefinitions": [{"name": "Name", "type": "string"}, {"name": "Ready", "type": "string"}],
  "rows": [
    {"cells": ["web-1", "1/1"], "object": {"metadata": {"name": "web-1", "namespace": "default"}}},
    {"cells": ["api-1", "0/1"], "object": {"metadata": {"name": "api-1", "namespace": "prod"}}}
  ]
}`

// Pod is the pod default/web-1.
const Pod = `{
  "kind": "Pod", "apiVersion": "v1",
  "metadata": {
    "name": "web-1", "namespace": "default", "uid": "uid-web-1", "labels": {"app": "web"},
    "creationTimestamp": "2026-12-10T11:00:00Z",
    "annotations": {"kubectl.kubernetes.io/last-applied-configuration": "{}", "team": "a"},
    "ownerReferences": [{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "web-abc", "uid": "u", "controller": true}],
    "managedFields": [{"manager": "kubectl", "operation": "Apply"}]
  },
  "spec": {"nodeName": "node-a", "containers": [{"name": "web", "image": "nginx:1.27", "ports": [{"name": "web-port", "containerPort": 8080}]}]},
  "status": {
    "phase": "Running", "podIP": "10.0.0.5",
    "conditions": [{"type": "Ready", "status": "False", "reason": "ContainersNotReady", "lastTransitionTime": "2026-12-10T11:50:00Z", "message": "containers with unready status: [web]"}],
    "containerStatuses": [{"name": "web", "ready": false, "restartCount": 12,
      "state": {"waiting": {"reason": "CrashLoopBackOff", "message": "back-off 5m0s"}},
      "lastState": {"terminated": {"reason": "Error", "exitCode": 1, "finishedAt": "2026-12-10T11:58:00Z"}}}]
  }
}`

// MultiPod is a pod with several containers.
const MultiPod = `{
  "kind": "Pod", "apiVersion": "v1",
  "metadata": {"name": "multi", "namespace": "default", "uid": "uid-multi", "creationTimestamp": "2026-12-10T11:00:00Z"},
  "spec": {"initContainers": [{"name": "init", "image": "busybox"}], "containers": [{"name": "app", "image": "app"}, {"name": "sidecar", "image": "proxy"}]},
  "status": {"initContainerStatuses": [{"name": "init", "ready": true, "restartCount": 0, "state": {"terminated": {"reason": "Completed", "exitCode": 0, "finishedAt": "2026-12-10T11:01:00Z"}}}],
    "containerStatuses": [{"name": "app", "ready": true, "restartCount": 0, "state": {"running": {"startedAt": "2026-12-10T11:02:00Z"}}}]}
}`

// Deployment is the deployment default/web.
const Deployment = `{
  "kind": "Deployment", "apiVersion": "apps/v1",
  "metadata": {"name": "web", "namespace": "default", "uid": "uid-deploy", "creationTimestamp": "2026-12-09T12:00:00Z", "generation": 3},
  "spec": {"replicas": 2, "selector": {"matchLabels": {"app": "web"}}, "template": {"metadata": {"labels": {"app": "web"}}}},
  "status": {"replicas": 2, "readyReplicas": 1, "conditions": [{"type": "Available", "status": "False", "reason": "MinimumReplicasUnavailable"}]}
}`

// LastPageToken is the continue token of PodList; following it returns
// an empty last page.
const LastPageToken = "more"

// PodList is a pod list.
const PodList = `{
  "kind": "PodList", "apiVersion": "v1",
  "metadata": {"continue": "more"},
  "items": [` + Pod + `]
}`

// SecretTable is a secret list rendered as a Table.
//
//nolint:gosec // a fixture, not a credential
const SecretTable = `{
  "kind": "Table", "apiVersion": "meta.k8s.io/v1",
  "columnDefinitions": [{"name": "Name", "type": "string"}, {"name": "Type", "type": "string"}],
  "rows": [{"cells": ["db", "Opaque"], "object": {"metadata": {"name": "db", "namespace": "default"}}}]
}`

// Secret is the secret default/db.
//
//nolint:gosec // a fixture: a fake Secret holding a fixed test string
const Secret = `{
  "kind": "Secret", "apiVersion": "v1",
  "metadata": {"name": "db", "namespace": "default"},
  "data": {"password": "aHVudGVyMg=="}
}`

// NodeMetricsList is node metrics from an aggregated API that ignores the
// Table Accept header.
const NodeMetricsList = `{
  "kind": "NodeMetricsList", "apiVersion": "metrics.k8s.io/v1beta1",
  "metadata": {},
  "items": [{"kind": "NodeMetrics", "apiVersion": "metrics.k8s.io/v1beta1",
    "metadata": {"name": "node-a", "creationTimestamp": "2026-12-08T12:00:00Z"}}]
}`

// EventList is an event list.
const EventList = `{
  "kind": "EventList", "apiVersion": "v1",
  "items": [
    {"kind": "Event", "apiVersion": "v1",
      "metadata": {"name": "e2", "namespace": "default"},
      "involvedObject": {"kind": "Pod", "name": "web-1"},
      "type": "Warning", "reason": "BackOff", "message": "Back-off restarting\nfailed container",
      "count": 12, "firstTimestamp": "2026-12-10T11:30:00Z", "lastTimestamp": "2026-12-10T11:55:00Z"},
    {"kind": "Event", "apiVersion": "v1",
      "metadata": {"name": "e1", "namespace": "default"},
      "involvedObject": {"kind": "Pod", "name": "web-1"},
      "type": "Normal", "reason": "Scheduled", "message": "Assigned to node-a",
      "eventTime": "2026-12-10T11:00:00.000000Z", "series": {"count": 0}}
  ]
}`

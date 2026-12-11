// Package output shapes Kubernetes objects for a language model's context
// window: it strips fields that carry no meaning for a reader (managedFields,
// the last-applied annotation), redacts Secret values, renders server-side
// Tables as aligned text, and encodes objects as YAML or JSON.
package output

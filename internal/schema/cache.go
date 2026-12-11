package schema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/openapi"
)

// ErrNotPublished means the cluster publishes no OpenAPI schema for a kind.
var ErrNotPublished = errors.New("schema: not published")

// Cache fetches and caches OpenAPI v3 documents per group-version.
type Cache struct {
	client openapi.ClientWithContext

	mu       sync.Mutex
	docs     map[string]cachedDoc // keyed by discovery path, e.g. "apis/apps/v1"
	inflight map[string]*fetch    // fetches in progress, keyed by path and URL
}

type cachedDoc struct {
	url     string // server-relative URL including the content hash
	schemas map[string]any
	byGVK   map[schema.GroupVersionKind]string // kind to its schema's name
}

// fetch is one in-progress document download that concurrent lookups share.
type fetch struct {
	done chan struct{}
	doc  cachedDoc
	err  error
}

// New returns a Cache over an OpenAPI v3 client.
func New(client openapi.ClientWithContext) *Cache {
	return &Cache{client: client, docs: map[string]cachedDoc{}, inflight: map[string]*fetch{}}
}

// Lookup returns the schema for a kind.
func (c *Cache) Lookup(ctx context.Context, gvk schema.GroupVersionKind) (*Schema, error) {
	doc, err := c.document(ctx, gvk.GroupVersion())
	if err != nil {
		return nil, err
	}
	if name, ok := doc.byGVK[gvk]; ok {
		return &Schema{GVK: gvk, schemas: doc.schemas, rootName: name}, nil
	}
	return nil, fmt.Errorf("%w: %s", ErrNotPublished, gvk)
}

// indexGVKs maps each kind to the schema that declares it. When several
// declare the same kind, the first name in sort order wins, so the choice
// doesn't vary with map order.
func indexGVKs(schemas map[string]any) map[schema.GroupVersionKind]string {
	idx := map[schema.GroupVersionKind]string{}
	for _, name := range slices.Sorted(maps.Keys(schemas)) {
		node, ok := schemas[name].(map[string]any)
		if !ok {
			continue
		}
		for _, gvk := range declaredGVKs(node) {
			if _, dup := idx[gvk]; !dup {
				idx[gvk] = name
			}
		}
	}
	return idx
}

func (c *Cache) document(ctx context.Context, gv schema.GroupVersion) (cachedDoc, error) {
	paths, err := c.client.PathsWithContext(ctx)
	if err != nil {
		return cachedDoc{}, fmt.Errorf("schema: list openapi paths: %w", err)
	}
	key := "apis/" + gv.Group + "/" + gv.Version
	if gv.Group == "" {
		key = "api/" + gv.Version
	}
	entry, ok := paths[key]
	if !ok {
		return cachedDoc{}, fmt.Errorf("%w: no openapi document for %s", ErrNotPublished, gv)
	}

	url := ""
	if u, ok := entry.(interface{ ServerRelativeURL() string }); ok {
		url = u.ServerRelativeURL()
	}
	c.mu.Lock()
	cached, hit := c.docs[key]
	if hit && url != "" && cached.url == url {
		c.mu.Unlock()
		return cached, nil
	}
	// Share one download among concurrent callers of the same document. A
	// document without a URL can't be told from a newer one, so it isn't shared.
	flightKey := key + " " + url
	if f, ok := c.inflight[flightKey]; ok && url != "" {
		c.mu.Unlock()
		select {
		case <-f.done:
			return f.doc, f.err
		case <-ctx.Done():
			return cachedDoc{}, fmt.Errorf("schema: fetch %s: %w", key, ctx.Err())
		}
	}
	f := &fetch{done: make(chan struct{})}
	if url != "" {
		c.inflight[flightKey] = f
	}
	c.mu.Unlock()

	f.doc, f.err = c.download(ctx, entry, key, url)

	c.mu.Lock()
	if f.err == nil {
		c.docs[key] = f.doc
	}
	if url != "" {
		delete(c.inflight, flightKey)
	}
	c.mu.Unlock()
	close(f.done)
	return f.doc, f.err
}

func (c *Cache) download(ctx context.Context, entry openapi.GroupVersionWithContext, key, url string) (cachedDoc, error) {
	raw, err := entry.SchemaWithContext(ctx, "application/json")
	if err != nil {
		return cachedDoc{}, fmt.Errorf("schema: fetch %s: %w", key, err)
	}
	var doc struct {
		Components struct {
			Schemas map[string]any `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return cachedDoc{}, fmt.Errorf("schema: decode %s: %w", key, err)
	}
	return cachedDoc{url: url, schemas: doc.Components.Schemas, byGVK: indexGVKs(doc.Components.Schemas)}, nil
}

// declaredGVKs lists the kinds a schema node declares.
func declaredGVKs(node map[string]any) []schema.GroupVersionKind {
	list, _ := node["x-kubernetes-group-version-kind"].([]any)
	var out []schema.GroupVersionKind
	for _, raw := range list {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		g, _ := m["group"].(string)
		v, _ := m["version"].(string)
		k, _ := m["kind"].(string)
		out = append(out, schema.GroupVersionKind{Group: g, Version: v, Kind: k})
	}
	return out
}

package resolve

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/scrothers/kubemcp/internal/registry"
)

// ErrNotFound means no served kind matches the query.
var ErrNotFound = errors.New("resolve: no such kind")

// ErrAmbiguous means the query matches kinds in more than one group.
var ErrAmbiguous = errors.New("resolve: ambiguous kind")

const maxSuggestions = 5

// Kind resolves query against the snapshot.
//
// The query is name[.version][.group] or name[.group], where name is a
// plural, singular, kind or short name, compared case-insensitively. Without
// a version the group's preferred version wins. When a bare name matches
// several groups, the core group wins, then a single built-in group;
// otherwise the result is ErrAmbiguous listing the qualified candidates.
func Kind(snap *registry.Snapshot, query string) (registry.Kind, error) {
	q := strings.ToLower(strings.TrimSpace(query))
	if q == "" {
		return registry.Kind{}, fmt.Errorf("%w: empty kind", ErrNotFound)
	}
	name, qualifier, _ := strings.Cut(q, ".")
	if name == "" { // ".apps": nothing to match, and "" is a substring of everything
		return registry.Kind{}, withFailures(snap, fmt.Errorf("%w: %q has no kind name", ErrNotFound, query))
	}

	var matches []registry.Kind
	for _, k := range snap.Kinds() {
		if nameMatches(k, name) && qualifierMatches(k, qualifier) {
			matches = append(matches, k)
		}
	}
	if len(matches) == 0 {
		return registry.Kind{}, notFound(snap, query, name)
	}
	return pick(query, matches)
}

func nameMatches(k registry.Kind, name string) bool {
	return name == k.Resource ||
		name == k.Singular ||
		name == strings.ToLower(k.GVK.Kind) ||
		slices.Contains(k.ShortNames, name)
}

// qualifierMatches accepts "", "<group>", or "<version>.<group>". The core
// group is addressed as "v1" (version only) or "core".
func qualifierMatches(k registry.Kind, qualifier string) bool {
	switch qualifier {
	case "":
		return true
	case k.GVK.Group:
		return true
	case "core":
		return k.GVK.Group == ""
	}
	if k.GVK.Group == "" {
		return qualifier == k.GVK.Version
	}
	return qualifier == k.GVK.Version+"."+k.GVK.Group
}

// pick narrows matches to one kind.
func pick(query string, matches []registry.Kind) (registry.Kind, error) {
	byGroup := map[string][]registry.Kind{}
	var groups []string
	for _, k := range matches {
		g := k.GVK.Group
		if _, seen := byGroup[g]; !seen {
			groups = append(groups, g)
		}
		byGroup[g] = append(byGroup[g], k)
	}

	group, err := pickGroup(query, groups, byGroup)
	if err != nil {
		return registry.Kind{}, err
	}
	candidates := byGroup[group]
	for _, k := range candidates {
		if k.Preferred {
			return k, nil
		}
	}
	// An explicit non-preferred version narrows to a single kind already;
	// otherwise fall back to the first version listed.
	return candidates[0], nil
}

func pickGroup(query string, groups []string, byGroup map[string][]registry.Kind) (string, error) {
	if len(groups) == 1 {
		return groups[0], nil
	}
	if _, ok := byGroup[""]; ok {
		return "", nil
	}
	var builtin []string
	for _, g := range groups {
		if byGroup[g][0].Source == registry.SourceBuiltin {
			builtin = append(builtin, g)
		}
	}
	if len(builtin) == 1 {
		return builtin[0], nil
	}

	names := make([]string, 0, len(groups))
	for _, g := range groups {
		k := byGroup[g][0]
		names = append(names, k.Resource+"."+g)
	}
	slices.Sort(names)
	return "", fmt.Errorf("%w: %q matches %s; qualify it with a group", ErrAmbiguous, query, strings.Join(names, ", "))
}

// notFound builds an error suggesting kinds whose names contain the query.
func notFound(snap *registry.Snapshot, query, name string) error {
	seen := map[string]bool{}
	var suggestions []string
	for _, k := range snap.Kinds() {
		if !k.Preferred {
			continue
		}
		if !strings.Contains(k.Resource, name) && !strings.Contains(strings.ToLower(k.GVK.Kind), name) {
			continue
		}
		s := k.Resource
		if k.GVK.Group != "" {
			s += "." + k.GVK.Group
		}
		if !seen[s] {
			seen[s] = true
			suggestions = append(suggestions, s)
		}
	}
	if len(suggestions) == 0 {
		return withFailures(snap, fmt.Errorf("%w: %q (list kinds with the api_resources tool)", ErrNotFound, query))
	}
	slices.Sort(suggestions)
	if len(suggestions) > maxSuggestions {
		suggestions = suggestions[:maxSuggestions]
	}
	return withFailures(snap, fmt.Errorf("%w: %q; did you mean %s?", ErrNotFound, query, strings.Join(suggestions, ", ")))
}

// withFailures adds the snapshot's discovery failures to a not-found
// error: the kind may be served by a group that failed.
func withFailures(snap *registry.Snapshot, err error) error {
	if note := snap.FailureNote(); note != "" {
		return fmt.Errorf("%w\n  (%s)", err, note)
	}
	return err
}

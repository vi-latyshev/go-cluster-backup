package loader

import (
	"context"
	"fmt"
	"slices"
)

// Selector answers which compiled plugins the deployment turns off. It is the
// loader's one inversion: the selection plugin reads configuration this package
// never sees.
type Selector interface {
	Disabled(ctx context.Context) ([]string, error)
}

// SelectorService is the service every composition root may provide once.
var SelectorService = NewService[Selector]("loader.selection")

// Selection is the immutable result of resolving a deployment's disabled list
// against a Registry.
type Selection struct {
	active   map[string]bool
	order    []string
	problems []string
}

// IsZero reports whether s is the unresolved zero Selection.
func (s Selection) IsZero() bool { return s.active == nil }

// Active reports whether id is in the selected active set.
func (s Selection) Active(id string) bool { return s.active[id] }

// ActiveIDs returns the active plugin IDs in registration order.
func (s Selection) ActiveIDs() []string { return slices.Clone(s.order) }

// Problems returns a copy of the selection problems recorded for this selection.
func (s Selection) Problems() []string { return slices.Clone(s.problems) }

func (s Selection) withProblem(p string) Selection {
	out := s
	out.problems = append(slices.Clone(s.problems), p)
	return out
}

// AllActive returns a Selection with every compiled plugin in r active and no
// problems.
func AllActive(r *Registry) Selection {
	active := make(map[string]bool, len(r.order))
	order := slices.Clone(r.order)
	for _, id := range order {
		active[id] = true
	}
	return Selection{active: active, order: order}
}

// selectionProvider returns the one compiled binding of SelectorService and,
// when the bindings are ambiguous, the problem that prevents reading a
// selection.
func selectionProvider(r *Registry) (Selector, string) {
	box, ok := r.services[SelectorService.name].(*serviceBox[Selector])
	if !ok {
		return nil, ""
	}
	if len(box.entries) != 1 {
		return nil, fmt.Sprintf("selection: %d providers, want one", len(box.entries))
	}
	return box.entries[0].value, ""
}

// selectionOwner is the plugin that provides SelectorService, or "" when the
// binding is absent or ambiguous.
func selectionOwner(r *Registry) string {
	box, ok := r.services[SelectorService.name].(*serviceBox[Selector])
	if !ok || len(box.entries) != 1 {
		return ""
	}
	return box.entries[0].owner
}

// ResolveSelection computes the active set from the disabled list without
// mutating r and returns the immutable Selection along with the problems that
// made a disable inapplicable: an unknown id, a library, a plugin in the
// effective floor closure — declared Floor or a transitive dependency of one —
// a plugin an active plugin depends on, or the selection provider itself. A
// refused disable stays active — a selection problem never narrows the set
// below what the deployment needs, and an operational role refuses on any
// problem instead of running a partial one.
func ResolveSelection(r *Registry, disabled []string) (Selection, []string) {
	var problems []string
	provider := selectionOwner(r)
	floor := floorSet(r)
	off := make(map[string]bool, len(disabled))
	seen := make(map[string]bool, len(disabled))
	for _, id := range disabled {
		if seen[id] {
			continue
		}
		seen[id] = true
		entry, ok := r.specs[id]
		if !ok {
			problems = append(problems, fmt.Sprintf("selection: unknown plugin %q", id))
			continue
		}
		switch {
		case entry.library:
			problems = append(problems,
				fmt.Sprintf("selection: library plugin %q is always active and cannot be disabled", id))
		case entry.spec.Floor:
			problems = append(problems, fmt.Sprintf("selection: floor plugin %q cannot be disabled", id))
		case floor[id]:
			problems = append(problems,
				fmt.Sprintf("selection: plugin %q is a floor dependency and cannot be disabled", id))
		case id == provider:
			problems = append(problems, fmt.Sprintf("selection: the selection provider %q cannot be disabled", id))
		default:
			off[id] = true
		}
	}
	for changed := true; changed; {
		changed = false
		for _, id := range r.order {
			if off[id] {
				continue
			}
			deps, _ := Dependencies(r, id)
			for _, dep := range deps {
				if !off[dep] {
					continue
				}
				problems = append(problems,
					fmt.Sprintf("selection: plugin %q cannot be disabled while active plugin %q depends on it", dep, id))
				delete(off, dep)
				changed = true
			}
		}
	}
	active := make(map[string]bool, len(r.order))
	order := make([]string, 0, len(r.order))
	for _, id := range r.order {
		if !off[id] {
			active[id] = true
			order = append(order, id)
		}
	}
	return Selection{active: active, order: order, problems: slices.Clone(problems)}, problems
}

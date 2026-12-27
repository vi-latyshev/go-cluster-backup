package loader_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/vi-latyshev/go-cluster-backup/internal/loader"
)

// fixedSelector is a selection that answers a literal disabled list.
type fixedSelector []string

func (s fixedSelector) Disabled(context.Context) ([]string, error) { return s, nil }

// brokenSelector is a selection that cannot read its configuration.
type brokenSelector struct{}

func (brokenSelector) Disabled(context.Context) ([]string, error) {
	return nil, errSelectionUnreadable
}

var errSelectionUnreadable = fixedError("selection source is unreadable")

type fixedError string

func (e fixedError) Error() string { return string(e) }

// withSelection registers one plugin that provides SelectorService.
func withSelection(t *testing.T, r *loader.Registry, owner string, disabled ...string) {
	t.Helper()
	addPlugin(t, r, loader.Spec{ID: owner}, func(r *loader.Registry) error {
		return loader.Provide[loader.Selector](r, loader.SelectorService, fixedSelector(disabled))
	})
}

func TestResolveSelectionRefusesInapplicableDisables(t *testing.T) {
	r := loader.New()
	addSelectable(t, r, loader.Spec{ID: "core", Floor: true})
	addSelectable(t, r, loader.Spec{ID: "alpha", Requires: []string{"beta"}})
	addSelectable(t, r, loader.Spec{ID: "beta", Requires: []string{"gamma"}})
	addSelectable(t, r, loader.Spec{ID: "gamma"})
	addSelectable(t, r, loader.Spec{ID: "solo", Requires: []string{"dep"}})
	addSelectable(t, r, loader.Spec{ID: "dep"})
	addPlugin(t, r, loader.Spec{ID: "library"}, nil)
	withSelection(t, r, "config")

	sel, problems := loader.ResolveSelection(r, []string{
		"ghost", "core", "library", "config", "beta", "gamma", "solo", "dep", "beta",
	})
	want := []string{
		`selection: unknown plugin "ghost"`,
		`selection: floor plugin "core" cannot be disabled`,
		`selection: library plugin "library" is always active and cannot be disabled`,
		`selection: the selection provider "config" cannot be disabled`,
		`selection: plugin "beta" cannot be disabled while active plugin "alpha" depends on it`,
		`selection: plugin "gamma" cannot be disabled while active plugin "beta" depends on it`,
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("ResolveSelection = %q, want %q", problems, want)
	}
	if !slices.Equal(sel.Problems(), want) {
		t.Fatalf("Selection.Problems = %q, want %q", sel.Problems(), want)
	}
	mutated := sel.Problems()
	mutated[0] = "changed"
	if got := sel.Problems(); got[0] != want[0] {
		t.Fatalf("Selection.Problems mutated internal state: got %q, want %q", got, want)
	}
	for _, id := range []string{"core", "library", "alpha", "beta", "gamma", "config"} {
		if !sel.Active(id) {
			t.Fatalf("%s must stay active", id)
		}
	}
	for _, id := range []string{"solo", "dep"} {
		if sel.Active(id) {
			t.Fatalf("%s must stay disabled", id)
		}
	}
}

func TestResolveSelectionRefusesFloorDependencies(t *testing.T) {
	r := loader.New()
	addSelectable(t, r, loader.Spec{ID: "core", Floor: true, Requires: []string{"mid"}})
	addSelectable(t, r, loader.Spec{ID: "mid", Requires: []string{"leaf"}})
	addSelectable(t, r, loader.Spec{ID: "leaf"})
	addSelectable(t, r, loader.Spec{ID: "free"})
	sel, problems := loader.ResolveSelection(r, []string{"mid", "leaf", "free"})
	want := []string{
		`selection: plugin "mid" is a floor dependency and cannot be disabled`,
		`selection: plugin "leaf" is a floor dependency and cannot be disabled`,
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("ResolveSelection = %q, want %q", problems, want)
	}
	if sel.Active("free") {
		t.Fatal("a plugin outside the floor closure must be disableable")
	}
}

func TestResolveSelectionIgnoresDuplicateEntries(t *testing.T) {
	r := loader.New()
	addSelectable(t, r, loader.Spec{ID: "alpha"})
	addPlugin(t, r, loader.Spec{ID: "library"}, nil)
	sel, problems := loader.ResolveSelection(r, []string{"alpha", "alpha"})
	if len(problems) != 0 {
		t.Fatalf("ResolveSelection = %q, want no problem for a repeated id", problems)
	}
	if sel.Active("alpha") {
		t.Fatal("alpha must be disabled")
	}
	sel, problems = loader.ResolveSelection(r, []string{"library", "library"})
	if len(problems) != 1 {
		t.Fatalf("ResolveSelection(library twice) = %q, want one refusal for a repeated id", problems)
	}
	if !sel.Active("library") {
		t.Fatal("a library must stay active")
	}
}

func TestResolveSelectionRecordsProblemsInHealth(t *testing.T) {
	r := loader.New()
	addSelectable(t, r, loader.Spec{ID: "core", Floor: true})
	addHostRole(t, r)
	sel, _ := loader.ResolveSelection(r, []string{"core"})
	assertContains(t, loader.Health(r, sel), `selection: floor plugin "core" cannot be disabled`)
}

func TestSelectionProviderNeedsExactlyOneBinding(t *testing.T) {
	r := loader.New()
	withSelection(t, r, "config")
	addSelectable(t, r, loader.Spec{ID: "other"})
	if _, ok := loader.Use(r, loader.AllActive(r), loader.SelectorService); !ok {
		t.Fatal("the single selection provider is not usable")
	}
	sel, problems := loader.ResolveSelection(r, []string{"other"})
	if len(problems) != 0 || sel.Active("other") {
		t.Fatalf("ResolveSelection = %q, want an ordinary disable", problems)
	}
}

func TestSelectionProviderRefusesAmbiguity(t *testing.T) {
	r := loader.New()
	withSelection(t, r, "one")
	withSelection(t, r, "two")
	if _, ok := loader.Use(r, loader.AllActive(r), loader.SelectorService); ok {
		t.Fatal("an ambiguous selection is usable")
	}
	_, problems := loader.ResolveSelection(r, []string{"one"})
	if len(problems) != 0 {
		t.Fatalf("ResolveSelection = %q, want no selection-provider protection when the binding is ambiguous", problems)
	}
}

func TestZeroSelectionAndAllActive(t *testing.T) {
	r := loader.New()
	addPlugin(t, r, loader.Spec{ID: "alpha"}, func(r *loader.Registry) error {
		if err := loader.Register(r, schemaKind, "a-schema"); err != nil {
			return err
		}
		if err := loader.Register(r, behaviorKind, "a-behavior"); err != nil {
			return err
		}
		return loader.Provide(r, capability, "alpha-value")
	})
	addPlugin(t, r, loader.Spec{ID: "library"}, nil)

	var zero loader.Selection
	if !zero.IsZero() {
		t.Fatal("zero Selection.IsZero must report true")
	}
	if zero.Active("alpha") || zero.Active("library") || zero.Active("") {
		t.Fatal("zero Selection.Active must report false for every id")
	}
	if len(zero.ActiveIDs()) != 0 || len(zero.Problems()) != 0 {
		t.Fatalf("zero Selection = (%v, %v), want empty", zero.ActiveIDs(), zero.Problems())
	}
	if got := loader.All(r, zero, behaviorKind); len(got) != 0 {
		t.Fatalf("All(zero, behavior) = %v, want empty", got)
	}
	if value, ok := loader.Use(r, zero, capability); ok || value != "" {
		t.Fatalf("Use(zero, capability) = %q, %v, want false", value, ok)
	}
	if got := loader.All(r, zero, schemaKind); !slices.Equal(got, []seam{"a-schema"}) {
		t.Fatalf("All(zero, schema) = %v, want compiled schema entries", got)
	}

	all := loader.AllActive(r)
	if all.IsZero() {
		t.Fatal("AllActive.IsZero must report false")
	}
	if !all.Active("alpha") || !all.Active("library") || all.Active("missing") {
		t.Fatal("AllActive must mark every compiled plugin active and no missing id")
	}
	if got := all.ActiveIDs(); !slices.Equal(got, []string{"alpha", "library"}) {
		t.Fatalf("AllActive.ActiveIDs = %v, want [alpha library]", got)
	}
	if got := all.Problems(); len(got) != 0 {
		t.Fatalf("AllActive.Problems = %q, want none", got)
	}
}

func TestResolveSelectionConcurrent(t *testing.T) {
	r := loader.New()
	addSelectable(t, r, loader.Spec{ID: "alpha"})
	addSelectable(t, r, loader.Spec{ID: "beta"})
	addSelectable(t, r, loader.Spec{ID: "gamma"})
	addHostRole(t, r)

	cases := []struct {
		disabled []string
		wantIDs  []string
	}{
		{disabled: nil, wantIDs: []string{"alpha", "beta", "gamma", "host"}},
		{disabled: []string{"alpha"}, wantIDs: []string{"beta", "gamma", "host"}},
		{disabled: []string{"beta", "gamma"}, wantIDs: []string{"alpha", "host"}},
		{disabled: []string{"alpha", "beta", "gamma"}, wantIDs: []string{"host"}},
	}

	var wg sync.WaitGroup
	for i := range 32 {
		tc := cases[i%len(cases)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			sel, problems := loader.ResolveSelection(r, tc.disabled)
			if len(problems) != 0 {
				t.Errorf("ResolveSelection(%v) problems = %q, want none", tc.disabled, problems)
			}
			if got := sel.ActiveIDs(); !slices.Equal(got, tc.wantIDs) {
				t.Errorf("ResolveSelection(%v).ActiveIDs() = %v, want %v", tc.disabled, got, tc.wantIDs)
			}
			for _, id := range tc.disabled {
				if sel.Active(id) {
					t.Errorf("ResolveSelection(%v).Active(%q) = true, want false", tc.disabled, id)
				}
			}
			for _, id := range tc.wantIDs {
				if !sel.Active(id) {
					t.Errorf("ResolveSelection(%v).Active(%q) = false, want true", tc.disabled, id)
				}
			}
			if got := loader.Health(r, sel); len(got) != 0 {
				t.Errorf("Health(%v) = %q, want none", tc.disabled, got)
			}
		}()
	}
	wg.Wait()
}

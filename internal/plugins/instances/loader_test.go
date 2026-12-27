package instances_test

import (
	"context"
	"strings"
	"testing"

	"github.com/vi-latyshev/go-cluster-backup/internal/loader"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances"
)

// addSample registers one sample plugin in a loader registry and contributes its
// factory exactly the way a backend does: one AddFactory call inside the apply.
func addSample(t *testing.T, lr *loader.Registry, factories *instances.Registry, id string) {
	t.Helper()
	err := loader.Add(lr, loader.Spec{ID: id, Summary: "a sample"}, func(r *loader.Registry) error {
		return instances.AddFactory(r, factories, sampleKind, instances.FactorySpec[treeConfig, sample]{
			Type: "tree", Summary: "a sample", Stability: instances.Stable, Example: example(), New: newSample,
		})
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestAddFactoryContributesADescriptorThatOutlivesTheSelection: the schema kind
// is compiled, not active — disabling the backend's plugin removes its
// behaviour, never its config from merge, shape, describe or schema.
func TestAddFactoryContributesADescriptorThatOutlivesTheSelection(t *testing.T) {
	lr := loader.New()
	factories := instances.NewRegistry()
	addSample(t, lr, factories, "sample/tree")

	all := loader.AllActive(lr)
	descs := loader.All(lr, all, instances.Descriptors)
	if len(descs) != 1 {
		t.Fatalf("Descriptors = %d, want one", len(descs))
	}
	d := descs[0]
	if d.ID != "sample/tree" || d.Kind != "sample" || d.Type != "tree" ||
		d.Summary != "a sample" || d.Stability != instances.Stable {
		t.Fatalf("contributed descriptor: %+v", d)
	}
	if _, ok := factories.ConfigType("sample", "tree"); !ok {
		t.Fatal("the factory did not land in the shared registry")
	}

	sel, problems := loader.ResolveSelection(lr, []string{"sample/tree"})
	if len(problems) != 0 {
		t.Fatalf("disabling the plugin: %v", problems)
	}
	if sel.Active("sample/tree") {
		t.Fatal("the plugin is still active")
	}
	if descs := loader.All(lr, sel, instances.Descriptors); len(descs) != 1 {
		t.Fatalf("the compiled schema lost a disabled plugin's descriptor: %d", len(descs))
	}
}

// TestBuildActiveConstructsOnlyAnActiveFactory: the factory builds while its
// plugin is active and is refused by id once the deployment disables it.
func TestBuildActiveConstructsOnlyAnActiveFactory(t *testing.T) {
	lr := loader.New()
	factories := instances.NewRegistry()
	addSample(t, lr, factories, "sample/tree")
	ctx := context.Background()
	deps := instances.Deps{Instance: "one"}

	v, err := instances.BuildActive(ctx, loader.AllActive(lr), factories, sampleKind, "tree", example(), deps)
	if err != nil {
		t.Fatal(err)
	}
	if v.Sample() != "x" {
		t.Fatalf("Sample = %q", v.Sample())
	}

	sel, problems := loader.ResolveSelection(lr, []string{"sample/tree"})
	if len(problems) != 0 {
		t.Fatalf("disabling the plugin: %v", problems)
	}
	if _, err := instances.BuildActive(ctx, sel, factories, sampleKind, "tree", example(), deps); err == nil ||
		!strings.Contains(err.Error(), "sample/tree: plugin is disabled") {
		t.Fatalf("a disabled factory was built: %v", err)
	}
	if _, err := instances.BuildActive(ctx, loader.Selection{}, factories, sampleKind, "tree", example(), deps); err == nil ||
		!strings.Contains(err.Error(), "sample/tree: plugin is disabled") {
		t.Fatalf("zero Selection built a factory: %v", err)
	}
}

// TestBuildActiveReportsAnUnknownFactory: a type nobody registered is an
// unknown type, not a disabled plugin.
func TestBuildActiveReportsAnUnknownFactory(t *testing.T) {
	lr := loader.New()
	factories := instances.NewRegistry()
	addSample(t, lr, factories, "sample/tree")
	_, err := instances.BuildActive(context.Background(), loader.AllActive(lr), factories, sampleKind, "ghost", example(),
		instances.Deps{Instance: "one"})
	if err == nil || !strings.Contains(err.Error(), `unknown sample type "ghost"`) {
		t.Fatalf("an unknown factory = %v", err)
	}
}

// TestAddFactoryRejectsADuplicateFactory: the loader registry gets the error
// from the typed one and no second descriptor reaches the schema.
func TestAddFactoryRejectsADuplicateFactory(t *testing.T) {
	lr := loader.New()
	factories := instances.NewRegistry()
	addSample(t, lr, factories, "sample/tree")
	err := loader.Add(lr, loader.Spec{ID: "sample/two"}, func(r *loader.Registry) error {
		return instances.AddFactory(r, factories, sampleKind, instances.FactorySpec[treeConfig, sample]{
			Type: "tree", New: newSample,
		})
	})
	if err == nil || !strings.Contains(err.Error(), "registered twice") {
		t.Fatalf("a duplicate factory = %v", err)
	}
	if descs := loader.All(lr, loader.AllActive(lr), instances.Descriptors); len(descs) != 1 {
		t.Fatalf("Descriptors = %d, want the first one only", len(descs))
	}
}

// TestAddFactoryOutsideAddFails: a contribution needs the plugin whose apply
// made it, and the loader refuses one made from nowhere.
func TestAddFactoryOutsideAddFails(t *testing.T) {
	err := instances.AddFactory(loader.New(), instances.NewRegistry(), sampleKind,
		instances.FactorySpec[treeConfig, sample]{Type: "tree", New: newSample})
	if err == nil || !strings.Contains(err.Error(), "outside Add") {
		t.Fatalf("a factory contributed outside Add = %v", err)
	}
}

func addInputSample(t *testing.T, lr *loader.Registry, factories *instances.Registry, id string) {
	t.Helper()
	err := loader.Add(lr, loader.Spec{ID: id, Summary: "an input sample"}, func(r *loader.Registry) error {
		return instances.AddFactoryWith(r, factories, inputSampleKind, instances.InputFactorySpec[treeConfig, string, sample]{
			Type: "in_tree", Summary: "an input sample", Stability: instances.Stable, Example: example(), New: newInputSample,
		})
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestAddFactoryWithAndBuildActiveWith: typed-input factories contribute
// descriptors that outlive selection, build only while active, refuse disabled
// and zero selections, and pass unknown types through to BuildWith.
func TestAddFactoryWithAndBuildActiveWith(t *testing.T) {
	lr := loader.New()
	factories := instances.NewRegistry()
	addInputSample(t, lr, factories, "input_sample/in_tree")
	ctx := context.Background()
	deps := instances.Deps{Instance: "one"}

	all := loader.AllActive(lr)
	descs := loader.All(lr, all, instances.Descriptors)
	if len(descs) != 1 || descs[0].ID != "input_sample/in_tree" {
		t.Fatalf("Descriptors = %+v", descs)
	}

	v, err := instances.BuildActiveWith(ctx, all, factories, inputSampleKind, "in_tree", example(), "ctx", deps)
	if err != nil {
		t.Fatal(err)
	}
	if got := v.Sample(); got != "x:ctx" {
		t.Fatalf("Sample = %q, want %q", got, "x:ctx")
	}

	sel, problems := loader.ResolveSelection(lr, []string{"input_sample/in_tree"})
	if len(problems) != 0 {
		t.Fatalf("disabling the plugin: %v", problems)
	}
	if _, err := instances.BuildActiveWith(ctx, sel, factories, inputSampleKind, "in_tree", example(), "ctx", deps); err == nil ||
		!strings.Contains(err.Error(), "input_sample/in_tree: plugin is disabled") {
		t.Fatalf("a disabled input factory was built: %v", err)
	}
	if _, err := instances.BuildActiveWith(ctx, loader.Selection{}, factories, inputSampleKind, "in_tree", example(), "ctx", deps); err == nil ||
		!strings.Contains(err.Error(), "input_sample/in_tree: plugin is disabled") {
		t.Fatalf("zero Selection built an input factory: %v", err)
	}

	if _, err := instances.BuildActiveWith(ctx, all, factories, inputSampleKind, "ghost", example(), "ctx", deps); err == nil ||
		!strings.Contains(err.Error(), `unknown input_sample type "ghost"`) {
		t.Fatalf("an unknown input factory = %v", err)
	}

	err = loader.Add(lr, loader.Spec{ID: "input_sample/dup"}, func(r *loader.Registry) error {
		return instances.AddFactoryWith(r, factories, inputSampleKind, instances.InputFactorySpec[treeConfig, string, sample]{
			Type: "in_tree", New: newInputSample,
		})
	})
	if err == nil || !strings.Contains(err.Error(), "registered twice") {
		t.Fatalf("a duplicate input factory = %v", err)
	}
}

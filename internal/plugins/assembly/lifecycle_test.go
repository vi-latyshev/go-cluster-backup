package assembly

// The lifecycle budgets under plugins.config.lifecycle: decoded strictly, or
// absent, which leaves no bound configured.

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"encoding/json/jsontext"

	"github.com/vi-latyshev/go-cluster-backup/internal/loader"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/assemblytest"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/configuration"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/kubeapi/kubeapitest"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/lifecycle"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/processor"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/reporting"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/retention/gfs"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/retention/keeplast"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/source"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/storage"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/storage/storagetest"
)

func TestBuildLifecycleReadsTheBudgetBlock(t *testing.T) {
	e := &Assembly{cfg: &configuration.Config{
		Plugins: &configuration.Plugins{
			Config: map[string]jsontext.Value{
				lifecycle.Spec.ID: jsontext.Value(`{"join":"1m","abort_total":"2m","close":"30s","margin":"30s"}`),
			},
		},
	}}
	if err := e.buildLifecycle(); err != nil {
		t.Fatal(err)
	}
	if e.lifecycle.Join.Std().Minutes() != 1 || e.lifecycle.AbortTotal.Std().Minutes() != 2 {
		t.Fatalf("lifecycle = %+v", e.lifecycle)
	}
}

func TestBuildLifecycleAcceptsAnAbsentBlock(t *testing.T) {
	e := &Assembly{cfg: &configuration.Config{
		Plugins: &configuration.Plugins{
			Config: map[string]jsontext.Value{},
		},
	}}
	if err := e.buildLifecycle(); err != nil {
		t.Fatal(err)
	}
	if e.lifecycle != (lifecycle.Config{}) {
		t.Fatalf("lifecycle = %+v", e.lifecycle)
	}
}

func TestBuildLifecycleRefusesABadBudget(t *testing.T) {
	e := &Assembly{cfg: &configuration.Config{
		Plugins: &configuration.Plugins{
			Config: map[string]jsontext.Value{
				lifecycle.Spec.ID: jsontext.Value(`{"join":"soon","abort_total":"2m","close":"30s","margin":"30s"}`),
			},
		},
	}}
	err := e.buildLifecycle()
	if err == nil || !strings.Contains(err.Error(), "/plugins/config/lifecycle") {
		t.Fatalf("err = %v", err)
	}
}

func TestProviderConfigNilOrMissing(t *testing.T) {
	nilCfg := &Assembly{}
	if block, ok := nilCfg.providerConfig(reporting.Spec.ID); ok || block != nil {
		t.Fatalf("nil cfg: got (%v, %v), want (nil, false)", block, ok)
	}

	e := &Assembly{cfg: &configuration.Config{}}
	if block, ok := e.providerConfig(reporting.Spec.ID); ok || block != nil {
		t.Fatalf("nil Plugins: got (%v, %v), want (nil, false)", block, ok)
	}

	e.cfg.Plugins = &configuration.Plugins{
		Config: map[string]jsontext.Value{
			lifecycle.Spec.ID: jsontext.Value(`{}`),
		},
	}
	if block, ok := e.providerConfig(reporting.Spec.ID); ok || block != nil {
		t.Fatalf("missing ID: got (%v, %v), want (nil, false)", block, ok)
	}
	block, ok := e.providerConfig(lifecycle.Spec.ID)
	if !ok || string(block) != `{}` {
		t.Fatalf("present ID: got (%s, %v), want ({}, true)", block, ok)
	}
}

func TestCloseContextUsesConfiguredOrFallbackBudget(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	cancelParent()

	configured := &Assembly{cfg: &configuration.Config{
		Plugins: &configuration.Plugins{
			Config: map[string]jsontext.Value{
				lifecycle.Spec.ID: jsontext.Value(`{"join":"1m","abort_total":"2m","close":"2s","margin":"30s"}`),
			},
		},
	}}
	if err := configured.buildLifecycle(); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := configured.CloseContext(parent)
	defer cancel()
	if cctx.Err() != nil {
		t.Fatalf("configured CloseContext inherited cancel: %v", cctx.Err())
	}
	dl, ok := cctx.Deadline()
	if !ok {
		t.Fatal("configured CloseContext has no deadline")
	}
	rem := time.Until(dl)
	if rem <= time.Second || rem > 2*time.Second+200*time.Millisecond {
		t.Fatalf("configured CloseContext remaining = %s, want ~2s", rem)
	}

	zero := &Assembly{}
	fctx, fcancel := zero.CloseContext(parent)
	defer fcancel()
	if fctx.Err() != nil {
		t.Fatalf("fallback CloseContext inherited cancel: %v", fctx.Err())
	}
	fdl, ok := fctx.Deadline()
	if !ok {
		t.Fatal("fallback CloseContext has no deadline")
	}
	frem := time.Until(fdl)
	if frem <= fallbackCloseBudget-2*time.Second || frem > fallbackCloseBudget+200*time.Millisecond {
		t.Fatalf("fallback CloseContext remaining = %s, want ~%s", frem, fallbackCloseBudget)
	}
}

func TestNewPartialInitRollbackClosesTrackedPluginsOnCanceledContext(t *testing.T) {
	w := newWorld(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tracked := &trackedSource{}
	if err := instances.Register(w.Registry, source.Kind, instances.FactorySpec[map[string]jsontext.Value, source.Source]{
		Type:    "cancel_close",
		Example: []byte(`{}`),
		New: func(_ context.Context, _ map[string]jsontext.Value, _ instances.Deps) (source.Source, error) {
			cancel()
			return tracked, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := instances.Register(w.Registry, source.Kind, instances.FactorySpec[map[string]jsontext.Value, source.Source]{
		Type:    "fail_on_cancel",
		Example: []byte(`{}`),
		New: func(ctx context.Context, _ map[string]jsontext.Value, _ instances.Deps) (source.Source, error) {
			return nil, ctx.Err()
		},
	}); err != nil {
		t.Fatal(err)
	}
	w.syncLoader(t)

	cfg := baseConfig(t, map[string]any{"primary": storageInstance("fake", "keep_last")})
	cfg["sources"] = map[string]any{
		"a_cancel": sourceInstance("cancel_close", "g", "a", nil, "required", "plain"),
		"b_second": sourceInstance("fail_on_cancel", "g", "b", nil, "required", "plain"),
	}
	raw, err := jsonMarshal(cfg)
	if err != nil {
		t.Fatal(err)
	}

	e, err := New(ctx, raw, nil, Deps{Factories: w.Registry, Loader: w.Loader, Log: testLogger()})
	if err == nil {
		_ = e.Close(context.Background())
		t.Fatal("expected partial-init error, got nil")
	}
	if ctx.Err() != context.Canceled {
		t.Fatalf("ctx.Err() = %v, want context.Canceled (New err: %v)", ctx.Err(), err)
	}
	if !tracked.closed {
		t.Fatal("partial-init rollback did not close earlier tracked plugin after context cancel")
	}
}

func TestSelectionAndConcurrentNew(t *testing.T) {
	reg := instances.NewRegistry()
	if err := instances.Register(reg, source.Kind, instances.FactorySpec[map[string]jsontext.Value, source.Source]{
		Type:    "fake",
		Example: []byte(`{}`),
		New: func(_ context.Context, _ map[string]jsontext.Value, deps instances.Deps) (source.Source, error) {
			return &fakeSource{Data: []byte("artifact data for " + deps.Instance)}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := instances.Register(reg, processor.Kind, instances.FactorySpec[map[string]jsontext.Value, processor.Processor]{
		Type:    "fake",
		Example: []byte(`{}`),
		New: func(_ context.Context, _ map[string]jsontext.Value, _ instances.Deps) (processor.Processor, error) {
			return &fakeProcessor{}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := storagetest.RegisterFake(reg, func(string) storage.Storage {
		return storagetest.NewFake()
	}); err != nil {
		t.Fatal(err)
	}

	lr := loader.New()
	if err := loader.Add(lr, gfs.Spec, func(lr *loader.Registry) error { return gfs.Apply(lr, reg) }); err != nil {
		t.Fatal(err)
	}
	if err := loader.Add(lr, keeplast.Spec, func(lr *loader.Registry) error { return keeplast.Apply(lr, reg) }); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{source.Kind.ID("fake"), processor.Kind.ID("fake"), storage.Kind.ID("fake")} {
		if err := loader.Add(lr, loader.Spec{ID: id}, func(*loader.Registry) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if err := assemblytest.AddTestRoles(lr); err != nil {
		t.Fatal(err)
	}

	const workers = 4
	raws := make([]jsontext.Value, workers)
	disableGFS := make([]bool, workers)
	for i := range workers {
		disableGFS[i] = i%2 == 0
		disabled := []string{}
		if disableGFS[i] {
			disabled = []string{gfs.Spec.ID}
		}
		cfg := baseConfig(t, map[string]any{"primary": storageInstance("fake", "keep_last")})
		cfg["plugins"] = map[string]any{
			"bundles":  []string{},
			"disabled": disabled,
			"config":   map[string]any{},
		}
		raw, err := jsonMarshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		raws[i] = raw
	}

	assemblies := make([]*Assembly, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(i int) {
			defer wg.Done()
			assemblies[i], errs[i] = New(context.Background(), raws[i], nil, Deps{
				Factories: reg, Loader: lr, Log: testLogger(),
			})
		}(i)
	}
	wg.Wait()

	for i := range workers {
		if assemblies[i] != nil {
			defer func(a *Assembly) { _ = a.Close(context.Background()) }(assemblies[i])
		}
	}
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d New (disableGFS=%v): %v", i, disableGFS[i], errs[i])
		}
		got := assemblies[i].Selection().Active(gfs.Spec.ID)
		want := !disableGFS[i]
		if got != want {
			t.Fatalf("worker %d Active(%s) = %v, want %v", i, gfs.Spec.ID, got, want)
		}
	}
}

func TestBuildReporterTracksReporterForClose(t *testing.T) {
	e := &Assembly{
		scope: lifecycle.New(),
		cfg: &configuration.Config{
			Plugins: &configuration.Plugins{
				Config: map[string]jsontext.Value{},
			},
		},
	}
	if err := e.buildReporter(context.Background()); err != nil {
		t.Fatalf("absent block: %v", err)
	}
	if e.reporter != nil {
		t.Fatal("absent block should leave reporter nil")
	}

	const (
		hostEnv = "GCB_TEST_KUBE_HOST"
		portEnv = "GCB_TEST_KUBE_PORT"
		nsEnv   = "GCB_TEST_POD_NAMESPACE"
		podEnv  = "GCB_TEST_POD_NAME"
	)
	srv := kubeapitest.New(t)
	srv.AddPod(`{"metadata":{"name":"backup-pod","namespace":"backup-ns"}}`)
	opts := srv.Connection(t, hostEnv, portEnv)
	t.Setenv(nsEnv, "backup-ns")
	t.Setenv(podEnv, "backup-pod")

	block, err := jsonMarshal(map[string]any{
		"api_host_env":    hostEnv,
		"api_port_env":    portEnv,
		"token_file":      opts.TokenFile,
		"ca_file":         opts.CAFile,
		"request_timeout": "1s",
		"walk_timeout":    "5s",
		"namespace_env":   nsEnv,
		"pod_env":         podEnv,
	})
	if err != nil {
		t.Fatal(err)
	}
	e.cfg.Plugins.Config[reporting.Spec.ID] = block
	if err := e.buildReporter(context.Background()); err != nil {
		t.Fatalf("valid block: %v", err)
	}
	if e.reporter == nil {
		t.Fatal("valid block should assign reporter")
	}
	if e.scope.Closed() {
		t.Fatal("scope closed before Assembly.Close")
	}

	// Warm kubeapi.Lazy so it caches a live *kubeapi.Client bound to the CA file.
	if prev := e.reporter.PreviousJob(context.Background()); prev.Unavailable != "" {
		t.Fatalf("warm PreviousJob unexpected Unavailable: %q", prev.Unavailable)
	}
	if err := os.Remove(opts.CAFile); err != nil {
		t.Fatalf("remove CA file: %v", err)
	}
	if err := e.Close(context.Background()); err != nil {
		t.Fatalf("Assembly.Close: %v", err)
	}
	if !e.scope.Closed() {
		t.Fatal("Assembly.Close did not close the scope tracking the reporter")
	}
	// If e.track(reporter) were removed, the cached client would still answer.
	if prev := e.reporter.PreviousJob(context.Background()); prev.Unavailable == "" {
		t.Fatal("PreviousJob after Assembly.Close succeeded; expected Unavailable after CA removal proves reporter was closed")
	}
}

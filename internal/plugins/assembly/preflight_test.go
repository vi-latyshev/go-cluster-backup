package assembly

import (
	"context"
	"errors"
	"testing"

	"encoding/json/jsontext"

	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/discovery"
	pluginerrors "github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/model"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/planning"
)

// TestPreflightRestoreOnlyRetriesDiscoveredSourceCheck: on a restore-only
// config (run == nil), checkSource uses restore's retry policy via checkPolicy.
func TestPreflightRestoreOnlyRetriesDiscoveredSourceCheck(t *testing.T) {
	w := newWorld(t)
	flaky := &fakeSource{CheckOnce: pluginerrors.Transient(errors.New("temporary blip"))}
	cfg := map[string]any{
		"layout":      configLayout(),
		"restore":     restoreSection(t, "primary"),
		"storages":    map[string]any{"primary": storageInstance("fake", "keep_last")},
		"discoveries": map[string]any{"d": instance("fake")},
	}
	w.Discoveries["d"] = &fakeDiscovery{Found: []discovery.Found{{
		Name: "flaky", Type: "fake", Config: jsontext.Value(`{}`),
		Artifact: model.Artifact{Name: "flaky"},
	}}}
	w.ExtraSources["flaky"] = flaky
	e := w.newAssembly(t, cfg)

	byKey := map[string]planning.Result{}
	for _, r := range e.PreflightResults(context.Background(), planning.Request{}) {
		byKey[r.Kind+"/"+r.Instance] = r
	}
	if r := byKey["source/flaky"]; !r.OK || r.Error != "" {
		t.Fatalf("discovered source preflight = %+v, want OK after transient retry", r)
	}
	if flaky.Checks != 2 {
		t.Fatalf("flaky Check calls = %d, want 2", flaky.Checks)
	}
}

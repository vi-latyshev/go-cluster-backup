package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"encoding/json/jsontext"

	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/catalog"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/catalog/catalogtest"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/configuration"
	pluginerrors "github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/execution"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/human"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/inventory"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/layout"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/lifecycle"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/model"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/pipeline"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/protection"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/retention"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/source"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/storage"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/storage/guard"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/storage/storagetest"
)

type relSource struct{ data []byte }

func (s relSource) Describe(context.Context) (source.SourceTraits, error) {
	return source.SourceTraits{}, nil
}

func (s relSource) Dump(_ context.Context, dst io.Writer) error {
	_, err := dst.Write(s.data)
	return err
}

type relCatalog struct {
	*catalogtest.Leaser
	onRelease func()
}

func (c *relCatalog) Release(ctx context.Context, lease catalog.Lease) error {
	c.onRelease()
	return c.Leaser.Release(ctx, lease)
}

type relMultipartStorage struct {
	*storagetest.Fake
	mu             sync.Mutex
	events         []string
	abortDeadlines []time.Duration
	failLiveAbort  error
}

func (s *relMultipartStorage) BeginMultipart(_ context.Context, req storage.PutRequest) (storage.MultipartSession, error) {
	return storage.MultipartSession{Key: req.Key, UploadID: "u-deadline", PartSize: 4}, nil
}

func (s *relMultipartStorage) PutPart(ctx context.Context, _ storage.MultipartSession, _ storage.Part) (storage.PartResult, error) {
	<-ctx.Done()
	return storage.PartResult{}, ctx.Err()
}

func (s *relMultipartStorage) CompleteMultipart(context.Context, storage.MultipartSession, []storage.PartResult) error {
	return nil
}

func (s *relMultipartStorage) AbortMultipart(ctx context.Context, _ storage.MultipartSession) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		s.events = append(s.events, "abort-expired")
		return err
	}
	if dl, ok := ctx.Deadline(); ok {
		s.abortDeadlines = append(s.abortDeadlines, time.Until(dl))
	}
	s.events = append(s.events, "abort-live")
	return s.failLiveAbort
}

func (s *relMultipartStorage) StaleMultipart(context.Context, time.Time) ([]storage.StaleUpload, error) {
	return nil, nil
}

func relLayout() layout.Layout {
	var d struct {
		Prefix   configuration.Template `json:"prefix"`
		Artifact configuration.Template `json:"artifact"`
		Manifest configuration.Template `json:"manifest"`
	}
	if err := configuration.Decode(jsontext.Value(`{
		"prefix": "runs/{{ .Run.ID }}",
		"artifact": "runs/{{ .Run.ID }}/{{ .Artifact.Group }}/{{ .Artifact.Name }}",
		"manifest": "runs/{{ .Run.ID }}/manifest.json"
	}`), &d); err != nil {
		panic(err)
	}
	return layout.New(layout.Config{
		IDLayout:       "20060102T150405Z",
		RunPrefix:      d.Prefix,
		ArtifactKey:    d.Artifact,
		ManifestKey:    d.Manifest,
		ManualIDSuffix: "-manual",
	})
}

func mustDestination(t *testing.T, name string, st storage.Storage) guard.Destination {
	t.Helper()
	reg := instances.NewRegistry()
	if err := storage.Register(reg, storage.FactorySpec[map[string]jsontext.Value]{
		Type: "rel", Example: []byte(`{}`),
		New: func(context.Context, map[string]jsontext.Value, instances.Deps, storage.BuildInput) (storage.Storage, error) {
			return st, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	d, err := guard.Build(context.Background(), reg, "rel", jsontext.Value(`{}`), storage.BuildInput{CallParallelism: 1}, instances.Deps{
		Instance: name, Log: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// TestDeadlineExpiryAbortsOwnMultipartBeforeRelease proves that after the run
// deadline expires and the inline abort fails on the dead ctx, abortRemainingOwn
// retries AbortMultipart on a live outer-derived context bounded by abort_total
// (or FinishAllowance when zero) before lease.Release runs.
func TestDeadlineExpiryAbortsOwnMultipartBeforeRelease(t *testing.T) {
	cases := []struct {
		name            string
		abortTotal      time.Duration
		finishAllowance time.Duration
		wantBudget      time.Duration
		failLiveAbort   error
		wantWarn        bool
	}{
		{name: "abort_total budget", abortTotal: 15 * time.Second, finishAllowance: 20 * time.Second, wantBudget: 15 * time.Second},
		{name: "fallback to finish_allowance and warn", abortTotal: 0, finishAllowance: 20 * time.Second, wantBudget: 20 * time.Second, failLiveAbort: errors.New("abort boom"), wantWarn: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logBuf bytes.Buffer
				log := slog.New(human.NewHandler(&logBuf, slog.LevelInfo))
				st := &relMultipartStorage{Fake: storagetest.NewFake(), failLiveAbort: tc.failLiveAbort}
				dest := mustDestination(t, "alpha", st)
				cat := &relCatalog{Leaser: catalogtest.NewLeaser(), onRelease: func() {
					st.mu.Lock()
					st.events = append(st.events, "release")
					st.mu.Unlock()
				}}
				lay := relLayout()
				retry := execution.Options{Attempts: 1, Unclassified: pluginerrors.ClassPermanent}
				w := New(Options{
					Run: RunOptions{
						Deadline:            model.Duration(10 * time.Second),
						FinishAllowance:     model.Duration(tc.finishAllowance),
						SpoolDir:            t.TempDir(),
						MaxArtifactBytes:    1 << 20,
						StorageParallelism:  1,
						MinVerifiedStorages: 1,
					},
					RunConfigured:     true,
					CatalogConfigured: true,
					Layout:            lay,
					Policy:            retry,
					Inventory:         inventory.New(inventory.Options{Layout: lay, Policy: retry}),
					Pipeline:          pipeline.New(pipeline.Options{Policy: retry, MaxArtifactBytes: 1 << 20, Log: log}),
					Lease:             protection.NewLease(protection.LeaseOptions{Catalog: cat, FinishAllowance: tc.finishAllowance, Retry: retry, Log: log}),
					Sources: []Source{{
						Name: "vpn", Type: "fake", Instance: relSource{data: []byte("0123456789")},
						Artifact: model.Artifact{Group: "vpn", Name: "wg", Importance: model.ImportanceRequired, Sensitivity: model.SensitivityPlain},
					}},
					Storages: []Storage{{
						Name: "alpha", Type: "rel", Port: dest.Port(), TimeBudget: model.Duration(time.Minute),
						MaxTotalBytes: 1 << 20, CallParallelism: 1,
						Retention: map[model.RunKind]retention.Retention{model.RunKindScheduled: keepLast()},
					}},
					Lifecycle: lifecycle.Config{AbortTotal: model.Duration(tc.abortTotal)},
					Log:       log,
				}, protection.NewLedger(protection.LedgerOptions{
					Destinations: []guard.Destination{dest},
					Policies:     map[string]map[model.RunKind]retention.Retention{"alpha": {model.RunKindScheduled: keepLast()}},
					Caps:         map[string]int64{"alpha": 1 << 20},
					Retry:        retry,
				}))
				if _, err := w.Run(context.Background(), RunRequest{Kind: model.RunKindScheduled}); err != nil {
					t.Fatal(err)
				}
				st.mu.Lock()
				events := append([]string(nil), st.events...)
				deadlines := append([]time.Duration(nil), st.abortDeadlines...)
				st.mu.Unlock()
				if strings.Join(events, ",") != "abort-expired,abort-live,release" {
					t.Fatalf("events = %v, want [abort-expired abort-live release]\nlog:\n%s", events, logBuf.String())
				}
				if len(deadlines) != 1 || deadlines[0] != tc.wantBudget {
					t.Fatalf("abort deadlines = %v, want [%s]", deadlines, tc.wantBudget)
				}
				if gotWarn := strings.Contains(logBuf.String(), "multipart.abort.incomplete reason=abort boom"); gotWarn != tc.wantWarn {
					t.Fatalf("abortRemainingOwn warning present = %v, want %v:\n%s", gotWarn, tc.wantWarn, logBuf.String())
				}
			})
		})
	}
}

type funcNotifier struct {
	fn func(context.Context, model.Event) error
}

func (n funcNotifier) Check(context.Context) error                      { return nil }
func (n funcNotifier) Notify(ctx context.Context, ev model.Event) error { return n.fn(ctx, ev) }

// TestNotifyRunsConcurrentlyWithDeterministicOrder proves that a slow notifier
// never starves a fast one, wall time equals the max rather than the sum, and
// emitted events (including checkErr) appear strictly in config slice order.
func TestNotifyRunsConcurrentlyWithDeterministicOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logBuf bytes.Buffer
		var fastAttempts, badAttempts atomic.Int32
		w := &Workflow{
			retry: execution.Options{Attempts: 2, Initial: 100 * time.Millisecond, Max: 100 * time.Millisecond},
			notifiers: []notifierBinding{
				{name: "a_slow", inst: funcNotifier{fn: func(ctx context.Context, _ model.Event) error {
					<-ctx.Done()
					return ctx.Err()
				}}},
				{name: "b_fast", inst: funcNotifier{fn: func(context.Context, model.Event) error {
					if fastAttempts.Add(1) == 1 {
						return pluginerrors.Transient(errors.New("blip"))
					}
					return nil
				}}},
				{name: "c_badcheck", inst: funcNotifier{fn: func(context.Context, model.Event) error {
					badAttempts.Add(1)
					return nil
				}}},
			},
			notifierTypeMap: map[string]string{"a_slow": "fake", "b_fast": "fake", "c_badcheck": "fake"},
			log:             slog.New(human.NewHandler(&logBuf, slog.LevelInfo)),
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		start := time.Now()
		checks := failedChecks{instanceKey{kind: "notifier", name: "c_badcheck"}: errors.New("check boom")}
		failed, delivered := w.notify(ctx, model.Event{Name: model.EventFinished}, checks)
		elapsed := time.Since(start)
		if !failed || !delivered {
			t.Fatalf("failed=%v delivered=%v, want true/true", failed, delivered)
		}
		if elapsed != time.Minute {
			t.Fatalf("notify elapsed = %s, want %s", elapsed, time.Minute)
		}
		if fastAttempts.Load() != 2 || badAttempts.Load() != 0 {
			t.Fatalf("attempts fast=%d bad=%d, want 2/0", fastAttempts.Load(), badAttempts.Load())
		}
		log := logBuf.String()
		iSlow := strings.Index(log, "a_slow")
		iFast := strings.Index(log, "b_fast")
		iBad := strings.Index(log, "c_badcheck")
		if iSlow < 0 || iSlow >= iFast || iFast >= iBad {
			t.Fatalf("log order slow=%d fast=%d bad=%d:\n%s", iSlow, iFast, iBad, log)
		}
	})
}

type manifestStallStorage struct {
	*storagetest.Fake
	attempts     atomic.Int32
	firstElapsed time.Duration
	timeoutErr   error
}

func (s *manifestStallStorage) Put(ctx context.Context, req storage.PutRequest, body io.Reader) (model.ObjectInfo, error) {
	if s.attempts.Add(1) == 1 {
		start := time.Now()
		select {
		case <-ctx.Done():
			s.firstElapsed = time.Since(start)
			if s.timeoutErr != nil {
				return model.ObjectInfo{}, s.timeoutErr
			}
			return model.ObjectInfo{}, ctx.Err()
		case <-time.After(40 * time.Second):
			s.firstElapsed = time.Since(start)
		}
	}
	return s.Fake.Put(ctx, req, body)
}

// TestManifestStalledAttemptRetriesWithinWindow proves that a manifest write
// stalling past window/2 is cut at 30s on a 1m window when Attempts > 1,
// reclassified Transient under unclassified_error: permanent, and retried —
// while ClassPermanent or ClassNotFound at timeout is not retried, and a
// single-attempt config keeps the full window.
func TestManifestStalledAttemptRetriesWithinWindow(t *testing.T) {
	cases := []struct {
		name         string
		attempts     int
		timeoutErr   error
		wantElapsed  time.Duration
		wantSaved    bool
		wantAttempts int32
	}{
		{name: "stalled unclassified retries", attempts: 2, wantElapsed: 30 * time.Second, wantSaved: true, wantAttempts: 2},
		{name: "permanent at timeout stops", attempts: 2, timeoutErr: pluginerrors.Permanent(errors.New("forbidden")), wantElapsed: 30 * time.Second, wantSaved: false, wantAttempts: 1},
		{name: "not_found at timeout stops", attempts: 2, timeoutErr: pluginerrors.NotFound(errors.New("missing")), wantElapsed: 30 * time.Second, wantSaved: false, wantAttempts: 1},
		{name: "single attempt keeps full window", attempts: 1, wantElapsed: 40 * time.Second, wantSaved: true, wantAttempts: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ms := &manifestStallStorage{Fake: storagetest.NewFake(), timeoutErr: tc.timeoutErr}
				dest := mustDestination(t, "alpha", ms)
				retry := execution.Options{Attempts: tc.attempts, Initial: time.Second, Max: time.Second, Unclassified: pluginerrors.ClassPermanent}
				ledger := protection.NewLedger(protection.LedgerOptions{Destinations: []guard.Destination{dest}, Retry: retry})
				ledger.Start(map[string]inventory.Survey{"alpha": {Storage: "alpha", OK: true}})
				auth := ledger.Authorize(time.Now().Add(2 * time.Minute))
				defer auth.Close()
				h, err := dest.Port().Open(auth)
				if err != nil {
					t.Fatal(err)
				}
				sb := &storageBinding{name: "alpha", port: dest.Port(), cfg: Storage{Name: "alpha", Type: "rel", TimeBudget: model.Duration(time.Minute)}}
				st := newStorageRunState(sb)
				st.markObject(10)
				lay := relLayout()
				w := New(Options{
					Layout: lay, Policy: retry, Log: slog.New(slog.DiscardHandler),
				}, ledger)
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				rep := model.RunReport{RunID: lay.RunID(model.RunKindScheduled, time.Now().UTC())}
				w.writeManifests(ctx, model.RunKindScheduled, []*storageBinding{sb}, map[string]*storageRunState{"alpha": st},
					model.OutcomeDelivered, &rep, map[string]guard.Handle{"alpha": h})
				if ms.firstElapsed != tc.wantElapsed {
					t.Fatalf("first attempt elapsed = %s, want %s (attempts=%d err=%v)", ms.firstElapsed, tc.wantElapsed, ms.attempts.Load(), st.uploadErr)
				}
				if ms.attempts.Load() != tc.wantAttempts || st.manifestSaved() != tc.wantSaved {
					t.Fatalf("attempts=%d saved=%v, want %d/%v (err=%v)", ms.attempts.Load(), st.manifestSaved(), tc.wantAttempts, tc.wantSaved, st.uploadErr)
				}
			})
		})
	}
}

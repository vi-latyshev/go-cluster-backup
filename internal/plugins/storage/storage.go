// Package storage is the destination seam. Every method is ONE attempt: the
// plugin never retries on its own, execution owns retries, backoff and budgets.
// The interface obeys the seam rules documented in package instances.
//
// The package owns two shapes beyond the kind interface. Reader is the read-only
// port every restore path depends on: it has no method that could mutate a
// destination. Register, AddFactory and Build are the raw storage factory: the
// only construction path of a storage instance, carrying the storage-owned
// BuildInput, and closed by rule to this subtree (internal/plugins/storage/**).
// Every other consumer constructs through guard.Build and receives a Port or a
// guarded handle, never a mutable instance.
package storage

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"io"

	"github.com/vi-latyshev/go-cluster-backup/internal/loader"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/model"
)

// StorageTraits are facts about a destination, not behaviour: what it exposes.
// Only declarations something actually reads live here — a field nobody reads
// is a field every plugin must nevertheless think about.
type StorageTraits struct {
	// Checksums lists what Stat reports in ObjectInfo: "sha256" and/or "md5".
	// The conformance suite holds a storage to exactly what it declares here.
	Checksums []string
}

// Purpose says what one object is for: an artifact's bytes or the run's own
// metadata. The distinction is explicit because a storage's class rules are per
// purpose — a payload class a deployment chose for artifacts must never make
// the manifest cold, and a manifest is what every survey, retention pass and
// restore reads first.
type Purpose string

const (
	// PurposePayload is an artifact's bytes. The zero value is the payload
	// purpose, so an upload that does not say what it is uploads data.
	PurposePayload Purpose = ""
	// PurposeMetadata is a small object the service itself reads back — the run
	// manifest. A storage may pin its own class for it, whatever the configured
	// payload class is.
	PurposeMetadata Purpose = "metadata"
)

// PutRequest identifies one object. Size is always known: transfer uploads
// from its spool file, never from a stream of unknown length.
type PutRequest struct {
	Key    string
	Size   int64
	SHA256 string
	// Purpose is what the object is; the zero value is PurposePayload. A
	// storage that distinguishes metadata from payloads reads it to choose the
	// object's class; every other storage ignores it.
	Purpose Purpose
}

// ListRequest pages a listing; Token "" starts at the first page.
type ListRequest struct {
	Prefix string
	Token  string
}

// ListPage is one page; NextToken "" means this was the last page.
type ListPage struct {
	Objects   []model.ObjectInfo
	NextToken string
}

// Reader is the read-only port of a destination: what a restore path and a
// survey may do. It has no method that could write — a caller that only reads
// depends on this, never on Storage.
type Reader interface {
	Describe(ctx context.Context) (StorageTraits, error)
	// Stat reports one object. It returns a pluginerrors.ClassNotFound error only
	// when the object is definitely absent; any doubt is a transient error.
	Stat(ctx context.Context, key string) (model.ObjectInfo, error)
	List(ctx context.Context, req ListRequest) (ListPage, error)
	// Get reads one object into dst; a definitely absent key is ClassNotFound.
	Get(ctx context.Context, key string, dst io.Writer) error
}

// Storage is one destination. Keys are relative to the plugin's own root
// (config), so layout builds identical keys for every storage.
type Storage interface {
	Reader
	// Put stores one object; body is a fresh reader for every attempt. The
	// returned ObjectInfo is the storage's knowledge, which transfer still
	// verifies with Stat before declaring the copy good.
	Put(ctx context.Context, req PutRequest, body io.Reader) (model.ObjectInfo, error)
	// Delete is idempotent: deleting a key that is definitely absent is success.
	Delete(ctx context.Context, key string) error
}

// BuildInput is the typed construction input of one storage instance: what the
// assembly knows about the instance and the plugin's own config does not carry.
// It is a plain value owned by this package, never a shared limiter and never a
// field of instances.Deps.
type BuildInput struct {
	// CallParallelism is the most calls the storage may hold in flight, always
	// at least 1: the assembly reads it from the instance envelope, and a plugin
	// that fans one call out into several holds at most this many, with no
	// second ceiling of its own.
	CallParallelism int
}

// Factory constructs one storage from the plugin's decoded config, its Deps
// (instance name and scoped logger, exactly as every other kind receives them)
// and its construction input.
type Factory[C any] func(ctx context.Context, cfg C, d instances.Deps, in BuildInput) (Storage, error)

// Spec describes one storage type for registration. It mirrors the framework's
// own registration record; New is the storage factory — the constructor every
// assembly calls through Build.
type FactorySpec[C any] struct {
	Type      string
	Summary   string
	Stability instances.Stability
	Binaries  []string
	Example   []byte
	New       Factory[C]
}

// buildKey seals BuildInput so only this package can call buildKind factories.
type buildKey struct{ in BuildInput }

var buildKind = instances.NewInputKind[buildKey, Storage]("storage")

// Register adds one storage type to the factory registry.
func Register[C any](r *instances.Registry, s FactorySpec[C]) error {
	return instances.RegisterWith(r, buildKind, inputSpec(s))
}

// AddFactory registers one storage type in a loader registry and contributes
// its descriptor to the compiled schema — the whole body of a storage backend's
// loader.Add apply.
func AddFactory[C any](lr *loader.Registry, r *instances.Registry, s FactorySpec[C]) error {
	return instances.AddFactoryWith(lr, r, buildKind, inputSpec(s))
}

func inputSpec[C any](s FactorySpec[C]) instances.InputFactorySpec[C, buildKey, Storage] {
	spec := instances.InputFactorySpec[C, buildKey, Storage]{
		Type:      s.Type,
		Summary:   s.Summary,
		Stability: s.Stability,
		Binaries:  s.Binaries,
		Example:   s.Example,
	}
	if s.New != nil {
		spec.New = func(ctx context.Context, cfg C, d instances.Deps, key buildKey) (Storage, error) {
			return s.New(ctx, cfg, d, key.in)
		}
	}
	return spec
}

func checkBuildInput(typ string, in BuildInput, d instances.Deps) error {
	if in.CallParallelism < 1 {
		return fmt.Errorf("storage %q (%s): call_parallelism must be at least 1, got %d",
			d.Instance, Kind.ID(typ), in.CallParallelism)
	}
	return nil
}

// Build constructs one raw storage instance. It is the raw constructor, closed
// by rule to this subtree: a workflow, preflight or any other consumer
// constructs through guard.Build and receives a Port or a guarded handle, never
// a mutable instance it could Put or Delete through without the ledger.
func Build(ctx context.Context, r *instances.Registry, typ string, raw jsontext.Value, in BuildInput, d instances.Deps) (Storage, error) {
	if err := checkBuildInput(typ, in, d); err != nil {
		return nil, err
	}
	return instances.BuildWith(ctx, r, buildKind, typ, raw, buildKey{in: in}, d)
}

// BuildActive constructs one raw storage instance only when its plugin is active
// in sel.
func BuildActive(ctx context.Context, sel loader.Selection, r *instances.Registry, typ string, raw jsontext.Value, in BuildInput, d instances.Deps) (Storage, error) {
	if err := checkBuildInput(typ, in, d); err != nil {
		return nil, err
	}
	return instances.BuildActiveWith(ctx, sel, r, buildKind, typ, raw, buildKey{in: in}, d)
}

var Kind = instances.NewKind[Storage]("storage")

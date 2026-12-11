# End-to-end suite

The shipped image and the shipped Helm chart, on a real k3s cluster (k3d — the
tool's primary target). Unit tests prove the code; this proves the artifact a
deployment installs: a real install, a real manual run, a real restore into
Postgres, the previous-run report, the writer lease, a rejected upgrade, and the
k3s datastore stage.

Off unless `GCB_E2E=1`, so `go test ./...` stays fast and needs no cluster.

## Environment

| Variable | Required | Meaning |
|---|---|---|
| `GCB_E2E` | yes | `1` runs the suite; anything else skips every test |
| `GCB_E2E_IMAGE` | yes | the image under test, in the local docker daemon, e.g. `go-cluster-backup:e2e` |
| `GCB_E2E_CLUSTER` | no | k3d cluster name, default `gcb-e2e` |
| `GCB_E2E_NAMESPACE` | no | namespace prefix, default `gcb-e2e` |
| `GCB_E2E_COVERDIR` | no | **absolute** host directory for coverage data |
| `GCB_E2E_K3S_IMAGE` | no | k3s image, defaults to the tag and digest in [`defaultK3sImage`](e2e_test.go) |

The suite creates the cluster itself when it is missing, and deletes it again
when it created it — so a local run and a CI run use the same flags. It never
reads or writes the caller's kubeconfig: it asks `k3d kubeconfig get` for the
named cluster and writes a temp file, and `k3d cluster create` runs with
`--kubeconfig-update-default=false --kubeconfig-switch-context=false`. Setup
takes a checksum of `~/.kube/config` and teardown fails the run if it changed.

## Running it locally

Run from the repository root:

```console
make e2e E2E_CLUSTER=gcb-e2e-local E2E_COVERDIR=/tmp/gcb-e2e-cover
```

Use a cluster name reserved for this run: `make e2e` deletes that name first.
When creating a cluster, the suite uses the selected k3s image and `--wait`.
It mounts the coverage directory at `/var/lib/gocover` when `E2E_COVERDIR` is
set, then loads `E2E_IMAGE` (or the `go-cluster-backup:e2e` image it builds)
and the fixture images into the node's containerd (see [Images](#images)).

Point `E2E_COVERDIR` at a directory the docker daemon can share (`$TMPDIR` is
fine on Docker Desktop); the suite creates it and chmods it `0777`, because
`fsGroup` is not applied to a `hostPath`. `make e2e` passes its settings to the
suite as the `GCB_E2E_*` names in the table above; run `go test` directly only
when setting those yourself.

The directory must exist when the cluster is created and must **not** be deleted
or replaced while it lives: the node's bind mount names the inode, so a fresh
directory of the same name leaves every pod failing with `StartError: ... mount
src=/var/lib/gocover ... no such file or directory`. Delete the cluster before
clearing the directory.

## What it deploys

One k3d cluster, two Helm releases (the main lifecycle and the k3s stage), and
per namespace: Postgres 18, Redis, SeaweedFS (S3) and an HTTP echo receiver, all
pinned by multi-arch digest. MinIO is gone from the public registries (Docker
Hub removed it, quay.io requires a login), so the S3 endpoint is SeaweedFS — a
real S3 server, not a mock.

## Readiness

Nothing the suite runs until the dependencies are usable, so a broken dependency
fails here with its own message instead of a five-minute Job timeout:

- **CoreDNS** must answer a Service name from a pod. A k3s first start pulls its
  system images — measured at over four minutes on a loaded runner — so a run
  started earlier fails every lookup with "connection refused".
- **SeaweedFS** must store a real object (`PUT` of `e2e-probe/ready`) before any
  tool Job runs. A volume count is not proof: the image's entrypoint injects
  `-volume.max=0`, which lets the node derive its volume-slot count from free
  disk, and on a full disk the bucket's collection can end up with no writable
  volume ("No writable volumes and no free volumes left"). The fixture states
  `-volume.max=64` explicitly and still probes a write.

## Images

The [fixture pins](fixtures_test.go) identify each multi-arch index by digest.
The suite pulls by digest and loads each image under a local tag of the form
`<repository>:e2e-<first 12 hex digits of the digest>`. The pod specs use that
tag with `imagePullPolicy: IfNotPresent`.

The load is the suite's own `docker save` piped into the node's
`ctr images import`, not `k3d image import`. Two things go wrong in k3d's
`image import`: its image lookup cannot resolve a digest-only reference against
a clean daemon, and its tools mode imports with `--all-platforms`, which fails
on a multi-arch index whose non-host blobs `docker save` never wrote — while
k3d reports success regardless, so the failure is swallowed and surfaces
minutes later as an `ImagePullBackOff`. (A pod can be given a digest reference;
the tag is only what the load path can carry.) After the load the suite confirms
every ref is in the node's containerd, so a dropped image fails at setup with
its name.

## Scenarios

| Subtest | Proves |
|---|---|
| `install` | the chart installs; the pre-install `validate` hook ran; every object exists |
| `manual_run` | a manual Job completes; the writer lease is released; the catalog carries no run history; the receiver got `run_finished` |
| `restore` | `restore list` shows the run; `restore apply --mode side-by-side` puts the rows in a database beside the original |
| `previous_run_failure` | a Job that failed before the tool started (exit 7) is reported by the next run's `run_started` and `run_finished` notifications |
| `writer_lease` | with a claim left behind by a killed holder, a second manual run is refused, never a second writer |
| `upgrade_rejected` | an invalid config fails at the hook and the installed release is untouched |
| `TestK3sState` | the `stage` initContainer snapshots the node's k3s datastore and the run uploads it |
| `TestPostgresMajors` | one PostgreSQL 17 and one 19 server, sequentially: dump, probed verify, side-by-side restore, and the raw globals artifact fetched and applied by the operator procedure to a throwaway matching-major target (roles, membership, setting, tablespace, login) |

## Coverage

With `GCB_E2E_COVERDIR` set, the suite gives every pod `GOCOVERDIR` and a
`hostPath` volume through the chart's `extraEnv`/`extraVolumes`/
`extraVolumeMounts`, which the writer, restore, `stage` initContainer and
`validate` hook containers all honour. Every process that exits normally writes
its counters there.

Coverage data is flushed at exit: a Job killed with `SIGKILL` (eviction,
`--force` deletion, an OOM kill) loses its counters, so a Job that runs to a
`Succeeded`/`Failed` pod phase is what produces data. A container killed by
`activeDeadlineSeconds` gets `SIGTERM` first, which the tool handles gracefully,
so that path still flushes.

Convert and merge:

```console
go tool covdata textfmt -i="$GCB_E2E_COVERDIR" -o=coverage-e2e.out
```

`make test`'s coverage step already merges by block key, so appending
`coverage-e2e.out` to the merged profile needs no new logic. A green run writes
one `covcounters.*` file per tool process that exited.

## CI contract

The suite owns the cluster, so CI needs one command:

```console
GCB_E2E=1 \
GCB_E2E_IMAGE=go-cluster-backup:e2e \
GCB_E2E_CLUSTER=gcb-e2e \
GCB_E2E_COVERDIR="$PWD/coverage-e2e" \
go test -count=1 -timeout=20m ./test/e2e/...
```

- **k3d**: use the version pinned by [`K3D_VERSION`](../../.github/workflows/ci.yml).
- **kubectl** on `PATH`: use a version within one minor of the Kubernetes
  version in the selected k3s image. **Helm** is the one pinned in
  [`tools/go.mod`](../../tools/go.mod), never from `PATH`.
- **image**: `docker build -t go-cluster-backup:e2e --build-arg COVER=1 .`, where
  `COVER=1` builds with `-cover -covermode=atomic`. The suite pulls and re-tags
  the fixture images, loads them and the image under test into the node's
  containerd (see [Images](#images)), then verifies each ref is present.
- **coverage**: `GCB_E2E_COVERDIR` is a host directory bind-mounted into the
  node at `/var/lib/gocover`; the pods write there directly, so nothing is
  copied out. `make e2e` then runs
  `go tool covdata textfmt -i="$GCB_E2E_COVERDIR" -o=coverage-e2e.out` — the
  suite never writes the profile itself.
- **timeout**: 20 minutes. Measured: ~2 minutes with the cluster and images
  already present, ~8 minutes cold (cluster create, image pulls and imports, two releases, nine Jobs).

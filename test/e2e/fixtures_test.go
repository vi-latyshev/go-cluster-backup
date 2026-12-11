package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/must"
)

// Dependency images, pinned by version tag and the digest of their multi-arch
// index so the same bytes run on every CI architecture. MinIO is gone from the
// public registries (Docker Hub removed it, quay.io requires a login), so the S3
// endpoint is SeaweedFS — a real S3 server, not a mock.
//
// A pin is a version tag and a registry digest: the tag names the release for a
// reader, the digest is what the registry serves, and the two must describe the
// same index. The load path carries a tag, not a digest, so each pin is pulled
// by digest and re-tagged with pinnedTag before the cluster ever sees it.
const (
	pinPostgres   = "postgres:18.7-alpine3.25@sha256:160c9d77c84f677c94b26bd4756374f9e5a482a2d225b727776e4d8ad864bf58"
	pinRedis      = "redis:8.12.2-alpine@sha256:1393c3a0ca1888254b6129002eec13320610ba7ca96932c8681d2ecf0cfd4740"
	pinSeaweedFS  = "chrislusf/seaweedfs:4.57@sha256:ac75168c58bd25cb9a01ae7e41647373c53a20894ed5696f3aa2d17f12a29e6f"
	pinEchoServer = "mendhak/http-https-echo:43@sha256:c4a81744e620ad3cfbffa97374c9c0e545bb3d132b07ebc7745cce6ddee745a1"

	// The two PostgreSQL majors the bounded client-compatibility scenario runs:
	// the oldest and newest majors the image ships clients for. The main suite
	// runs the current major (18).
	pinPostgres17 = "postgres:17.12-alpine3.25@sha256:69bacad2d537e24ac7f3e54cf875c3f0c2e8a985a40db3f63d27ab777748cd67"
	pinPostgres19 = "postgres:19.0-alpine3.25@sha256:5ff02674c0b20dbb699e58729e56619dec69c9f3f691f303b629c0326f552c89"
)

// pinnedTag is the tag a pin is loaded under: the repository plus the first 12
// hex of its digest, e.g. postgres:18.7-alpine3.25@sha256:160c… becomes
// postgres:e2e-160c9d77c84f. The version tag anchors the pin to its release and
// never reaches the local name; the name is derived from the pin's repository
// and digest, never hand-written, so a pin and its tag cannot drift.
func pinnedTag(ref string) string {
	repo, digest := splitImage(ref)
	return repo + ":e2e-" + strings.TrimPrefix(digest, "sha256:")[:12]
}

// The tags the pods reference, one per pin.
var (
	imagePostgres   = pinnedTag(pinPostgres)
	imageRedis      = pinnedTag(pinRedis)
	imageSeaweedFS  = pinnedTag(pinSeaweedFS)
	imageEchoServer = pinnedTag(pinEchoServer)
	imagePostgres17 = pinnedTag(pinPostgres17)
	imagePostgres19 = pinnedTag(pinPostgres19)
)

// dependencyPins are the registry digests; dependencyImages are the tags the
// cluster runs them under. The two are index-aligned.
var (
	dependencyPins   = []string{pinPostgres, pinRedis, pinSeaweedFS, pinEchoServer, pinPostgres17, pinPostgres19}
	dependencyImages = []string{imagePostgres, imageRedis, imageSeaweedFS, imageEchoServer, imagePostgres17, imagePostgres19}
)

const (
	secretS3    = "gcb-s3"
	secretPG    = "gcb-postgres"
	secretRedis = "gcb-redis"
	bucket      = "cluster-backup"
	prefix      = "cluster-backup"
	// The database seeded in Postgres, and the table whose rows the restore
	// scenario looks for.
	appDatabase = "app"
	appTable    = "widgets"
)

// installNamespace creates the namespace and the Secrets the configuration's
// credential files resolve.
func (e *Env) installNamespace(t *testing.T, ns string) {
	t.Helper()
	e.apply(t, fmt.Sprintf(`
apiVersion: v1
kind: Namespace
metadata:
  name: %[1]s
---
apiVersion: v1
kind: Secret
metadata: {name: %[2]s, namespace: %[1]s}
stringData:
  access-key-id: e2e-access
  secret-access-key: e2e-secret
---
apiVersion: v1
kind: Secret
metadata: {name: %[3]s, namespace: %[1]s}
stringData:
  password: e2e-postgres-password
---
apiVersion: v1
kind: Secret
metadata: {name: %[4]s, namespace: %[1]s}
stringData:
  password: e2e-redis-password
`, ns, secretS3, secretPG, secretRedis))
}

// installWorkloads deploys Postgres, Redis and the notification receiver,
// labelled exactly as examples/config/minimal.yaml expects.
//
// The discovery selects pods cluster-wide by label, so only ONE namespace in
// the cluster may carry those labels: a second one would be discovered by a
// release whose RBAC does not reach it, and every run would fail on the
// unreadable Secret. The k3s release therefore installs the storage alone.
func (e *Env) installWorkloads(t *testing.T, ns string) {
	t.Helper()
	e.apply(t, e.workloadManifests(ns))
	for _, name := range []string{"postgres", "redis", "echo"} {
		e.waitDeployment(t, ns, name)
	}
	e.seedPostgres(t, ns)
}

// installStorage deploys the S3 endpoint and creates the bucket, then proves the
// endpoint really stores an object and that a pod resolves it by Service name.
func (e *Env) installStorage(t *testing.T, ns string) {
	t.Helper()
	e.apply(t, e.storageManifests(ns))
	e.waitDeployment(t, ns, "seaweedfs")
	e.createBucket(t, ns)
	e.waitS3Write(t, ns)
	e.waitClusterDNS(t, ns)
}

// waitS3Write proves the S3 endpoint stores an object end to end: the bucket,
// the filer and a writable volume of the bucket's collection. `volume.list` is
// not proof — the pinned image's entrypoint injects `-volume.max=0`, so the
// node advertises as many volume slots as its free disk allows, and on a full
// disk every slot can sit in the empty collection while the bucket's own
// collection has none ("No writable volumes and no free volumes left"). A real
// PUT is the check that fails on exactly that, with the server's own answer.
func (e *Env) waitS3Write(t *testing.T, ns string) {
	t.Helper()
	url := "http://localhost:8333/" + bucket + "/e2e-probe/ready"
	waitFor(t, "a real S3 write to bucket "+bucket, 2*time.Minute, func() (bool, string) {
		out, err := e.exec("", "kubectl", "exec", "-n", ns, "deploy/seaweedfs", "--",
			"curl", "-sS", "-w", "\n%{http_code}", "-X", "PUT", "--data-binary", "e2e-probe", url)
		if err != nil {
			return false, out
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		// The body is kept for the failure message: SeaweedFS answers a write
		// with no writable volume with its own XML error, and that text names
		// the collection.
		return lines[len(lines)-1] == "200", out
	})
	// The probe key is outside the tool's storage prefix, so no survey counts
	// it; removing it keeps the bucket readback clean anyway.
	if out, err := e.exec("", "kubectl", "exec", "-n", ns, "deploy/seaweedfs", "--",
		"curl", "-sS", "-o", "/dev/null", "-X", "DELETE", url); err != nil {
		t.Logf("removing the S3 probe object: %v\n%s", err, out)
	}
}

// waitClusterDNS proves CoreDNS answers a Service name from a pod. A k3s first
// start pulls its system images — measured at over four minutes on a loaded
// VM — so a run started before CoreDNS is ready fails every lookup with
// "connection refused"; this gate turns that into one clear message.
func (e *Env) waitClusterDNS(t *testing.T, ns string) {
	t.Helper()
	url := "http://seaweedfs." + ns + ".svc.cluster.local:9333/dir/status"
	waitFor(t, "CoreDNS to answer a Service name from a pod", 5*time.Minute, func() (bool, string) {
		out, err := e.exec("", "kubectl", "exec", "-n", ns, "deploy/seaweedfs", "--",
			"curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}", url)
		if err != nil {
			return false, out
		}
		return strings.TrimSpace(out) == "200", out
	})
}

// workloadManifests is Postgres, Redis and the notification receiver.
func (e *Env) workloadManifests(ns string) string {
	return fmt.Sprintf(`
apiVersion: apps/v1
kind: Deployment
metadata: {name: postgres, namespace: %[1]s}
spec:
  replicas: 1
  selector: {matchLabels: {app: postgres}}
  template:
    metadata:
      labels:
        app: postgres
        backup.example/engine: postgres
        backup.example/instance: postgres
    spec:
      containers:
        - name: postgres
          image: %[2]s
          imagePullPolicy: IfNotPresent
          ports: [{containerPort: 5432}]
          env:
            - {name: POSTGRES_DB, value: %[3]s}
            - {name: POSTGRES_USER, value: postgres}
            - name: POSTGRES_PASSWORD
              valueFrom: {secretKeyRef: {name: %[4]s, key: password}}
          readinessProbe:
            exec: {command: ["pg_isready", "-h", "127.0.0.1", "-U", "postgres", "-d", "%[3]s"]}
            initialDelaySeconds: 2
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata: {name: postgres, namespace: %[1]s}
spec:
  selector: {app: postgres}
  ports: [{port: 5432, targetPort: 5432}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: redis, namespace: %[1]s}
spec:
  replicas: 1
  selector: {matchLabels: {app: redis}}
  template:
    metadata:
      labels:
        app: redis
        backup.example/engine: redis
        backup.example/instance: redis
    spec:
      containers:
        - name: redis
          image: %[5]s
          imagePullPolicy: IfNotPresent
          command: ["redis-server", "--requirepass", "$(REDIS_PASSWORD)"]
          ports: [{containerPort: 6379}]
          env:
            - name: REDIS_PASSWORD
              valueFrom: {secretKeyRef: {name: %[6]s, key: password}}
          readinessProbe:
            exec: {command: ["redis-cli", "-a", "$(REDIS_PASSWORD)", "ping"]}
            initialDelaySeconds: 2
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata: {name: redis, namespace: %[1]s}
spec:
  selector: {app: redis}
  ports: [{port: 6379, targetPort: 6379}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: echo, namespace: %[1]s}
spec:
  replicas: 1
  selector: {matchLabels: {app: echo}}
  template:
    metadata: {labels: {app: echo}}
    spec:
      containers:
        - name: echo
          image: %[7]s
          imagePullPolicy: IfNotPresent
          ports: [{containerPort: 8080}]
          env:
            - {name: HTTP_PORT, value: "8080"}
          readinessProbe:
            tcpSocket: {port: 8080}
            initialDelaySeconds: 2
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata: {name: echo, namespace: %[1]s}
spec:
  selector: {app: echo}
  ports: [{port: 8080, targetPort: 8080}]
`, ns, imagePostgres, appDatabase, secretPG, imageRedis, secretRedis, imageEchoServer)
}

// storageManifests is the S3 endpoint: SeaweedFS, a real S3 server.
//
// `-volume.max` is stated explicitly: the pinned image's entrypoint injects
// `-volume.max=0` for `server`, which leaves the node's volume-slot count to its
// free disk. On a full disk that is as few as six slots, all taken by the empty
// collection before a bucket's own collection asks for one, and every S3 write
// then answers 500 "No writable volumes and no free volumes left". A fixed
// count keeps the fixture independent of the runner's disk.
func (e *Env) storageManifests(ns string) string {
	return fmt.Sprintf(`
apiVersion: apps/v1
kind: Deployment
metadata: {name: seaweedfs, namespace: %[1]s}
spec:
  replicas: 1
  selector: {matchLabels: {app: seaweedfs}}
  template:
    metadata: {labels: {app: seaweedfs}}
    spec:
      containers:
        - name: seaweedfs
          image: %[2]s
          imagePullPolicy: IfNotPresent
          args: ["server", "-dir=/data", "-volume.max=64", "-s3", "-s3.port=8333", "-master.port=9333", "-volume.port=8080"]
          ports:
            - {name: s3, containerPort: 8333}
            - {name: master, containerPort: 9333}
          readinessProbe:
            tcpSocket: {port: 8333}
            initialDelaySeconds: 3
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata: {name: seaweedfs, namespace: %[1]s}
spec:
  selector: {app: seaweedfs}
  ports:
    - {name: s3, port: 8333, targetPort: 8333}
    - {name: master, port: 9333, targetPort: 9333}
`, ns, imageSeaweedFS)
}

// waitDeployment blocks until a Deployment has a ready replica.
func (e *Env) waitDeployment(t *testing.T, ns, name string) {
	t.Helper()
	waitFor(t, "deployment/"+name+" ready", 3*time.Minute, func() (bool, string) {
		out, err := e.exec("", "kubectl", "get", "deployment", name, "-n", ns,
			"-o", "jsonpath={.status.readyReplicas}")
		if err != nil {
			return false, out
		}
		return strings.TrimSpace(out) == "1", "readyReplicas=" + strings.TrimSpace(out)
	})
}

// seedPostgres creates the table the restore scenario asserts on.
func (e *Env) seedPostgres(t *testing.T, ns string) {
	t.Helper()
	// Idempotent, so a second run against the same cluster seeds the same rows.
	sql := fmt.Sprintf("drop table if exists %[1]s; create table %[1]s(id int primary key, note text); insert into %[1]s select g, 'row ' || g from generate_series(1, 42) g;", appTable)
	if out, err := e.exec("", "kubectl", "exec", "-n", ns, "deploy/postgres", "--",
		"psql", "-U", "postgres", "-d", appDatabase, "-v", "ON_ERROR_STOP=1", "-c", sql); err != nil {
		t.Fatalf("seed postgres: %v\n%s", err, out)
	}
}

// createBucket creates the S3 bucket SeaweedFS does not make on its own.
func (e *Env) createBucket(t *testing.T, ns string) {
	t.Helper()
	cmd := fmt.Sprintf("printf 's3.bucket.create -name %s\\n' | weed shell -master=localhost:9333", bucket)
	waitFor(t, "s3 bucket "+bucket, time.Minute, func() (bool, string) {
		// The command exits non-zero when the bucket already exists, so the
		// output decides, not the exit code.
		out, _ := e.exec("", "kubectl", "exec", "-n", ns, "deploy/seaweedfs", "--", "sh", "-c", cmd)
		return strings.Contains(out, "created bucket") || strings.Contains(out, "already exists"), out
	})
}

// --- image references -----------------------------------------------------

// TestPinnedTagDerivation pins the derived-tag rule. The pod specs, the load and
// the containerd check agree only while a pin and its tag stay in step, and the
// pin is a tag and digest no reader can re-derive by eye. The synthetic cases
// carry the expected tag by hand; the real pins are only checked against their
// own derivation.
func TestPinnedTagDerivation(t *testing.T) {
	cases := map[string]string{
		"postgres:17.12-alpine3.25@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef":                              "postgres:e2e-0123456789ab",
		"registry.example.com:5000/ns/postgres:17.12-alpine3.25@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef": "registry.example.com:5000/ns/postgres:e2e-0123456789ab",
		"postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef":                                               "postgres:e2e-0123456789ab",
	}
	for pin, tag := range cases {
		if got := pinnedTag(pin); got != tag {
			t.Errorf("pinnedTag(%q) = %q, want %q", pin, got, tag)
		}
	}
	if len(dependencyPins) != len(dependencyImages) {
		t.Fatalf("dependencyPins and dependencyImages differ in length: %d and %d", len(dependencyPins), len(dependencyImages))
	}
	for i, pin := range dependencyPins {
		if dependencyImages[i] != pinnedTag(pin) {
			t.Errorf("dependencyImages[%d] = %q, not the tag of %q", i, dependencyImages[i], pin)
		}
	}
}

// TestContainerdRef pins the normalisation the containerd check relies on.
func TestContainerdRef(t *testing.T) {
	cases := map[string]string{
		"postgres":                             "docker.io/library/postgres:latest",
		"postgres:17":                          "docker.io/library/postgres:17",
		"postgres:e2e-0123456789ab":            "docker.io/library/postgres:e2e-0123456789ab",
		"go-cluster-backup:e2e":                "docker.io/library/go-cluster-backup:e2e",
		"chrislusf/seaweedfs:e2e-abcdef012345": "docker.io/chrislusf/seaweedfs:e2e-abcdef012345",
		"docker.io/go-cluster-backup:e2e":      "docker.io/library/go-cluster-backup:e2e",
		"docker.io/chrislusf/seaweedfs:e2e-x":  "docker.io/chrislusf/seaweedfs:e2e-x",
		"ghcr.io/x/y:1":                        "ghcr.io/x/y:1",
		"registry.example.com/ns/img:tag":      "registry.example.com/ns/img:tag",
		"localhost/gcb:e2e":                    "localhost/gcb:e2e",
		"localhost:5000/img:tag":               "localhost:5000/img:tag",
	}
	for ref, want := range cases {
		if got := containerdRef(ref); got != want {
			t.Errorf("containerdRef(%q) = %q, want %q", ref, got, want)
		}
	}
}

// --- the tool's configuration --------------------------------------------

// toolConfig is the deployment's configuration document: examples/config/minimal.yaml
// with the S3 endpoint, the notification receiver and the namespace filled in,
// plus a Redis rule so the Redis dependency is backed up too.
func (e *Env) toolConfig(ns, catalog string) string {
	return strings.NewReplacer(
		"__NS__", ns,
		"__S3__", "seaweedfs."+ns+".svc.cluster.local",
		"__ECHO__", "echo."+ns+".svc.cluster.local",
		"__CATALOG__", catalog,
	).Replace(toolConfigTemplate)
}

// previousEcho is the notification fragment both events carry: the previous
// Job's failure and the failed earlier attempts of the run's own Job. A run
// that dies before its own report still reaches the receiver through the next
// run's run_started.
const previousEcho = ` previous={{ with .Run.Previous.Failure }}failed job={{ .Job }} reason={{ .Reason }}{{ range .Containers }} container={{ .Container }}{{ with .Terminated }} exit={{ .ExitCode }} reason={{ .Reason }}{{ end }}{{ end }}{{ else }}none{{ end }} attempts={{ with .Run.Previous.Attempts }}{{ .Failed }}{{ else }}none{{ end }}`

const toolConfigTemplate = `run:
  spool_dir: /spool
  spool_reserve_bytes: 1GiB
  max_artifact_bytes: 3GiB
  deadline: 5m
  lease_hard_bound: 1800s

restore:
  spool_dir: /spool
  spool_reserve_bytes: 1GiB
  storage_order: [primary]
  apply:
    postgres: {jobs: 1, no_owner: false, no_acl: false, connect_attempts: 6, connect_interval: 2s}

discoveries:
  workloads:
    type: kubernetes_labels
    config:
      secrets_path: /run/discovered
      exclude: {label: backup.example/ignore, value: "true"}
      undeclared_volumes: {importance: best_effort}
      pods:
        - name: postgres
          selector: "backup.example/engine=postgres"
          covers_volumes: true
          min_matches: 0
          artifact:
            group: databases
            name: '{{ .Namespace }}/{{ label "backup.example/instance" }}'
            importance: required
            sensitivity: plain
          pipeline: [compress]
          source:
            type: postgres
            config:
              address: '{{ label "backup.example/instance" }}.{{ .Namespace }}.svc.cluster.local:{{ port 0 0 }}'
              database: '{{ envValue 0 "POSTGRES_DB" }}'
              username: '{{ envValue 0 "POSTGRES_USER" }}'
              password: {file: '{{ envFile 0 "POSTGRES_PASSWORD" }}'}
              format: custom
              compression: none
              connect_attempts: 6
              connect_interval: 2s
              all_databases: true
              exclude_databases: ["postgres"]
        - name: redis
          selector: "backup.example/engine=redis"
          covers_volumes: false
          min_matches: 0
          artifact:
            group: caches
            name: '{{ .Namespace }}/{{ label "backup.example/instance" }}'
            importance: best_effort
            sensitivity: plain
          pipeline: [compress]
          source:
            type: redis
            config:
              address: '{{ label "backup.example/instance" }}.{{ .Namespace }}.svc.cluster.local:{{ port 0 0 }}'
              password: {file: '{{ envFile 0 "REDIS_PASSWORD" }}'}
              scratch_dir: /scratch
              connect_attempts: 6
              connect_interval: 2s
      volumes: []

processors:
  compress:
    type: zstd
    config: {level: better, window_bytes: 8MiB, decode_window_bytes: 16MiB}

storages:
  primary:
    type: s3
    retention:
      scheduled: {type: keep_last, config: {count: 7, count_incomplete: true}}
      manual: {type: keep_last, config: {count: 3, count_incomplete: true}}
    max_total_bytes: 5GiB
    time_budget: 5m
    config:
      endpoint: http://__S3__:8333
      region: us-east-1
      bucket: ` + bucket + `
      prefix: ` + prefix + `
      access_key_id: {file: /run/secrets/s3/access-key-id}
      secret_access_key: {file: /run/secrets/s3/secret-access-key}
      addressing: path

catalog:
  type: kubernetes_configmap
  config:
    namespace: __NS__
    name: __CATALOG__

notifiers:
  ops:
    type: webhook
    config:
      url: http://__ECHO__:8080/
      method: POST
      headers: {Content-Type: text/plain}
      body_format: text
      timeout: 10s
      events:
        run_started: |
          event=run_started run={{ .Run.RunID }} kind={{ .Run.Kind }}` + previousEcho + `
        run_finished: |
          event=run_finished run={{ .Run.RunID }} kind={{ .Run.Kind }} outcome={{ .Run.Outcome }}` + previousEcho + `
      payload: |
        {{ .Text }}
`

// k3sConfig is the single-node shape: the stage initContainer snapshots the
// node's k3s datastore and the run reads it back with the staged source.
func (e *Env) k3sConfig(ns, catalog string) string {
	// The seal recipient is a throwaway post-quantum identity: the scenario
	// never restores the artifact it seals.
	recipient := must.Do(age.GenerateHybridIdentity()).Recipient().String()
	return strings.NewReplacer(
		"__NS__", ns,
		"__S3__", "seaweedfs."+ns+".svc.cluster.local",
		"__CATALOG__", catalog,
		"__RECIPIENT__", recipient,
	).Replace(k3sConfigTemplate)
}

const k3sConfigTemplate = `run:
  spool_dir: /spool
  spool_reserve_bytes: 1GiB
  max_artifact_bytes: 3GiB
  deadline: 5m
  lease_hard_bound: 1800s

restore:
  spool_dir: /spool
  spool_reserve_bytes: 1GiB
  storage_order: [primary]

stage:
  dir: /staged
  sources:
    host_state:
      type: k3s_state
      artifact: {group: control-plane, name: k3s-state, importance: required, sensitivity: secret}
      pipeline: [seal]
      config: {datastore: /k3s-db/state.db, token: {file: /k3s-token}, scratch_dir: /scratch, integrity_check: quick}

sources:
  control_plane:
    type: staged
    artifact: {group: control-plane, name: k3s-state, importance: required, sensitivity: secret}
    pipeline: []
    config: {dir: /staged, name: k3s-state}

processors:
  seal:
    type: age
    config:
      recipients: ["__RECIPIENT__"]
      identities: []

storages:
  primary:
    type: s3
    retention:
      scheduled: {type: keep_last, config: {count: 7, count_incomplete: true}}
      manual: {type: keep_last, config: {count: 3, count_incomplete: true}}
    max_total_bytes: 5GiB
    time_budget: 5m
    config:
      endpoint: http://__S3__:8333
      region: us-east-1
      bucket: ` + bucket + `
      prefix: ` + prefix + `
      access_key_id: {file: /run/secrets/s3/access-key-id}
      secret_access_key: {file: /run/secrets/s3/secret-access-key}
      addressing: path

catalog:
  type: kubernetes_configmap
  config:
    namespace: __NS__
    name: __CATALOG__
`

// --- helm values ----------------------------------------------------------

const (
	releaseName = "gcb"
	// The two releases share one cluster, so their names must differ: the
	// ClusterRoles a release renders are cluster-scoped and Helm refuses to
	// hand one to a second release.
	suiteFullname = "gcb"
	k3sFullname   = "gcb-k3s"
	coverMount    = "/gocover"
	coverEnvName  = "gcb-coverage"
)

// catalogName is the catalog ConfigMap of one release; the chart refuses to
// render when the configuration names a different one.
func catalogName(fullname string) string { return fullname + "-catalog" }

// baseValues is the chart's deployment shape for every release: the pinned
// image, the S3 secret mount, the RBAC the discovery needs, a suspended
// scheduled CronJob so no uncontrolled writer can appear mid-run, and — when a
// coverage directory is configured — the hostPath volume and GOCOVERDIR the
// instrumented image writes into.
func (e *Env) baseValues(ns, fullname string, extraVolumes, extraMounts []string) string {
	return e.baseValuesWithSecrets(ns, fullname, extraVolumes, extraMounts, nil)
}

// baseValuesWithSecrets is baseValues plus extra Secret mounts, one YAML list
// entry each: a scenario that needs a private key or a second credential adds
// it here instead of keeping a second copy of the deployment shape.
func (e *Env) baseValuesWithSecrets(ns, fullname string, extraVolumes, extraMounts, extraSecretMounts []string) string {
	secretMounts := append([]string{
		fmt.Sprintf("  - {secretName: %s, mountPath: /run/secrets/s3}", secretS3),
	}, extraSecretMounts...)
	v := fmt.Sprintf(`fullnameOverride: %[1]s
image:
  repository: %[2]q
  tag: %[3]q
  pullPolicy: IfNotPresent
activeDeadlineSeconds: 900
# The scheduled CronJob is suspended: the suite starts only the Jobs it controls.
# A live schedule could fire near 03:00 UTC and take the writer lease in the
# middle of the manual-run or lease scenario.
suspend: true
catalog:
  name: %[4]s
secretMounts:
%[5]s
rbac:
  secretNames: [%[6]s]
  workloadNamespaces: [%[7]s]
`, fullname, e.Repo, e.Tag, catalogName(fullname), strings.Join(secretMounts, "\n"), secretS3, ns)

	// The coverage volume and GOCOVERDIR go into the same lists the caller's
	// entries do: a second `extraVolumes:` key would silently replace the first.
	volumes := append([]string{}, extraVolumes...)
	mounts := append([]string{}, extraMounts...)
	env := []string{}
	if e.CoverDir != "" {
		volumes = append(volumes, fmt.Sprintf("  - name: gocov\n    hostPath: {path: %s, type: Directory}", coverNodeDir))
		mounts = append(mounts, fmt.Sprintf("  - {name: gocov, mountPath: %s}", coverMount))
		env = append(env, fmt.Sprintf("  - name: GOCOVERDIR\n    valueFrom: {configMapKeyRef: {name: %s, key: GOCOVERDIR}}", coverEnvName))
	}
	for _, block := range []struct {
		key     string
		entries []string
	}{{"extraVolumes", volumes}, {"extraVolumeMounts", mounts}, {"extraEnv", env}} {
		if len(block.entries) > 0 {
			v += block.key + ":\n" + strings.Join(block.entries, "\n") + "\n"
		}
	}
	return v
}

// coverageConfigMap is the ConfigMap the writer and restore containers read
// GOCOVERDIR from (the chart refuses an inline env value).
func (e *Env) coverageManifests(ns string) string {
	if e.CoverDir == "" {
		return ""
	}
	return fmt.Sprintf(`
apiVersion: v1
kind: ConfigMap
metadata: {name: %s, namespace: %s}
data:
  GOCOVERDIR: %s
`, coverEnvName, ns, coverMount)
}

// writeFiles writes the config, the base values and any extra values into a
// fresh directory and returns their paths.
func writeFiles(t *testing.T, files map[string]string) map[string]string {
	t.Helper()
	dir := t.TempDir()
	out := map[string]string{}
	for name, content := range files {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		out[name] = p
	}
	return out
}

// --- PostgreSQL major-compatibility scenario fixtures ---------------------

// pgMajorsConfig is the static-source configuration of the PostgreSQL major
// scenario: one database artifact and one raw globals artifact of the same
// server, both sealed or compressed exactly as a deployment would. The age
// private key is mounted where the tool's restore path expects it, so the
// globals artifact can be fetched back and applied by the operator procedure.
func (e *Env) pgMajorsConfig(ns, catalog, recipient string) string {
	return strings.NewReplacer(
		"__NS__", ns,
		"__S3__", "seaweedfs."+ns+".svc.cluster.local",
		"__CATALOG__", catalog,
		"__RECIPIENT__", recipient,
	).Replace(pgMajorsConfigTemplate)
}

const pgMajorsConfigTemplate = `run:
  spool_dir: /spool
  spool_reserve_bytes: 1GiB
  max_artifact_bytes: 1GiB
  deadline: 5m
  lease_hard_bound: 1800s

restore:
  spool_dir: /spool
  spool_reserve_bytes: 1GiB
  storage_order: [primary]
  apply:
    postgres: {jobs: 1, no_owner: false, no_acl: false, connect_attempts: 2, connect_interval: 1s}

sources:
  pg:
    type: postgres
    artifact: {group: databases, name: pg, importance: required, sensitivity: plain}
    pipeline: [compress]
    config:
      address: pg-source.__NS__.svc.cluster.local:5432
      database: app
      username: app_admin
      password: {file: /run/secrets/postgres/password}
      format: custom
      compression: none
      connect_attempts: 2
      connect_interval: 1s
      all_databases: false
      exclude_databases: []
  globals:
    type: postgres_globals
    artifact: {group: databases, name: globals, importance: required, sensitivity: secret}
    pipeline: [compress, seal]
    config:
      address: pg-source.__NS__.svc.cluster.local:5432
      username: app_admin
      password: {file: /run/secrets/postgres/password}
      role_hashes: true
      connect_attempts: 2
      connect_interval: 1s

processors:
  compress:
    type: zstd
    config: {level: fastest, window_bytes: 1MiB, decode_window_bytes: 2MiB}
  seal:
    type: age
    config:
      recipients: ["__RECIPIENT__"]
      identities: [{file: /run/secrets/age/identity}]

storages:
  primary:
    type: s3
    retention:
      scheduled: {type: keep_last, config: {count: 3, count_incomplete: true}}
      manual: {type: keep_last, config: {count: 3, count_incomplete: true}}
    max_total_bytes: 5GiB
    time_budget: 5m
    config:
      endpoint: http://__S3__:8333
      region: us-east-1
      bucket: ` + bucket + `
      prefix: ` + prefix + `
      access_key_id: {file: /run/secrets/s3/access-key-id}
      secret_access_key: {file: /run/secrets/s3/secret-access-key}
      addressing: path

catalog:
  type: kubernetes_configmap
  config:
    namespace: __NS__
    name: __CATALOG__
`

// pgMajorValues is the release shape of the major scenario: the two extra
// Secrets its sources and its sealed artifact need, mounted beside the S3 one.
func (e *Env) pgMajorValues(ns, fullname string) string {
	return e.baseValuesWithSecrets(ns, fullname, nil, nil, []string{
		fmt.Sprintf("  - {secretName: %s, mountPath: /run/secrets/postgres}", secretPG),
		fmt.Sprintf("  - {secretName: %s, mountPath: /run/secrets/age}", secretAge),
	})
}

// secretAge holds the generated age identity the globals artifact is fetched
// with.
const secretAge = "gcb-age"

// ageSecretManifest is the one private-key file the fetch path reads.
func ageSecretManifest(ns, identity string) string {
	return fmt.Sprintf(`
apiVersion: v1
kind: Secret
metadata: {name: %s, namespace: %s}
stringData:
  identity: %q
`, secretAge, ns, identity)
}

// pgServerManifests is one PostgreSQL server Deployment and its Service: the
// source and the throwaway restore target of the major scenario, named apart so
// only one of them exists at a time.
func pgServerManifests(ns, name, image, user string) string {
	return fmt.Sprintf(`
apiVersion: apps/v1
kind: Deployment
metadata: {name: %[2]s, namespace: %[1]s}
spec:
  replicas: 1
  selector: {matchLabels: {app: %[2]s}}
  template:
    metadata: {labels: {app: %[2]s}}
    spec:
      containers:
        - name: postgres
          image: %[3]s
          imagePullPolicy: IfNotPresent
          ports: [{containerPort: 5432}]
          env:
            - {name: POSTGRES_DB, value: app}
            - {name: POSTGRES_USER, value: %[4]s}
            - name: POSTGRES_PASSWORD
              valueFrom: {secretKeyRef: {name: %[5]s, key: password}}
          readinessProbe:
            exec: {command: ["pg_isready", "-h", "127.0.0.1", "-U", "%[4]s", "-d", "app"]}
            initialDelaySeconds: 2
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata: {name: %[2]s, namespace: %[1]s}
spec:
  selector: {app: %[2]s}
  ports: [{port: 5432, targetPort: 5432}]
`, ns, name, image, user, secretPG)
}

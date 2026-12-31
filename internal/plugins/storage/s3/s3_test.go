package s3_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"encoding/json/jsontext"
	json "encoding/json/v2"

	"github.com/vi-latyshev/go-cluster-backup/internal/loader"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/storage"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/storage/s3"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/storage/storagetest"
)

const testBucket = "test-bucket"

func testRegistry(t *testing.T) *instances.Registry {
	t.Helper()
	lr := loader.New()
	r := instances.NewRegistry()
	if err := loader.Add(lr, s3.Spec, func(lr *loader.Registry) error {
		return s3.Apply(lr, r)
	}); err != nil {
		t.Fatal(err)
	}
	return r
}

// writeSecret writes a secret file of mode 600 for a configuration.Secret{file} field.
func writeSecret(t *testing.T, value string) string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "secret-*")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Chmod(0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(value); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return f.Name()
}

func baseConfig(t *testing.T, f *fakeS3Server, mutate func(raw map[string]any)) map[string]any {
	t.Helper()
	raw := map[string]any{
		"endpoint":          f.srv.URL,
		"region":            "ru-central-1",
		"bucket":            testBucket,
		"prefix":            "root",
		"access_key_id":     map[string]any{"file": writeSecret(t, "tenant:key-id")},
		"secret_access_key": map[string]any{"file": writeSecret(t, "secret-key")},
		"addressing":        "path",
		"storage_class":     "STANDARD",
		"request_checksum":  "when_required",
		"part_bytes":        16 << 20,
		"max_request_bytes": 5 << 30,
		"max_object_bytes":  5 << 40,
		"request_timeout":   "30s",
	}
	if mutate != nil {
		mutate(raw)
	}
	return raw
}

func newStorageFrom(t *testing.T, raw map[string]any) storage.Storage {
	t.Helper()
	body, err := json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	s, err := storage.Build(context.Background(), testRegistry(t), "s3", body,
		storage.BuildInput{CallParallelism: 1}, instances.Deps{Instance: "offsite", Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func newStorage(t *testing.T, mutate func(raw map[string]any)) (storage.Storage, *fakeS3Server) {
	t.Helper()
	f := newFakeS3(t, testBucket)
	return newStorageFrom(t, baseConfig(t, f, mutate)), f
}

func classOf(err error) pluginerrors.Class {
	class, _ := pluginerrors.ClassOf(err)
	return class
}

func TestGeneralConformance(t *testing.T) {
	storagetest.CheckSpec(t, testRegistry(t))
}

func TestStorageConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Storage {
		s, _ := newStorage(t, func(raw map[string]any) { raw["request_timeout"] = "1s" })
		return s
	}, storagetest.Options{SlowWrite: 3 * time.Second})
}

func TestDescribeTraits(t *testing.T) {
	s, _ := newStorage(t, nil)
	tr, err := s.Describe(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(tr.Checksums) != 1 || tr.Checksums[0] != "md5" {
		t.Errorf("checksums %v", tr.Checksums)
	}
}

// TestSinglePutSequence pins one Put attempt's requests: one signed PutObject
// with the configured storage class and no aws-chunked framing — and nothing
// else. The plugin does not verify its own write; transfer's Stat is the one
// proof, so the whole upload costs 1 PUT + 1 HEAD. A hidden SDK retry would
// break the counts.
func TestSinglePutSequence(t *testing.T) {
	ctx := context.Background()
	s, f := newStorage(t, nil)
	body := []byte("one attempt")
	info, err := s.Put(ctx, storage.PutRequest{Key: "a/b.bin", Size: int64(len(body))}, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if info.Key != "a/b.bin" || info.Size != int64(len(body)) {
		t.Errorf("info %+v, want the key and the sent size", info)
	}
	for op, want := range map[string]int{"put": 1, "head": 0, "get": 0, "create": 0, "part": 0, "complete": 0, "abort": 0} {
		if got := f.Count(op); got != want {
			t.Errorf("%s requests: got %d, want %d", op, got, want)
		}
	}
	if f.sawStorage != "STANDARD" {
		t.Errorf("storage class sent: %q", f.sawStorage)
	}
	if f.sawChunked {
		t.Error("a request body arrived chunked; request_checksum when_required must keep the SDK from aws-chunked framing")
	}
	if f.sawUnsigned != 0 {
		t.Errorf("%d requests arrived without an Authorization header", f.sawUnsigned)
	}
	if _, ok := f.objectBody("root/a/b.bin"); !ok {
		t.Error("the object was not stored under the storage prefix")
	}
	// Transfer's verification of the copy: one Stat (one HEAD), no download.
	if _, err := s.Stat(ctx, "a/b.bin"); err != nil {
		t.Fatal(err)
	}
	if got := f.Count("head"); got != 1 {
		t.Errorf("head requests after Put and transfer's Stat: got %d, want 1", got)
	}
	if got := f.Count("get"); got != 0 {
		t.Errorf("get requests: got %d, want none", got)
	}
}

// TestPayloadStorageClassIsExactAndMayBeOmitted: a payload gets the configured
// token exactly as the deployment wrote it — the endpoint's own class names
// (ICE, COLD, SINGLE) are not the AWS enum — and an empty token sends no class
// header at all, which leaves the bucket's default in force.
func TestPayloadStorageClassIsExactAndMayBeOmitted(t *testing.T) {
	for _, tc := range []struct {
		name  string
		class string
		want  string
	}{
		{"a provider class keeps its exact case", "ice", "ice"},
		{"a known class passes through", "STANDARD", "STANDARD"},
		{"empty sends no header", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, f := newStorage(t, func(raw map[string]any) { raw["storage_class"] = tc.class })
			body := []byte("payload")
			if _, err := s.Put(context.Background(),
				storage.PutRequest{Key: "a.bin", Size: int64(len(body))}, bytes.NewReader(body)); err != nil {
				t.Fatal(err)
			}
			if f.sawStorage != tc.want {
				t.Errorf("payload Put declared class %q, want %q", f.sawStorage, tc.want)
			}
		})
	}
}

// TestMetadataPutIsAlwaysStandard: the run manifest is metadata. Whatever class
// the artifacts use, the manifest goes STANDARD, so a cold payload class never
// turns the survey's first read of every run into a retrieval or an
// InvalidObjectState. Empty payload class means metadata is STANDARD anyway.
func TestMetadataPutIsAlwaysStandard(t *testing.T) {
	for _, class := range []string{"ICE", ""} {
		t.Run("payload class "+class, func(t *testing.T) {
			s, f := newStorage(t, func(raw map[string]any) { raw["storage_class"] = class })
			body := []byte("manifest")
			if _, err := s.Put(context.Background(), storage.PutRequest{
				Key: "runs/20261012T042000Z/manifest.json", Size: int64(len(body)), Purpose: storage.PurposeMetadata,
			}, bytes.NewReader(body)); err != nil {
				t.Fatal(err)
			}
			if f.sawStorage != "STANDARD" {
				t.Errorf("metadata Put declared class %q, want STANDARD", f.sawStorage)
			}
		})
	}
}

// TestMultipartClassFollowsPurpose: the class is decided on the request that
// creates the upload, per purpose, exactly as on the single-request path.
func TestMultipartClassFollowsPurpose(t *testing.T) {
	cases := []struct {
		name    string
		class   string
		purpose storage.Purpose
		want    string
	}{
		{"a payload takes the configured class", "ICE", storage.PurposePayload, "ICE"},
		{"a metadata object is STANDARD", "ICE", storage.PurposeMetadata, "STANDARD"},
		{"an empty payload class sends no header", "", storage.PurposePayload, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeS3(t, testBucket)
			s := newStorageFrom(t, baseConfig(t, f, func(raw map[string]any) {
				raw["part_bytes"] = testPartBytes
				raw["storage_class"] = tc.class
			}))
			mu := capabilityOf(t, s)
			if _, err := mu.BeginMultipart(context.Background(), storage.PutRequest{
				Key: "big.bin", Size: 2 * testPartBytes, Purpose: tc.purpose,
			}); err != nil {
				t.Fatal(err)
			}
			if f.createStorage != tc.want {
				t.Errorf("CreateMultipartUpload declared class %q, want %q", f.createStorage, tc.want)
			}
		})
	}
}

// TestStorageClassTokenIsRefusedBeforeTheSDK: the class is the endpoint's own
// token, so it is checked for shape and nothing else — a class the AWS enum
// never knew is accepted, while a token carrying a space, a CR/LF or more than
// 64 bytes is a config error, refused before any request.
func TestStorageClassTokenIsRefusedBeforeTheSDK(t *testing.T) {
	f := newFakeS3(t, testBucket)
	build := func(class string) error {
		body, err := json.Marshal(baseConfig(t, f, func(raw map[string]any) { raw["storage_class"] = class }))
		if err != nil {
			t.Fatal(err)
		}
		_, err = storage.Build(context.Background(), testRegistry(t), "s3", body,
			storage.BuildInput{CallParallelism: 1}, instances.Deps{Instance: "offsite", Log: slog.New(slog.DiscardHandler)})
		return err
	}
	for _, class := range []string{"ICE", "COLD", "ice-cold_1", ""} {
		if err := build(class); err != nil {
			t.Errorf("storage_class %q was refused: %v", class, err)
		}
	}
	for _, class := range []string{"ice cold", "STANDARD\r\n", strings.Repeat("A", 65)} {
		err := build(class)
		if err == nil {
			t.Errorf("storage_class %q was accepted", class)
			continue
		}
		if !strings.Contains(err.Error(), "storage_class") {
			t.Errorf("the refusal of %q does not name the field: %v", class, err)
		}
	}
	if f.Count("put")+f.Count("create") != 0 {
		t.Error("a construction attempt reached the endpoint")
	}
}

func TestNoSdkRetryOnPut(t *testing.T) {
	ctx := context.Background()
	s, f := newStorage(t, nil)
	f.failAlways["put"] = 503
	f.retryAfter["put"] = 3
	_, err := s.Put(ctx, storage.PutRequest{Key: "x.bin", Size: 1}, strings.NewReader("x"))
	if err == nil {
		t.Fatal("a 503 was accepted")
	}
	class, after := pluginerrors.ClassOf(err)
	if class != pluginerrors.ClassTransient || after != 3*time.Second {
		t.Errorf("class %q after %s, want transient after 3s: %v", class, after, err)
	}
	if got := f.Count("put"); got != 1 {
		t.Errorf("put requests: got %d, want exactly 1 (the SDK retryer must stay off)", got)
	}
}

// TestForbiddenHeadIsNotNotFound: an existence probe answered 403 must never be
// read as absence — the object may be there and simply unreadable.
func TestForbiddenHeadIsNotNotFound(t *testing.T) {
	ctx := context.Background()
	s, f := newStorage(t, nil)
	f.putObject("root/exists.bin", []byte("there"))
	f.head403 = true
	_, err := s.Stat(ctx, "exists.bin")
	if err == nil {
		t.Fatal("a 403 on HEAD was read as success")
	}
	if class := classOf(err); class != pluginerrors.ClassPermanent {
		t.Errorf("class %q, want permanent (never not_found): %v", class, err)
	}
}

func TestOversizeObjectRejectedWithoutRequests(t *testing.T) {
	ctx := context.Background()
	s, f := newStorage(t, func(raw map[string]any) {
		raw["part_bytes"] = 5 << 20
		raw["max_request_bytes"] = 5 << 20
		raw["max_object_bytes"] = 10 << 20
	})
	_, err := s.Put(ctx, storage.PutRequest{Key: "huge.bin", Size: 20 << 20}, bytes.NewReader(make([]byte, 1)))
	if err == nil || classOf(err) != pluginerrors.ClassPermanent {
		t.Fatalf("oversize object: got %v", err)
	}
	if f.Count("put") != 0 || f.Count("create") != 0 || f.Count("part") != 0 {
		t.Errorf("an oversized object reached the service: %+v", f.counts)
	}
}

func TestTruncatedBodyIsRejected(t *testing.T) {
	s, _ := newStorage(t, nil)
	_, err := s.Put(context.Background(), storage.PutRequest{Key: "short.bin", Size: 100}, strings.NewReader("too short"))
	if err == nil {
		t.Fatal("a body shorter than the declared size was accepted")
	}
}

func TestListPagingAndPrefix(t *testing.T) {
	ctx := context.Background()
	s, f := newStorage(t, nil)
	for i := range 5 {
		f.putObject("root/a/"+string(rune('0'+i)), []byte("x"))
	}
	f.putObject("root/other/x", []byte("x"))
	f.putObject("outside/foreign", []byte("x"))
	f.pageSize = 2
	seen := map[string]int{}
	token := ""
	pages := 0
	for {
		page, err := s.List(ctx, storage.ListRequest{Prefix: "a/", Token: token})
		if err != nil {
			t.Fatal(err)
		}
		pages++
		for _, o := range page.Objects {
			seen[o.Key]++
		}
		if page.NextToken == "" {
			break
		}
		if pages > 10 {
			t.Fatal("listing did not terminate")
		}
		token = page.NextToken
	}
	if pages != 3 {
		t.Errorf("pages: got %d, want 3", pages)
	}
	if len(seen) != 5 {
		t.Errorf("listing returned %v", seen)
	}
	for key, n := range seen {
		if n != 1 {
			t.Errorf("key %s returned %d times", key, n)
		}
		if !strings.HasPrefix(key, "a/") {
			t.Errorf("key %s is outside the prefix", key)
		}
	}
	if f.Count("list") != 3 {
		t.Errorf("list requests: got %d, want 3", f.Count("list"))
	}
}

func TestListRejectsEscapingPrefix(t *testing.T) {
	s, _ := newStorage(t, nil)
	if _, err := s.List(context.Background(), storage.ListRequest{Prefix: "../x"}); classOf(err) != pluginerrors.ClassPermanent {
		t.Fatalf("a prefix with .. was accepted: %v", err)
	}
}

func TestListOfEmptyStorage(t *testing.T) {
	s, _ := newStorage(t, nil)
	page, err := s.List(context.Background(), storage.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Objects) != 0 || page.NextToken != "" {
		t.Errorf("page %+v", page)
	}
}

func TestGetPropagatesWriterErrors(t *testing.T) {
	ctx := context.Background()
	s, _ := newStorage(t, nil)
	body := []byte("x")
	if _, err := s.Put(ctx, storage.PutRequest{Key: "w.bin", Size: int64(len(body))}, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	if err := s.Get(ctx, "w.bin", failWriter{}); err == nil {
		t.Fatal("a failing destination was ignored")
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("no space left") }

// TestGetWithoutHeadersIsTransientTimeout: request_timeout covers the wait for
// the response headers, and an endpoint that never starts answering is a
// transient failure naming the timeout.
func TestGetWithoutHeadersIsTransientTimeout(t *testing.T) {
	s, f := newStorage(t, func(raw map[string]any) { raw["request_timeout"] = "100ms" })
	f.putObject("root/hang.bin", []byte("x"))
	f.hang["get"] = true
	err := s.Get(context.Background(), "hang.bin", io.Discard)
	if err == nil || classOf(err) != pluginerrors.ClassTransient {
		t.Fatalf("a download that never got headers: %v", err)
	}
	if !strings.Contains(err.Error(), "no response within request_timeout") {
		t.Errorf("error %q does not name the request timeout", err)
	}
}

// TestOneConnectionPerStorage: one Storage owns one transport, so sequential
// calls reuse one TCP connection. A client built per call would open one
// connection each.
func TestOneConnectionPerStorage(t *testing.T) {
	ctx := context.Background()
	s, f := multipartStorage(t)
	mu := capabilityOf(t, s)
	session := beginUpload(t, mu, "pool/object.bin", 2*testPartBytes+1)
	for i := range 3 {
		body := bytes.Repeat([]byte{byte('0' + i)}, 1024)
		if _, err := mu.PutPart(ctx, session, partBytes(int32(i+1), body)); err != nil {
			t.Fatalf("PutPart %d: %v", i+1, err)
		}
	}
	if _, err := s.Stat(ctx, "pool/absent.bin"); classOf(err) != pluginerrors.ClassNotFound {
		t.Fatalf("Stat of an absent key: %v", err)
	}
	if got := f.Connections(); got != 1 {
		t.Errorf("connections used by sequential calls: got %d, want 1", got)
	}
}

// TestCredentialsAreReadPerCall: the credential files are read on every call, so
// a rotated key is picked up without rebuilding the Storage.
func TestCredentialsAreReadPerCall(t *testing.T) {
	ctx := context.Background()
	keyFile := writeSecret(t, "first-key-id")
	s, f := newStorage(t, func(raw map[string]any) {
		raw["access_key_id"] = map[string]any{"file": keyFile}
	})
	if _, err := s.Stat(ctx, "x.bin"); classOf(err) != pluginerrors.ClassNotFound {
		t.Fatalf("Stat: %v", err)
	}
	if err := os.WriteFile(keyFile, []byte("rotated-key-id"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Stat(ctx, "x.bin"); classOf(err) != pluginerrors.ClassNotFound {
		t.Fatalf("Stat after the key was rotated: %v", err)
	}
	auths := f.Authorizations()
	if len(auths) != 2 {
		t.Fatalf("signed requests: got %d, want 2", len(auths))
	}
	if !strings.Contains(auths[0], "first-key-id") {
		t.Errorf("first request signed with %q, want the first key", auths[0])
	}
	if !strings.Contains(auths[1], "rotated-key-id") {
		t.Errorf("second request signed with %q, want the rotated key", auths[1])
	}
}

func TestGetDeleteRoundTrip(t *testing.T) {
	ctx := context.Background()
	s, _ := newStorage(t, nil)
	body := []byte("read me")
	if _, err := s.Put(ctx, storage.PutRequest{Key: "get/x.bin", Size: int64(len(body))}, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	if err := s.Get(ctx, "get/x.bin", &got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), body) {
		t.Errorf("got %q", got.String())
	}
	if err := s.Delete(ctx, "get/x.bin"); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(ctx, "get/x.bin"); err != nil {
		t.Errorf("second Delete must be idempotent: %v", err)
	}
	if _, err := s.Stat(ctx, "get/x.bin"); classOf(err) != pluginerrors.ClassNotFound {
		t.Errorf("Stat after Delete: %v", err)
	}
	if err := s.Get(ctx, "get/x.bin", io.Discard); classOf(err) != pluginerrors.ClassNotFound {
		t.Errorf("Get of an absent key: %v", err)
	}
}

func TestMissingCredentialFileIsPermanent(t *testing.T) {
	s, _ := newStorage(t, func(raw map[string]any) {
		raw["access_key_id"] = map[string]any{"file": filepath.Join(t.TempDir(), "absent")}
	})
	_, err := s.Stat(context.Background(), "x.bin")
	if err == nil || classOf(err) != pluginerrors.ClassPermanent {
		t.Fatalf("a missing credential file: got %v", err)
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	r := testRegistry(t)
	good := `{"endpoint": "https://s3.example.com", "region": "ru-central-1", "bucket": "b", "prefix": "root",` +
		` "access_key_id": {"file": "/k"}, "secret_access_key": {"file": "/s"}, "addressing": "path",` +
		` "storage_class": "STANDARD", "request_checksum": "when_required", "part_bytes": 16777216,` +
		` "max_request_bytes": 5368709120, "max_object_bytes": 5497558138880, "request_timeout": "5m"}`
	bad := map[string]string{
		"bad addressing":             strings.Replace(good, `"path"`, `"banana"`, 1),
		"bad checksum mode":          strings.Replace(good, `"when_required"`, `"always"`, 1),
		"storage class with a space": strings.Replace(good, `"STANDARD"`, `"STANDARD CLASS"`, 1),
		"storage class with CRLF":    strings.Replace(good, `"STANDARD"`, `"STANDARD\r\n"`, 1),
		"part below the minimum":     strings.Replace(good, `"part_bytes": 16777216`, `"part_bytes": 1048576`, 1),
		"part above request cap":     strings.Replace(good, `"part_bytes": 16777216`, `"part_bytes": 8589934592`, 1),
		"empty bucket":               strings.Replace(good, `"bucket": "b"`, `"bucket": ""`, 1),
		"empty region":               strings.Replace(good, `"region": "ru-central-1"`, `"region": ""`, 1),
		"empty key file":             strings.Replace(good, `{"file": "/k"}`, `{"file": ""}`, 1),
		"empty secret file":          strings.Replace(good, `{"file": "/s"}`, `{"file": ""}`, 1),
		"prefix with slash":          strings.Replace(good, `"prefix": "root"`, `"prefix": "/root"`, 1),
		"not a URL":                  strings.Replace(good, `"https://s3.example.com"`, `"s3.example.com"`, 1),
		"zero request timeout":       strings.Replace(good, `"5m"`, `"0s"`, 1),
		"zero max request":           strings.Replace(good, `"max_request_bytes": 5368709120`, `"max_request_bytes": 0`, 1),
		"object below request":       strings.Replace(good, `"max_object_bytes": 5497558138880`, `"max_object_bytes": 1`, 1),
		"unknown member":             strings.Replace(good, `{`, `{"zzz": 1,`, 1),
	}
	build := func(raw string) error {
		t.Helper()
		_, err := storage.Build(context.Background(), r, "s3", jsontext.Value(raw),
			storage.BuildInput{CallParallelism: 1}, instances.Deps{Instance: "s3"})
		return err
	}
	for name, raw := range bad {
		if err := build(raw); err == nil {
			t.Errorf("%s: config accepted: %s", name, raw)
		}
	}
	if err := build(good); err != nil {
		t.Errorf("the good config was rejected: %v", err)
	}
	supported := strings.Replace(good, `"when_required"`, `"when_supported"`, 1)
	if err := build(supported); err != nil {
		t.Errorf("a when_supported config was rejected: %v", err)
	}
	// The class is the endpoint's own token, not the AWS enum, and it may be
	// empty; both are what an S3-compatible deployment writes.
	for _, class := range []string{"ICE", "COLD", "SINGLE", "ice", ""} {
		raw := strings.Replace(good, `"STANDARD"`, `"`+class+`"`, 1)
		if err := build(raw); err != nil {
			t.Errorf("storage_class %q was rejected: %v", class, err)
		}
	}
}

func TestBuildRejectsCanceledContext(t *testing.T) {
	f := newFakeS3(t, testBucket)
	body, err := json.Marshal(baseConfig(t, f, nil))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := storage.Build(ctx, testRegistry(t), "s3", body,
		storage.BuildInput{CallParallelism: 1}, instances.Deps{Instance: "s3", Log: slog.New(slog.DiscardHandler)}); err == nil {
		t.Fatal("a cancelled context built a storage")
	}
}

func TestCanceledContexts(t *testing.T) {
	s, _ := newStorage(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Describe(ctx); err == nil {
		t.Error("Describe")
	}
	if _, err := s.Put(ctx, storage.PutRequest{Key: "k", Size: 1}, strings.NewReader("x")); err == nil {
		t.Error("Put")
	}
	if _, err := s.Stat(ctx, "k"); err == nil {
		t.Error("Stat")
	}
	if _, err := s.List(ctx, storage.ListRequest{}); err == nil {
		t.Error("List")
	}
	if err := s.Delete(ctx, "k"); err == nil {
		t.Error("Delete")
	}
	if err := s.Get(ctx, "k", io.Discard); err == nil {
		t.Error("Get")
	}
	if err := checkerOf(t, s).Check(ctx); err == nil {
		t.Error("Check")
	}
}

// TestOperationsReportAnUnreadableSecret: the credential files are read per
// call, so a secret that cannot be read fails the call, never the construction.
func TestOperationsReportAnUnreadableSecret(t *testing.T) {
	s, _ := newStorage(t, func(raw map[string]any) {
		raw["secret_access_key"] = map[string]any{"file": filepath.Join(t.TempDir(), "absent")}
	})
	ctx := context.Background()
	if _, err := s.Put(ctx, storage.PutRequest{Key: "k", Size: 1}, strings.NewReader("x")); err == nil {
		t.Error("Put with an unreadable secret succeeded")
	}
	if _, err := s.Stat(ctx, "k"); err == nil {
		t.Error("Stat with an unreadable secret succeeded")
	}
	if _, err := s.List(ctx, storage.ListRequest{}); err == nil {
		t.Error("List with an unreadable secret succeeded")
	}
	if err := s.Delete(ctx, "k"); err == nil {
		t.Error("Delete with an unreadable secret succeeded")
	}
	if err := s.Get(ctx, "k", io.Discard); err == nil {
		t.Error("Get with an unreadable secret succeeded")
	}
	if err := checkerOf(t, s).Check(ctx); err == nil {
		t.Error("Check with an unreadable secret succeeded")
	}
}

func TestListDropsKeysOutsideTheRoot(t *testing.T) {
	s, f := newStorage(t, nil)
	f.listForeign = true
	page, err := s.List(context.Background(), storage.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range page.Objects {
		if strings.HasPrefix(o.Key, "outside") {
			t.Errorf("a key outside the storage root was listed: %+v", o)
		}
	}
}

func TestListFailureIsTransient(t *testing.T) {
	s, f := newStorage(t, nil)
	f.failAlways["list"] = http.StatusInternalServerError
	if _, err := s.List(context.Background(), storage.ListRequest{}); err == nil || classOf(err) != pluginerrors.ClassTransient {
		t.Fatalf("a failed listing: got %v", err)
	}
}

func TestDeleteFailureIsTransient(t *testing.T) {
	s, f := newStorage(t, nil)
	f.failAlways["delete"] = http.StatusInternalServerError
	if err := s.Delete(context.Background(), "k"); err == nil || classOf(err) != pluginerrors.ClassTransient {
		t.Fatalf("a failed delete: got %v", err)
	}
}

func TestGetFailureIsTransient(t *testing.T) {
	s, f := newStorage(t, nil)
	f.failAlways["get"] = http.StatusInternalServerError
	if err := s.Get(context.Background(), "k", io.Discard); err == nil || classOf(err) != pluginerrors.ClassTransient {
		t.Fatalf("a failed download: got %v", err)
	}
}

// TestGetCancelBeforeHeadersReturnsContextCanceled proves caller cancellation
// while waiting for response headers returns context.Canceled (unclassified),
// never ClassTransient.
func TestGetCancelBeforeHeadersReturnsContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(entered) })
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	s, _ := newStorage(t, func(raw map[string]any) {
		raw["endpoint"] = srv.URL
		raw["request_timeout"] = "1h"
	})
	done := make(chan error, 1)
	go func() { done <- s.Get(ctx, "a.bin", io.Discard) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("get request never reached the server")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err %v, want context.Canceled", err)
		}
		if class := classOf(err); class != "" {
			t.Errorf("class %q, want unclassified for caller cancellation", class)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Get did not return after its context was cancelled")
	}
}

// TestGetCancelMidBodyReturnsPromptly cancels while the object's body is
// already flowing — not before the request starts, which would prove nothing
// but the first ctx check.
func TestGetCancelMidBodyReturnsPromptly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, f := newStorage(t, nil)
	body := bytes.Repeat([]byte("x"), 4096)
	if _, err := s.Put(ctx, storage.PutRequest{Key: "stall.bin", Size: int64(len(body))}, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	f.getStall = true
	dst := &signalWriter{done: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- s.Get(ctx, "stall.bin", dst) }()
	// The cancel has to land inside the read, not before the answer began: the
	// first byte written to the destination is what proves the call is past its
	// response headers and inside io.Copy.
	select {
	case <-dst.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the download never started reading")
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a download whose context ended returned success")
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err %v, want the context's own error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Get did not return after its context was cancelled")
	}
}

// signalWriter reports the first byte a download wrote: proof the client is
// inside its read loop rather than still waiting for the answer to begin.
type signalWriter struct {
	once sync.Once
	done chan struct{}
}

func (w *signalWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.done) })
	return len(p), nil
}

// newPattern returns deterministic bytes for upload tests.
func newPattern(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func newRandomHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

func waitFor(t *testing.T, cond func() bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition did not become true in time")
}

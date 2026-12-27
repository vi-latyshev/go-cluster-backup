package kubeapi

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
)

// tokenFile writes a token file and returns its path.
func tokenFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("token-1"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// newClient builds a Client pointed at a test server, bypassing New's
// environment and CA plumbing so a single doWith branch can be exercised.
func newClient(t *testing.T, base string) *Client {
	t.Helper()
	return &Client{base: base, tokenFile: tokenFile(t), http: &http.Client{}}
}

// TestDoWithEncodeRequestIsPermanent: a body the JSON encoder cannot represent
// is a permanent error naming the encode step, never a retried request.
func TestDoWithEncodeRequestIsPermanent(t *testing.T) {
	c := newClient(t, "http://example.com")
	err := c.doWith(context.Background(), http.MethodPost, "/x", "application/json", nil, make(chan int), &struct{}{})
	if err == nil {
		t.Fatal("an unencodable body was accepted")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassPermanent {
		t.Fatalf("class = %q, want permanent", class)
	}
	if !strings.Contains(err.Error(), "encode request") {
		t.Fatalf("error = %v", err)
	}
}

// TestDoWithInvalidRequestIsPermanent: a request the standard library refuses to
// build — an invalid method — is permanent, and it is reported before any I/O.
func TestDoWithInvalidRequestIsPermanent(t *testing.T) {
	c := newClient(t, "http://example.com")
	err := c.doWith(context.Background(), "BAD METHOD", "/x", "application/json", nil, nil, nil)
	if err == nil {
		t.Fatal("an invalid method was accepted")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassPermanent {
		t.Fatalf("class = %q, want permanent", class)
	}
}

// TestDoWithNilOutDiscardsBody: a call that wants no decoded result reads and
// discards the body, so a caller with nothing to decode still drains the
// connection.
func TestDoWithNilOutDiscardsBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ignored":true}`))
	}))
	defer srv.Close()
	c := newClient(t, srv.URL)
	if err := c.doWith(context.Background(), http.MethodGet, "/", "application/json", nil, nil, nil); err != nil {
		t.Fatalf("doWith = %v", err)
	}
}

// TestDoWithDecodeResponseIsTransient: a 2xx answer whose body is not the JSON
// the caller expected is transient, so execution retries it.
func TestDoWithDecodeResponseIsTransient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`not json`))
	}))
	defer srv.Close()
	c := newClient(t, srv.URL)
	err := c.doWith(context.Background(), http.MethodGet, "/", "application/json", nil, nil, &struct{}{})
	if err == nil {
		t.Fatal("a non-JSON body was decoded")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassTransient {
		t.Fatalf("class = %q, want transient", class)
	}
	if !strings.Contains(err.Error(), "decode response") {
		t.Fatalf("error = %v", err)
	}
}

// TestDoWithReadResponseIsTransient: a body the server promised but did not
// deliver is transient, so a truncated answer is retried rather than decoded.
func TestDoWithReadResponseIsTransient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"k":"`))
	}))
	defer srv.Close()
	c := newClient(t, srv.URL)
	err := c.doWith(context.Background(), http.MethodGet, "/", "application/json", nil, nil, &struct{}{})
	if err == nil {
		t.Fatal("a truncated body was decoded")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassTransient {
		t.Fatalf("class = %q, want transient", class)
	}
	if !strings.Contains(err.Error(), "read response") {
		t.Fatalf("error = %v", err)
	}
}

// TestDoWithCancelledDuringRequestReturnsContext: when the context is cancelled
// while the request is in flight, the context's own error is returned, not a
// transport error wrapped as transient — a cancelled run is not a retryable one.
func TestDoWithCancelledDuringRequestReturnsContext(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
	}))
	defer srv.Close()
	defer close(release)

	c := newClient(t, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		errc <- c.doWith(ctx, http.MethodGet, "/", "application/json", nil, nil, &struct{}{})
	}()
	<-entered
	cancel()
	err := <-errc
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if class, _ := pluginerrors.ClassOf(err); class != "" {
		t.Fatalf("a cancelled request was classified %q: %v", class, err)
	}
}

// TestTokenReadErrorIsTransient: a token file that cannot be read is transient —
// a projected token mount can come back — and the error names the file.
func TestTokenReadErrorIsTransient(t *testing.T) {
	c := &Client{tokenFile: filepath.Join(t.TempDir(), "missing")}
	_, err := c.token()
	if err == nil {
		t.Fatal("a missing token file was accepted")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassTransient {
		t.Fatalf("class = %q, want transient", class)
	}
	if !strings.Contains(err.Error(), "read token file") {
		t.Fatalf("error = %v", err)
	}
}

func TestDoWithResponseExceedsLimitIsTransient(t *testing.T) {
	orig := maxResponseBytes
	maxResponseBytes = 16
	t.Cleanup(func() { maxResponseBytes = orig })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"value":"0123456789abcdef"}`))
	}))
	defer srv.Close()

	c := newClient(t, srv.URL)
	err := c.doWith(context.Background(), http.MethodGet, "/", "application/json", nil, nil, &struct{}{})
	if err == nil {
		t.Fatal("an oversized response was accepted")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassTransient {
		t.Fatalf("class = %q, want transient", class)
	}
	if !strings.Contains(err.Error(), "read response") || !strings.Contains(err.Error(), "response exceeds") {
		t.Fatalf("error = %v", err)
	}
}

func testTLSCert(t *testing.T, cn string) (tls.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		IsCA:                  true,
		BasicConstraintsValid: true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return tlsCert, certPEM
}

func TestCATransportReloadAndFallback(t *testing.T) {
	cert1, pem1 := testTLSCert(t, "ca-1")
	cert2, pem2 := testTLSCert(t, "ca-2")
	srv2 := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv2.TLS = &tls.Config{Certificates: []tls.Certificate{cert2}}
	srv2.StartTLS()
	defer srv2.Close()
	_ = cert1

	caPath := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caPath, pem1, 0o600); err != nil {
		t.Fatal(err)
	}
	tr, err := newCATransport(caPath)
	if err != nil {
		t.Fatal(err)
	}
	initial := tr.current()

	// Unchanged file keeps the same transport.
	if got := tr.current(); got != initial {
		t.Fatal("unchanged CA file replaced transport")
	}

	// Unreadable file keeps the previous transport.
	if err := os.Remove(caPath); err != nil {
		t.Fatal(err)
	}
	if got := tr.current(); got != initial {
		t.Fatal("unreadable CA file replaced transport")
	}

	// Invalid PEM keeps the previous transport.
	if err := os.WriteFile(caPath, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := tr.current(); got != initial {
		t.Fatal("invalid CA file replaced transport")
	}

	// Rotated valid CA swaps transport and serves requests to the new server.
	if err := os.WriteFile(caPath, pem2, 0o600); err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv2.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip after CA rotation = %v", err)
	}
	_ = resp.Body.Close()
	if tr.current() == initial {
		t.Fatal("rotated CA file did not replace transport")
	}
	tr.CloseIdleConnections()
}

func TestCATransportConcurrentReloadNoRollback(t *testing.T) {
	_, pem1 := testTLSCert(t, "ca-1")
	cert2, pem2 := testTLSCert(t, "ca-2")
	srv2 := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv2.TLS = &tls.Config{Certificates: []tls.Certificate{cert2}}
	srv2.StartTLS()
	defer srv2.Close()

	caPath := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caPath, pem1, 0o600); err != nil {
		t.Fatal(err)
	}
	tr, err := newCATransport(caPath)
	if err != nil {
		t.Fatal(err)
	}
	defer tr.CloseIdleConnections()
	initial := tr.current()

	const workers = 16
	var stop atomic.Bool
	var want atomic.Pointer[http.Transport]
	var wg sync.WaitGroup
	errCh := make(chan string, workers)

	start := make(chan struct{})
	for i := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for !stop.Load() {
				expected := want.Load()
				got := tr.current()
				if expected != nil && got != expected {
					select {
					case errCh <- "active transport changed after CA rotation":
					default:
					}
					return
				}
				if id%2 == 0 {
					req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, srv2.URL, nil)
					if reqErr == nil {
						if resp, rtErr := tr.RoundTrip(req); rtErr == nil {
							_ = resp.Body.Close()
						}
					}
				}
			}
		}(i)
	}

	close(start)
	// Swap the CA file atomically while concurrent readers call current/RoundTrip.
	tmpPath := caPath + ".tmp"
	if err := os.WriteFile(tmpPath, pem2, 0o600); err != nil {
		stop.Store(true)
		wg.Wait()
		t.Fatal(err)
	}
	if err := os.Rename(tmpPath, caPath); err != nil {
		stop.Store(true)
		wg.Wait()
		t.Fatal(err)
	}
	afterSwap := tr.current()
	if afterSwap == initial {
		stop.Store(true)
		wg.Wait()
		t.Fatal("rotated CA file did not replace transport")
	}
	want.Store(afterSwap)

	// Keep concurrent readers running briefly after rotation to catch any late rollback.
	time.Sleep(15 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	select {
	case msg := <-errCh:
		t.Fatal(msg)
	default:
	}

	if got := tr.current(); got != afterSwap {
		t.Fatal("transport changed after CA rotation completed")
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv2.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip after concurrent rotation = %v", err)
	}
	_ = resp.Body.Close()
}

func TestStatusErrorGoneAndRetryAfter(t *testing.T) {
	cases := []struct {
		name       string
		code       int
		retryAfter string
		wantClass  pluginerrors.Class
		wantAfter  time.Duration
	}{
		{"gone", http.StatusGone, "", pluginerrors.ClassTransient, 0},
		{"too many requests retry-after", http.StatusTooManyRequests, "7", pluginerrors.ClassTransient, 7 * time.Second},
		{"unavailable retry-after", http.StatusServiceUnavailable, "3", pluginerrors.ClassTransient, 3 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.retryAfter != "" {
					w.Header().Set("Retry-After", tc.retryAfter)
				}
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte(`{"message":"boom"}`))
			}))
			defer srv.Close()

			c := newClient(t, srv.URL)
			err := c.doWith(context.Background(), http.MethodGet, "/", "application/json", nil, nil, &struct{}{})
			if err == nil {
				t.Fatal("no error")
			}
			class, after := pluginerrors.ClassOf(err)
			if class != tc.wantClass {
				t.Fatalf("class = %q, want %q", class, tc.wantClass)
			}
			if after != tc.wantAfter {
				t.Fatalf("retry-after = %s, want %s", after, tc.wantAfter)
			}
		})
	}
}

func TestListFieldSelectorForwarding(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.URL.Query().Get("fieldSelector")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer srv.Close()

	c := newClient(t, srv.URL)
	ctx := context.Background()

	if _, err := c.ListPVCs(ctx, ListRequest{FieldSelector: "metadata.name=pvc-1", PageSize: 10}); err != nil {
		t.Fatal(err)
	}
	if got != "metadata.name=pvc-1" {
		t.Fatalf("ListPVCs fieldSelector = %q, want metadata.name=pvc-1", got)
	}

	if _, err := c.ListPVs(ctx, ListRequest{FieldSelector: "metadata.name=pv-1", PageSize: 10}); err != nil {
		t.Fatal(err)
	}
	if got != "metadata.name=pv-1" {
		t.Fatalf("ListPVs fieldSelector = %q, want metadata.name=pv-1", got)
	}

	if _, err := c.ListJobs(ctx, "ns-a", ListRequest{FieldSelector: "metadata.name=job-1", PageSize: 10}); err != nil {
		t.Fatal(err)
	}
	if got != "metadata.name=job-1" {
		t.Fatalf("ListJobs fieldSelector = %q, want metadata.name=job-1", got)
	}
}

package kubeapi

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
)

// maxResponseBytes bounds a single API server response body. It is a variable
// so internal tests can lower it without allocating 64 MiB.
var maxResponseBytes int64 = 64 << 20

// buildTransport clones http.DefaultTransport so proxy, HTTP/2 and idle pool
// defaults remain intact, and installs caPEM as the sole root pool.
func buildTransport(caFile string, caPEM []byte) (*http.Transport, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("CA file %s holds no certificate", caFile)
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = &tls.Config{
		RootCAs:    pool,
		MinVersion: tls.VersionTLS12,
	}
	return tr, nil
}

// caTransport reloads the CA bundle when its file bytes change, keeping the
// previous transport on read or parse errors so a transient rotation glitch
// never breaks live calls.
type caTransport struct {
	caFile    string
	mu        sync.Mutex
	rawPEM    []byte
	transport *http.Transport
}

func newCATransport(caFile string) (*caTransport, error) {
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read CA file: %w", err)
	}
	tr, err := buildTransport(caFile, caPEM)
	if err != nil {
		return nil, err
	}
	return &caTransport{
		caFile:    caFile,
		rawPEM:    caPEM,
		transport: tr,
	}, nil
}

func (t *caTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.current().RoundTrip(req)
}

func (t *caTransport) current() *http.Transport {
	t.mu.Lock()
	caPEM, err := os.ReadFile(t.caFile)
	if err != nil || bytes.Equal(caPEM, t.rawPEM) {
		tr := t.transport
		t.mu.Unlock()
		return tr
	}
	next, err := buildTransport(t.caFile, caPEM)
	if err != nil {
		tr := t.transport
		t.mu.Unlock()
		return tr
	}
	old := t.transport
	t.transport = next
	t.rawPEM = caPEM
	t.mu.Unlock()
	old.CloseIdleConnections()
	return next
}

// CloseIdleConnections delegates to the active transport so
// http.Client.CloseIdleConnections releases its pooled connections.
func (t *caTransport) CloseIdleConnections() {
	t.mu.Lock()
	tr := t.transport
	t.mu.Unlock()
	tr.CloseIdleConnections()
}

// boundedReader records read failures and refuses bodies larger than limit so
// streaming JSON decoding can distinguish transport/size errors from syntax
// errors.
type boundedReader struct {
	r       io.Reader
	read    int64
	limit   int64
	readErr error
}

func (b *boundedReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.read += int64(n)
	if b.read > b.limit {
		b.readErr = fmt.Errorf("response exceeds %d bytes", b.limit)
		return 0, b.readErr
	}
	if err != nil && err != io.EOF {
		b.readErr = err
	}
	return n, err
}

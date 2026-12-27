package webhook

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	json "encoding/json/v2"

	"github.com/vi-latyshev/go-cluster-backup/internal/loader"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/model"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/notifier"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/notifier/notifiertest"
)

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout https://secret.example.com/tok" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func buildInternal(t *testing.T, cfg map[string]any) *Notifier {
	t.Helper()
	lr := loader.New()
	r := instances.NewRegistry()
	if err := loader.Add(lr, Spec, func(lr *loader.Registry) error {
		return Apply(lr, r)
	}); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n, err := instances.Build(context.Background(), r, notifier.Kind, "webhook", raw,
		instances.Deps{Instance: "webhook", Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	return n.(*Notifier)
}

func baseInternalConfig(url string) map[string]any {
	return map[string]any{
		"url":                url,
		"ca_file":            "",
		"endpoint_templates": false,
		"method":             "POST",
		"headers":            map[string]string{},
		"body_format":        "yaml",
		"timeout":            "5s",
		"success_status":     []int{200},
		"max_response_bytes": 64,
		"events":             map[string]string{model.EventFinished: "Backup {{ .Run.Outcome }}"},
		"payload":            "title: {{ json .Title }}",
	}
}

func TestClassifyTransportError(t *testing.T) {
	cases := map[string]struct {
		err        error
		wantClass  pluginerrors.Class
		wantPhrase string
		secret     string
	}{
		"tls cert verification": {
			err:        &tls.CertificateVerificationError{Err: errors.New("x509: secret.example.com")},
			wantClass:  pluginerrors.ClassPermanent,
			wantPhrase: "posting run_finished: TLS certificate verification failed",
			secret:     "secret.example.com",
		},
		"timeout": {
			err:        timeoutError{},
			wantClass:  pluginerrors.ClassTransient,
			wantPhrase: "posting run_finished: timed out",
			secret:     "secret.example.com",
		},
		"dns lookup": {
			err:        &net.DNSError{Err: "no such host", Name: "secret-bot.internal.example"},
			wantClass:  pluginerrors.ClassTransient,
			wantPhrase: "posting run_finished: DNS lookup failed",
			secret:     "secret-bot.internal.example",
		},
		"connection refused": {
			err:        syscall.ECONNREFUSED,
			wantClass:  pluginerrors.ClassTransient,
			wantPhrase: "posting run_finished: connection refused",
		},
		"generic fallback": {
			err:        errors.New("dial tcp: https://example.com/botSECRET"),
			wantClass:  pluginerrors.ClassTransient,
			wantPhrase: "posting run_finished: the receiver did not answer",
			secret:     "botSECRET",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := classifyTransportError(model.EventFinished, tc.err)
			if class, _ := pluginerrors.ClassOf(got); class != tc.wantClass {
				t.Errorf("class = %q, want %q", class, tc.wantClass)
			}
			if got.Error() != tc.wantPhrase {
				t.Errorf("error = %q, want %q", got.Error(), tc.wantPhrase)
			}
			if tc.secret != "" && strings.Contains(got.Error(), tc.secret) {
				t.Errorf("error leaked secret %q: %q", tc.secret, got.Error())
			}
		})
	}
}

func TestCloseNilAndInitializedClient(t *testing.T) {
	n := buildInternal(t, baseInternalConfig("http://127.0.0.1:1/never"))
	if n.client != nil {
		t.Fatal("expected lazy client to be nil after Build")
	}
	if err := n.Close(); err != nil {
		t.Fatalf("Close with nil client: %v", err)
	}
	if _, err := n.httpClient(); err != nil {
		t.Fatalf("httpClient: %v", err)
	}
	if n.client == nil {
		t.Fatal("expected client to be initialized")
	}
	if err := n.Close(); err != nil {
		t.Fatalf("Close with initialized client: %v", err)
	}
}

func TestHTTPClientCAFile(t *testing.T) {
	dir := t.TempDir()

	t.Run("relative ca_file refused in Validate", func(t *testing.T) {
		var cfg Config
		cfg.URL = "https://notify.example.com/backup"
		cfg.CAFile = "relative/ca.pem"
		cfg.Method = http.MethodPost
		cfg.BodyFormat = formatYAML
		cfg.Timeout = model.Duration(time.Second)
		cfg.SuccessStatus = []int{200}
		cfg.MaxResponseBytes = 64
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "must be absolute") {
			t.Fatalf("Validate = %v, want absolute path error", err)
		}
	})

	t.Run("missing ca_file", func(t *testing.T) {
		missing := filepath.Join(dir, "missing.pem")
		cfg := baseInternalConfig("https://notify.example.com/backup")
		cfg["ca_file"] = missing
		n := buildInternal(t, cfg)
		err := n.Check(context.Background())
		if err == nil || !strings.Contains(err.Error(), "read ca_file") {
			t.Fatalf("Check = %v, want read ca_file error", err)
		}
		if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassPermanent {
			t.Errorf("class = %q, want permanent", class)
		}
	})

	t.Run("non-PEM ca_file", func(t *testing.T) {
		bad := filepath.Join(dir, "bad.pem")
		if err := os.WriteFile(bad, []byte("not a pem cert"), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg := baseInternalConfig("https://notify.example.com/backup")
		cfg["ca_file"] = bad
		n := buildInternal(t, cfg)
		_, err := n.httpClient()
		if err == nil || !strings.Contains(err.Error(), "holds no certificate") {
			t.Fatalf("httpClient = %v, want holds no certificate error", err)
		}
	})

	t.Run("valid ca_file", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		cert, err := x509.ParseCertificate(srv.TLS.Certificates[0].Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
		caPath := filepath.Join(dir, "ca.pem")
		if err := os.WriteFile(caPath, pemBytes, 0o600); err != nil {
			t.Fatal(err)
		}

		cfg := baseInternalConfig(srv.URL)
		cfg["ca_file"] = caPath
		n := buildInternal(t, cfg)
		if err := n.Check(context.Background()); err != nil {
			t.Fatalf("Check: %v", err)
		}
		if err := n.Notify(context.Background(), notifiertest.Event()); err != nil {
			t.Fatalf("Notify against TLS server with ca_file: %v", err)
		}
		tr := n.client.Transport.(*http.Transport)
		if tr.TLSClientConfig == nil || tr.TLSClientConfig.MinVersion != tls.VersionTLS12 {
			t.Errorf("expected MinVersion TLS 1.2, got %+v", tr.TLSClientConfig)
		}
	})
}

func TestMethodGETBodylessAndValidation(t *testing.T) {
	t.Run("GET rejects non-empty payload in Validate", func(t *testing.T) {
		cfg := baseInternalConfig("http://127.0.0.1:1/never")
		cfg["method"] = http.MethodGet
		cfg["payload"] = "title: {{ json .Title }}"
		lr := loader.New()
		r := instances.NewRegistry()
		if err := loader.Add(lr, Spec, func(lr *loader.Registry) error {
			return Apply(lr, r)
		}); err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		err = r.Check("notifier", "webhook", raw)
		if err == nil || !strings.Contains(err.Error(), "method GET carries no request body") {
			t.Fatalf("Check = %v, want GET body refusal", err)
		}
	})

	t.Run("GET Notify sends no body and no Content-Type", func(t *testing.T) {
		var gotMethod, gotCT string
		var gotBody []byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotMethod = r.Method
			gotCT = r.Header.Get("Content-Type")
			gotBody, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		cfg := baseInternalConfig(srv.URL)
		cfg["method"] = http.MethodGet
		cfg["payload"] = ""
		n := buildInternal(t, cfg)
		if err := n.Notify(context.Background(), notifiertest.Event()); err != nil {
			t.Fatalf("Notify: %v", err)
		}
		if gotMethod != http.MethodGet {
			t.Errorf("method = %q, want GET", gotMethod)
		}
		if gotCT != "" {
			t.Errorf("Content-Type = %q, want empty", gotCT)
		}
		if len(gotBody) != 0 {
			t.Errorf("body = %q, want empty", gotBody)
		}
	})
}

func TestYAMLContentTypeDefaultAndOverride(t *testing.T) {
	t.Run("defaults to application/json", func(t *testing.T) {
		var gotCT string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotCT = r.Header.Get("Content-Type")
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		n := buildInternal(t, baseInternalConfig(srv.URL))
		if err := n.Notify(context.Background(), notifiertest.Event()); err != nil {
			t.Fatalf("Notify: %v", err)
		}
		if gotCT != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", gotCT)
		}
	})

	t.Run("respects explicit override", func(t *testing.T) {
		var gotCT string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotCT = r.Header.Get("Content-Type")
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		cfg := baseInternalConfig(srv.URL)
		cfg["headers"] = map[string]string{"Content-Type": "application/vnd.custom+json"}
		n := buildInternal(t, cfg)
		if err := n.Notify(context.Background(), notifiertest.Event()); err != nil {
			t.Fatalf("Notify: %v", err)
		}
		if gotCT != "application/vnd.custom+json" {
			t.Errorf("Content-Type = %q, want application/vnd.custom+json", gotCT)
		}
	})
}

func TestRetryAfterPropagation(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", "7")
				w.WriteHeader(status)
			}))
			t.Cleanup(srv.Close)

			n := buildInternal(t, baseInternalConfig(srv.URL))
			err := n.Notify(context.Background(), notifiertest.Event())
			if err == nil {
				t.Fatalf("expected error for HTTP %d", status)
			}
			class, after := pluginerrors.ClassOf(err)
			if class != pluginerrors.ClassTransient {
				t.Errorf("class = %q, want transient", class)
			}
			if after != 7*time.Second {
				t.Errorf("retry after = %s, want 7s", after)
			}
		})
	}
}

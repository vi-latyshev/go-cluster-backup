// Package webhook is the notifier plugin that delivers an HTTP request per
// run event. Both texts it sends are the config file's own: a plain-text
// message template per event (see message.go) and one payload template for
// every event, which turns that message into whatever body a receiver takes.
// This package knows no receiver and ships no message, so an endpoint taking a
// title and a list of lines, one taking a single string and one taking a
// document built from the event are all served by the configuration.
package webhook

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	json "encoding/json/v2"

	"go.yaml.in/yaml/v4"

	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/configuration"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/model"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/notifier"
)

const maxBodyBytes = 1 << 20

// The two body formats: how a rendered payload becomes the request body.
const (
	// formatYAML reads the rendered payload as a YAML document — the empty
	// lines of the render are dropped first — and sends its JSON encoding, so
	// the config writes a body a human can read and the receiver gets JSON.
	formatYAML = "yaml"
	// formatText sends the rendered payload exactly as it came out.
	formatText = "text"
)

// Config is one webhook notifier. The endpoint and the mechanics are what the
// deployment states once; the messages and the body are what it writes itself, in the
// shape of its own receiver.
type Config struct {
	URL    string `json:"url" required:"true" doc:"endpoint every delivered event is posted to, e.g. https://notify.example.com/backup"`
	CAFile string `json:"ca_file" doc:"optional absolute path to a PEM CA bundle for verifying the receiver TLS certificate; empty uses the system root pool"`
	// EndpointTemplates makes URL and every header value an endpoint template:
	// one function, secret PATH, reads an absolute-path mounted secret file
	// where the value is rendered. It is opt-in because unconditional templating
	// would silently rewrite an old literal that happens to carry {{ braces,
	// which is a config break with no error. Default false keeps both fields
	// literal, braces included.
	EndpointTemplates bool `json:"endpoint_templates" doc:"render url and header values as templates with the endpoint-only function secret PATH, which reads an absolute-path mounted secret file of at most 4096 bytes; false keeps both fields literal, {{ braces included"`

	Method     string            `json:"method" doc:"HTTP method: GET, POST, PUT or PATCH"`
	Headers    map[string]string `json:"headers" doc:"request headers; a credential belongs in a mounted secret, not here, because every value of this file is plain config unless endpoint_templates is on"`
	BodyFormat string            `json:"body_format" doc:"how a rendered payload becomes the request body: yaml drops the empty rendered lines, reads the rest as a YAML document and sends its JSON encoding; text sends the render as it is"`

	// Timeout bounds one attempt, response body included.
	Timeout model.Duration `json:"timeout" doc:"whole-request time budget including the response body"`
	// SuccessStatus is the accepted code list; a code outside it fails the
	// attempt, so there is no "accept anything" mode.
	SuccessStatus []int `json:"success_status" doc:"HTTP status codes that count as delivered; every other code fails the attempt"`
	// MaxResponseBytes caps how much of a failing receiver's response body is
	// read, so a receiver cannot stream forever. The body is never echoed into
	// an error: it may reflect the endpoint's path or query, which is a
	// credential.
	MaxResponseBytes model.ByteSize `json:"max_response_bytes" doc:"most bytes of a failing receiver's response body that are read, so a receiver cannot stream forever; the body is never echoed into an error, because it may carry the endpoint's own path or query"`

	// Events is the message of every event this notifier delivers, keyed by
	// event name. An event with no entry here is "not subscribed": Notify
	// returns notifier.ErrSkipped without a request, because a notifier is handed
	// every run event and refusing the ones it was never told about would fail
	// runs for no reason — and the run counts the skip as neither a failure
	// nor a delivery.
	Events map[string]configuration.Template `json:"events" required:"true" doc:"the message of every event this notifier delivers, keyed by event name; an event with no entry here is not subscribed. The template is plain text: its first rendered line is the title, a line that renders empty is dropped, and a pair of markup backticks marks a line's monospace part"`
	// Payload is one body template for every event, executed with .Title, .Lines
	// (each .Text and .Code), .Text (the whole message) and .Event (the event as
	// the run sent it). The receiver's own key names live here and nowhere
	// else.
	Payload configuration.Template `json:"payload" required:"true" doc:"one request body template for every event, executed with .Title, .Lines (each .Text and .Code), .Text (the whole message, title included) and .Event (the run event); whatever keys the receiver takes are written here"`
}

// readFailure is the diagnosis of a response body that could not be read: the
// caller's own cancellation when it gave up, otherwise the read stage and its
// class — never net/http's text, which can quote the request URI back.
func readFailure(ctx context.Context, event string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return pluginerrors.Transient(fmt.Errorf("reading the %s response: the receiver's answer could not be read", event))
}

// eventNames is every event the run delivers, in the order a refusal names
// them: a key of `events` outside this list is a message the notifier would
// wait for forever.
var eventNames = []string{model.EventStarted, model.EventFinished}

var _ configuration.Validator = Config{}

// Validate checks what a configuration can be refused for offline: the
// endpoint, the mechanics, and every template rendered against the built-in
// sample — a message whose title renders empty or whose fields do not exist,
// and a payload that is not the document its format promises, are errors here
// rather than a night delivered nowhere. The plugin is delivered to a receiver
// whose answer nobody watches: with notifier_failure_is_fatal false a body that
// never renders costs the night silently.
func (c Config) Validate() error {
	var errs []error
	switch {
	case c.URL == "":
		errs = append(errs, errors.New("url is empty"))
	case !strings.HasPrefix(c.URL, "http://") && !strings.HasPrefix(c.URL, "https://"):
		errs = append(errs, errors.New("url must start with http:// or https://"))
	}
	switch c.Method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch:
	default:
		errs = append(errs, fmt.Errorf("method %q is not one of GET, POST, PUT, PATCH", c.Method))
	}
	switch c.BodyFormat {
	case formatYAML, formatText:
	default:
		errs = append(errs, fmt.Errorf("body_format %q is not %s or %s", c.BodyFormat, formatYAML, formatText))
	}
	if c.Timeout.Std() <= 0 {
		errs = append(errs, fmt.Errorf("timeout must be positive, got %s", c.Timeout))
	}
	if len(c.SuccessStatus) == 0 {
		errs = append(errs, errors.New("success_status is empty: with no accepted code every response would fail"))
	}
	seenStatus := map[int]bool{}
	for _, code := range c.SuccessStatus {
		if code < 100 || code > 599 {
			errs = append(errs, fmt.Errorf("success_status %d is not an HTTP status code", code))
			continue
		}
		if seenStatus[code] {
			errs = append(errs, fmt.Errorf("success_status lists %d twice", code))
		}
		seenStatus[code] = true
	}
	if c.MaxResponseBytes < 1 || c.MaxResponseBytes > maxBodyBytes {
		errs = append(errs, fmt.Errorf("max_response_bytes must be between 1 and %d, got %d", maxBodyBytes, c.MaxResponseBytes))
	}
	for _, name := range slices.Sorted(maps.Keys(c.Events)) {
		if !slices.Contains(eventNames, name) {
			errs = append(errs, fmt.Errorf("events/%s: the run delivers %s, and a key naming no event it sends is a message nobody ever receives",
				name, strings.Join(eventNames, " and ")))
		}
		if err := c.Events[name].Check(reflect.TypeFor[model.Event]()); err != nil {
			errs = append(errs, fmt.Errorf("events/%s: %w", name, err))
		}
		event, err := newMessage(name, c.Events[name])
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, s := range samples() {
			if s.ev.Name != name {
				// A key subscribes to one event: the night a run_finished
				// message describes never carries the outcome a started run
				// still has.
				continue
			}
			if _, err := event.renderJudged(cleanEvent(s.ev)); err != nil {
				errs = append(errs, fmt.Errorf("%w (rendered against %s)", err, s.name))
			}
		}
	}
	if c.CAFile != "" && !filepath.IsAbs(c.CAFile) {
		errs = append(errs, fmt.Errorf("ca_file %q must be absolute", c.CAFile))
	}
	if c.Method == http.MethodGet {
		if strings.TrimSpace(c.Payload.Text()) != "" {
			errs = append(errs, errors.New(`method GET carries no request body; set payload to ""`))
		}
	} else {
		if err := c.Payload.Check(reflect.TypeFor[payloadData]()); err != nil {
			errs = append(errs, fmt.Errorf("payload: %w", err))
		}
		if c.BodyFormat == formatYAML || c.BodyFormat == formatText {
			for _, s := range samples() {
				if _, err := c.bodyJudged(sampleMessage(), cleanEvent(s.ev)); err != nil {
					errs = append(errs, fmt.Errorf("payload: rendered against %s: %w", s.name, err))
				}
			}
		}
	}
	errs = append(errs, validateEndpoint(c)...)
	return errors.Join(errs...)
}

// body renders the payload template for one message and returns the bytes the
// request carries. In yaml the empty lines of the render are dropped, the rest
// is read as a YAML document and sent as its JSON encoding; in text the render
// is sent as it came out. A body that renders to nothing is refused: it would
// be a request that tells the receiver nothing at all.
func (c Config) body(msg Message, ev model.Event) ([]byte, error) {
	rendered, err := c.Payload.Render(payloadData{
		Title: msg.Title, Lines: msg.Lines, Text: msg.Text(), Event: ev,
	})
	if err != nil {
		return nil, fmt.Errorf("rendering the payload: %w", err)
	}
	return c.bodyFrom(rendered)
}

// bodyJudged is body with validate's pick judge: an enum value every
// deployment produces and no pair names fails the payload here instead of the
// night. The notifier a run uses renders with the real pick.
func (c Config) bodyJudged(msg Message, ev model.Event) ([]byte, error) {
	rendered, err := c.Payload.RenderJudged(reflect.TypeFor[payloadData](), payloadData{
		Title: msg.Title, Lines: msg.Lines, Text: msg.Text(), Event: ev,
	})
	if err != nil {
		return nil, fmt.Errorf("rendering the payload: %w", err)
	}
	return c.bodyFrom(rendered)
}

// bodyFrom turns one rendered payload into the request body its format
// promises.
func (c Config) bodyFrom(rendered string) ([]byte, error) {
	switch c.BodyFormat {
	case formatYAML:
		// What a receiver takes as a document is cleaned first: a byte the
		// YAML document cannot carry would cost the whole message, and the
		// event a payload may pull from is arbitrary text from the cluster.
		text := sanitize(strings.Join(nonEmptyLines(rendered), "\n"))
		if strings.TrimSpace(text) == "" {
			return nil, errors.New("the payload renders to nothing")
		}
		var doc any
		if err := yaml.Unmarshal([]byte(text), &doc); err != nil {
			return nil, fmt.Errorf("the rendered payload is not a YAML document: %w", err)
		}
		// Deterministic: two deliveries of one night are one message, and a
		// receiver that dedups or a test that compares bytes depends on it.
		out, err := json.Marshal(doc, json.Deterministic(true))
		if err != nil {
			return nil, fmt.Errorf("the rendered payload does not encode as JSON: %w", err)
		}
		return out, nil
	case formatText:
		if strings.TrimSpace(rendered) == "" {
			return nil, errors.New("the payload renders to nothing")
		}
		return []byte(sanitize(rendered)), nil
	}
	return nil, fmt.Errorf("body_format %q is not %s or %s", c.BodyFormat, formatYAML, formatText)
}

type Notifier struct {
	cfg      Config
	accepted map[int]bool
	events   map[string]*eventMessage
	endpoint *endpoint
	mu       sync.Mutex
	client   *http.Client
	log      *slog.Logger
}

// httpClient lazily constructs an isolated HTTP client so construction stays
// IO-free and a ca_file is read only when Check or Notify runs.
func (n *Notifier) httpClient() (*http.Client, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.client != nil {
		return n.client, nil
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if n.cfg.CAFile != "" {
		pem, err := os.ReadFile(n.cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read ca_file %s: %w", n.cfg.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("ca_file %s holds no certificate", n.cfg.CAFile)
		}
		tr.TLSClientConfig = &tls.Config{
			RootCAs:    pool,
			MinVersion: tls.VersionTLS12,
		}
	}
	n.client = &http.Client{
		Transport: tr,
		Timeout:   n.cfg.Timeout.Std(),
		// A receiver answering 3xx is a misconfigured endpoint: the body is not
		// re-posted to wherever a Location header points. ErrUseLastResponse
		// hands the 3xx back as an ordinary response so status classification runs.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return n.client, nil
}

// classifyTransportError maps a transport failure to a safe phrase without
// echoing net/http's text, URL, or hostname, which may carry credentials.
func classifyTransportError(event string, err error) error {
	var certErr *tls.CertificateVerificationError
	if errors.As(err, &certErr) {
		return pluginerrors.Permanent(fmt.Errorf("posting %s: TLS certificate verification failed", event))
	}
	var nerr net.Error
	if errors.As(err, &nerr) && nerr.Timeout() {
		return pluginerrors.Transient(fmt.Errorf("posting %s: timed out", event))
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return pluginerrors.Transient(fmt.Errorf("posting %s: DNS lookup failed", event))
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return pluginerrors.Transient(fmt.Errorf("posting %s: connection refused", event))
	}
	return pluginerrors.Transient(fmt.Errorf("posting %s: the receiver did not answer", event))
}

// AttemptTimeout is the notifier's one-attempt bound: the configured timeout
// covers the whole request, response body included, so it is what the run's
// retry loop budgets a call at.
func (n *Notifier) AttemptTimeout() time.Duration { return n.cfg.Timeout.Std() }

var _ notifier.Bounded = (*Notifier)(nil)

var _ instances.Checker = (*Notifier)(nil)

// Check is the instance's preflight. With endpoint templates on it renders the
// url and every header value once, so a missing, oversized or unreadable secret
// file fails this instance before the first event instead of costing the night
// silently; a literal endpoint does no I/O here, exactly as before. Every
// failure here is the deployment's — a secret file that is missing, unreadable,
// oversized or not absolute, and a template that cannot render its data — so it
// is permanent: a retry reads the same file again, and the retry ladder is for
// the network.
func (n *Notifier) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if n.cfg.CAFile != "" {
		if _, err := n.httpClient(); err != nil {
			return pluginerrors.Permanent(err)
		}
	}
	if n.endpoint == nil {
		return nil
	}
	if _, _, err := n.endpointFields(); err != nil {
		return pluginerrors.Permanent(err)
	}
	return nil
}

// endpointFields is the endpoint one delivery uses: the literal config when
// templating is off, the rendered url and headers when it is on. Rendering per
// call is what makes a rotated secret visible without rebuilding the notifier.
func (n *Notifier) endpointFields() (string, map[string]string, error) {
	if n.endpoint == nil {
		return n.cfg.URL, n.cfg.Headers, nil
	}
	epURL, err := n.endpoint.renderURL()
	if err != nil {
		return "", nil, err
	}
	headers, err := n.endpoint.renderHeaders()
	if err != nil {
		return "", nil, err
	}
	return epURL, headers, nil
}

// Close releases idle connections. It is idempotent and safe after a failed New.
func (n *Notifier) Close() error {
	n.mu.Lock()
	c := n.client
	n.mu.Unlock()
	if c != nil {
		c.CloseIdleConnections()
	}
	return nil
}

// Notify renders the message of one event and the body built from it, and posts
// it once. An event with no entry in `events` is not subscribed: it is skipped
// and returns notifier.ErrSkipped, which the run counts as neither a failure
// nor a delivery. Errors are classified for execution's retry loop: 429 and
// every 5xx are transient; any other unexpected status, an unrenderable message
// and a body its format refuses are permanent.
func (n *Notifier) Notify(ctx context.Context, ev model.Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	event, subscribed := n.events[ev.Name]
	if !subscribed {
		n.log.Debug("event is not subscribed by this notifier", "event", ev.Name)
		return notifier.ErrSkipped()
	}
	// The endpoint is rendered per delivery, so a secret rotated between two
	// events is picked up; a render that cannot read its file is the deployment,
	// and the error names the file, never a byte of what it holds.
	epURL, headers, err := n.endpointFields()
	if err != nil {
		return pluginerrors.Permanent(fmt.Errorf("events/%s: %w", ev.Name, err))
	}
	client, err := n.httpClient()
	if err != nil {
		return pluginerrors.Permanent(fmt.Errorf("events/%s: %w", ev.Name, err))
	}
	// ONE cleaned copy, passed to both templates. Cleaning inside render alone
	// left the payload's `.Event` unclean, so a payload that serializes the
	// event — `event: {{ json .Event }}` — carried a byte the body's YAML
	// document cannot hold and the whole notification failed permanently.
	ev = cleanEvent(ev)
	var reqBody io.Reader = http.NoBody
	var hasBody bool
	if n.cfg.Method != http.MethodGet {
		msg, err := event.render(ev)
		if err != nil {
			return pluginerrors.Permanent(err)
		}
		body, err := n.cfg.body(msg, ev)
		if err != nil {
			return pluginerrors.Permanent(fmt.Errorf("events/%s: %w", ev.Name, err))
		}
		reqBody = bytes.NewReader(body)
		hasBody = true
	}
	req, err := http.NewRequestWithContext(ctx, n.cfg.Method, epURL, reqBody)
	if err != nil {
		// The cause is net/http's own text, and its *url.Error spells out the
		// endpoint — a credential in the path or query for the receivers this
		// plugin exists for. The delivery error carries the stage and the
		// event, never a cause.
		return pluginerrors.Permanent(fmt.Errorf("building the %s request: the configured endpoint cannot be used", ev.Name))
	}
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	if hasBody && n.cfg.BodyFormat == formatYAML && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return classifyTransportError(ev.Name, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if _, err := io.Copy(io.Discard, io.LimitReader(resp.Body, n.cfg.MaxResponseBytes.Int64())); err != nil {
		// A malformed header, a broken trailer or a truncated body is net/http's
		// text too, and it can carry the request URI back. Never echoed.
		return readFailure(ctx, ev.Name)
	}
	if n.accepted[resp.StatusCode] {
		n.log.Debug("event delivered", "event", ev.Name, "status", resp.StatusCode)
		return nil
	}
	err = fmt.Errorf("posted %s: HTTP %d", ev.Name, resp.StatusCode)
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		if d := pluginerrors.ParseRetryAfter(resp.Header.Get("Retry-After")); d > 0 {
			return pluginerrors.RetryAfter(err, d)
		}
		return pluginerrors.Transient(err)
	}
	return pluginerrors.Permanent(err)
}

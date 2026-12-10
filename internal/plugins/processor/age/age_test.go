package age_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"encoding/json/jsontext"
	json "encoding/json/v2"

	agecrypto "filippo.io/age"
	"github.com/vi-latyshev/go-cluster-backup/internal/loader"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances/plugintest"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/processor"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/processor/age"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/processor/processortest"
)

// testRecipient is the canonical post-quantum public key from age's own
// hybrid.txt testdata: the parser takes it, and no test decrypts to it.
const testRecipient = "age1pq1044e3hfmq2tltgck54m0gnpv8rfrwkdxjgl38psnwg8zfyv4uqdu63kk0u94ztt0q35k9dzuwgv405kxq6due2sre2kfsjftf7k2vz2mdpetku9pufy9d6ny6k5ss0cghpxdxrux0yd5xy40f8fu8ch9xn2rczyek2pqetqk0l9fqj0e3hfhkyfmcf9j6cpe5mf5stt9cymfq3xm276x4sramhn8srr42g78q9rkmqesevy33p4kdhkuggl99x9zx7j05uflx3s8q558xeaq9q9ctxqx52rzg6yffwykxngvxf7g3n83ddawagq2lnk59kcnexm54jrsmkjk9nemlge9v6p7fxu5z6yvq3ghpet8ww2c3h9fylvjx6j9njwz744376ap5r3xcpzh7qlk0kq3gknzfqhmxmjqypf6xz6geffdmy25apzsfr4ce0x825njkf62mgzx0x9n3zt0490u4dnt4468zse4zvd9sv0ycx2u2wsseuy4yymrg0nmfuxcwq9q0jykq7g5f59vunf95vnmcw336ksrh43fgapsd40u4227ymx56xtudtrte39twnq6fdfdj4p9pgx7pcqdk953za76fqcnvatx2cmywurag7ky4y8ecq5lvf25rydhxg6gmcn6vf78vtsqw79hp3mzv2u4v4jzn0nk50kl4gpv7k60cgz79c6k30jzy8dyetqtwg04tguxkv2p4hqj02yvsz2szaqdn9flu24rhth3v0t33023nwy27gt0x32eqpa5tpz6ygz3yzcsa3w889drpynzd5hlywuk9dwgafuax7upfnnxch4znrx4vactasg32u7vl886pxfswskk7wjgqkggrewtnaecfusl3nmg0xxh8e5nl5eft0xqwj5rk9ajn2j6yxehhgg5k6kpw5pk382hxmpu8wcd3rqx6m8905c7f8v0x2z9gyduxtqp2fdy9w2z4g2rrgu4d5cqes5tnwag007h2f326s3j9p6970xyd73rv5awx27zzezrax467c6vuye62ha88pzhw9xytjpezw3vg3l6x4k9rxwm9f6lwj6j7r9makg59rhgt0355s3jx9vw3raz5qdk5cnpny56q5h3dyd75suskuz63wmmfp9333tx4ry38vnh7jxy0j0cka99y7v2dmyjldjy0mqjetcefsmmg3pw0h9ll0rtskpmxz2cs8vmx6lu4v5rjtzpzgaqt46cwvnmhy5e3ye0tv6sre342lwg0tfd0yjkfz2haqc3hprpqf5ce8c9lx076dnk5cukn3tu38jgprrxt9sk9nqzt8grvkc4qzlg8jjf638v07ej9cf4eu48kphrgyjy83qm822xq8v9k22zwa7txr439x74j2f9ay7frkwtfdwn02enyx8stjpr4wgg25n5tj7uxyx0dqt3hnrqf7dcgt9fqnkjgemjfzyck6pawewptcayxm49sq3477f4cvm2p8fmg27rcmwm5l2vmzvdmymvkrr3aywu04y3zlhs7awu3r9u9lseheqpffvm2xf8y6w2qaj9g22pcu0sdsnqseusrxq9awru5lyqxnzftlslgpe3njegxkze98rveswp3u0xgx69wkg38vgp4k55lwwgv5l7ccv503mh9q23nud4xtm499xq276u40rxyrzaqfyuz2f3v5qr2vq00xs4g3ruynmq0c6nprvjcwqc5zrdn4cnzeeuwumjvqfjdpxr739n4cqcwytc8pjmfcj2qs3l2a8p5fzq7nvtng2jvvklx0x5ypnlkeuegsm587f6d4dkwel2es0lwwt88y2jdg8enjyph02tnjyndlx34h52fngjk96ggtu6vcxqkreqcxs4gwa8ww40t0kzlxfzyfhtjmfdm5fcrr5pt2xm4yslfynr0h9wkranhyadxf33kjn9xpg2fq5hnlq0"

func testRegistry(t *testing.T) *instances.Registry {
	t.Helper()
	lr := loader.New()
	r := instances.NewRegistry()
	if err := loader.Add(lr, age.Spec, func(lr *loader.Registry) error {
		return age.Apply(lr, r)
	}); err != nil {
		t.Fatal(err)
	}
	return r
}

// writeIdentities writes one secret-key file and returns its path.
func writeIdentities(t *testing.T, identities ...*agecrypto.HybridIdentity) string {
	t.Helper()
	var b strings.Builder
	for _, id := range identities {
		b.WriteString(id.String())
		b.WriteString("\n")
	}
	path := filepath.Join(t.TempDir(), "identity.txt")
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// legacyIdentity mints a pre-quantum X25519 identity at run time, so no
// private-key-shaped literal lives in the repository. A pre-3.0.0 binary wrote
// its identity file this way, and this package promises those backups stay
// restorable.
func legacyIdentity(t *testing.T) *agecrypto.X25519Identity {
	t.Helper()
	scalar := make([]byte, 32)
	if _, err := rand.Read(scalar); err != nil {
		t.Fatal(err)
	}
	identity, err := agecrypto.ParseX25519Identity(bech32Encode("AGE-SECRET-KEY-", scalar))
	if err != nil {
		t.Fatal(err)
	}
	return identity
}

// bech32Encode is the encoder age uses for its key encodings, reproduced so
// the test can build a legacy key dynamically.
func bech32Encode(hrp string, data []byte) string {
	const charset = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"
	var values []byte
	var acc uint32
	var bits uint
	for _, b := range data {
		acc = acc<<8 | uint32(b)
		bits += 8
		for bits >= 5 {
			bits -= 5
			values = append(values, byte(acc>>bits)&31)
		}
	}
	if bits != 0 {
		values = append(values, byte(acc<<(5-bits))&31)
	}
	hrp = strings.ToLower(hrp)
	var expanded []byte
	for _, c := range []byte(hrp) {
		expanded = append(expanded, c>>5)
	}
	expanded = append(expanded, 0)
	for _, c := range []byte(hrp) {
		expanded = append(expanded, c&31)
	}
	mod := bech32Polymod(slices.Concat(expanded, values, make([]byte, 6))) ^ 1
	var b strings.Builder
	b.WriteString(hrp)
	b.WriteByte('1')
	for _, v := range values {
		b.WriteByte(charset[v])
	}
	for i := 5; i >= 0; i-- {
		b.WriteByte(charset[(mod>>uint(5*i))&31])
	}
	return strings.ToUpper(b.String())
}

func bech32Polymod(values []byte) uint32 {
	generators := [...]uint32{0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3}
	chk := uint32(1)
	for _, v := range values {
		top := chk >> 25
		chk = (chk&0x1ffffff)<<5 ^ uint32(v)
		for i, g := range generators {
			if top>>uint(i)&1 == 1 {
				chk ^= g
			}
		}
	}
	return chk
}

func build(t *testing.T, recipients []string, identityFile string) processor.Processor {
	t.Helper()
	cfg := map[string]any{"recipients": recipients, "identities": []map[string]string{}}
	if identityFile != "" {
		cfg["identities"] = []map[string]string{{"file": identityFile}}
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	p, err := instances.Build(context.Background(), testRegistry(t), processor.Kind, "age", raw,
		instances.Deps{Instance: "age", Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestGeneralConformance(t *testing.T) {
	plugintest.CheckSpec(t, testRegistry(t))
}

// TestProcessorConformance builds the fixture from the plugin's own example
// with one substitution: the example's identity path is an absolute path of a
// mounted secret, and a test cannot mount one, so the identity file the
// example names is written to a temp directory and pointed at instead. Every
// other value is the example's.
func TestProcessorConformance(t *testing.T) {
	processortest.Run(t, func(t *testing.T) processortest.Fixture {
		identity, err := agecrypto.GenerateHybridIdentity()
		if err != nil {
			t.Fatal(err)
		}
		return processortest.Fixture{
			Proc:  build(t, []string{identity.Recipient().String()}, writeIdentities(t, identity)),
			Plain: []byte("the control-plane snapshot's plaintext, as a fixture"),
		}
	})
}

func TestSealsAndExt(t *testing.T) {
	traits, err := build(t, []string{testRecipient}, "").Describe(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !traits.Seals {
		t.Error("Describe does not declare Seals: the secret-artifact rule depends on it")
	}
	if traits.Ext != ".age" {
		t.Errorf("Ext is %q, want .age", traits.Ext)
	}
}

// TestEncodeOnlyRefusesDecode is the CronJob's configuration: recipients, no
// identity, so the running backup can seal and cannot open.
func TestEncodeOnlyRefusesDecode(t *testing.T) {
	p := build(t, []string{testRecipient}, "")
	ctx := context.Background()
	var sealed bytes.Buffer
	if err := p.Encode(ctx, &sealed, strings.NewReader("secret payload")); err != nil {
		t.Fatalf("Encode: %v", err)
	}
	err := p.Decode(ctx, &bytes.Buffer{}, bytes.NewReader(sealed.Bytes()))
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("Decode on an instance without identities returned %v, want errors.ErrUnsupported", err)
	}
}

// TestDecodeOnlyRefusesEncode is the restore-side configuration.
func TestDecodeOnlyRefusesEncode(t *testing.T) {
	identity, err := agecrypto.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	p := build(t, nil, writeIdentities(t, identity))
	if err := p.Encode(context.Background(), &bytes.Buffer{}, strings.NewReader("x")); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("Encode on an instance without recipients returned %v, want errors.ErrUnsupported", err)
	}
}

func TestRoundTrip(t *testing.T) {
	identity, err := agecrypto.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	plain := []byte("datastore bytes, token bytes, and nothing else")
	sealer := build(t, []string{identity.Recipient().String()}, writeIdentities(t, identity))
	ctx := context.Background()
	var sealed bytes.Buffer
	if err := sealer.Encode(ctx, &sealed, bytes.NewReader(plain)); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(sealed.Bytes(), plain) {
		t.Fatal("the ciphertext contains the plaintext")
	}
	var back bytes.Buffer
	if err := sealer.Decode(ctx, &back, bytes.NewReader(sealed.Bytes())); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(back.Bytes(), plain) {
		t.Fatalf("round trip returned %q, want %q", back.String(), plain)
	}
}

// TestDecodeLegacyX25519Backup is the pre-3.0.0 restore path promised in
// docs/configuration.md: a backup sealed to an age1 recipient stays readable
// from its AGE-SECRET-KEY-1 identity file. It is decode-only: the processor now
// seals to post-quantum recipients and never produces this format itself.
func TestDecodeLegacyX25519Backup(t *testing.T) {
	identity := legacyIdentity(t)
	ctx := context.Background()
	plain := []byte("a control-plane snapshot sealed by a pre-3.0.0 binary")

	// Seal exactly as an old binary did: directly with age to the X25519
	// recipient, bypassing the processor's post-quantum encode path.
	var sealed bytes.Buffer
	w, err := agecrypto.Encrypt(&sealed, identity.Recipient())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(plain); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "identity.txt")
	if err := os.WriteFile(path, []byte(identity.String()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p := build(t, nil, path)
	if err := p.(processor.DecodeChecker).CheckDecode(ctx); err != nil {
		t.Fatalf("CheckDecode on a legacy X25519 identity: %v", err)
	}
	var back bytes.Buffer
	if err := p.Decode(ctx, &back, bytes.NewReader(sealed.Bytes())); err != nil {
		t.Fatalf("Decode of a legacy X25519 backup: %v", err)
	}
	if !bytes.Equal(back.Bytes(), plain) {
		t.Fatalf("legacy round trip returned %q, want %q", back.String(), plain)
	}
}

func TestWrongIdentityIsPermanent(t *testing.T) {
	other, err := agecrypto.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var sealed bytes.Buffer
	if err := build(t, []string{testRecipient}, "").Encode(ctx, &sealed, strings.NewReader("payload")); err != nil {
		t.Fatal(err)
	}
	err = build(t, nil, writeIdentities(t, other)).Decode(ctx, &bytes.Buffer{}, bytes.NewReader(sealed.Bytes()))
	if err == nil {
		t.Fatal("Decode with the wrong identity succeeded")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassPermanent {
		t.Errorf("wrong identity is %q, want permanent: another attempt with the same key cannot succeed", class)
	}
	// The failure must not leak key material.
	if strings.Contains(err.Error(), other.String()) || strings.Contains(err.Error(), testRecipient) {
		t.Errorf("the error names key material: %v", err)
	}
}

func TestTruncatedCiphertext(t *testing.T) {
	identity, err := agecrypto.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sealer := build(t, []string{identity.Recipient().String()}, writeIdentities(t, identity))
	var sealed bytes.Buffer
	if err := sealer.Encode(ctx, &sealed, strings.NewReader(strings.Repeat("payload ", 1000))); err != nil {
		t.Fatal(err)
	}
	truncated := sealed.Bytes()[:sealed.Len()-20]
	err = sealer.Decode(ctx, &bytes.Buffer{}, bytes.NewReader(truncated))
	if err == nil {
		t.Fatal("Decode accepted a truncated ciphertext")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassPermanent {
		t.Errorf("truncated ciphertext is %q, want permanent: the same bytes cannot decode on a retry", class)
	}
}

// TestIdentityErrorOmitsKeyMaterial pins age's own property, which this
// package relies on: a malformed identity file is reported without the line
// that failed to parse. The preflight is where that error must surface.
func TestIdentityErrorOmitsKeyMaterial(t *testing.T) {
	const secret = "AGE-SECRET-KEY-PQ-1THISISNOTAVALIDKEYBUTLOOKSLIKEONEWITHMATERIAL"
	path := filepath.Join(t.TempDir(), "identity.txt")
	if err := os.WriteFile(path, []byte(secret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	raw := jsontext.Value(`{"recipients": ["` + testRecipient + `"], "identities": [{"file": "` + path + `"}]}`)
	p, err := instances.Build(context.Background(), testRegistry(t), processor.Kind, "age", raw,
		instances.Deps{Instance: "age", Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatalf("construction must not touch the filesystem, so it may not fail here: %v", err)
	}
	checker, ok := p.(processor.DecodeChecker)
	if !ok {
		t.Fatal("the age processor does not implement processor.DecodeChecker, so a bad identity file would only surface mid-restore")
	}
	err = checker.CheckDecode(context.Background())
	if err == nil {
		t.Fatal("a malformed identity file passed the preflight")
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("the error echoes private key material: %v", err)
	}
	if !strings.Contains(err.Error(), path) {
		t.Errorf("the error does not name the identity file, so it cannot be fixed: %v", err)
	}
}

func TestMissingIdentityFile(t *testing.T) {
	raw := jsontext.Value(`{"recipients": [], "identities": [{"file": "/nonexistent/identity.txt"}]}`)
	p, err := instances.Build(context.Background(), testRegistry(t), processor.Kind, "age", raw,
		instances.Deps{Instance: "age", Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	err = p.(processor.DecodeChecker).CheckDecode(context.Background())
	if err == nil {
		t.Fatal("a missing identity file passed the restore-side check")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassPermanent {
		t.Errorf("missing identity file is %q, want permanent", class)
	}
	// And a decode attempted without a preflight fails just as loudly.
	if err := p.Decode(context.Background(), &bytes.Buffer{}, strings.NewReader("x")); err == nil {
		t.Fatal("Decode with a missing identity file succeeded")
	}
}

func TestConfigValidation(t *testing.T) {
	r := testRegistry(t)
	cases := map[string]string{
		"neither direction": `{"recipients": [], "identities": []}`,
		"bad recipient":     `{"recipients": ["not-a-key"], "identities": []}`,
		"empty recipient":   `{"recipients": [""], "identities": []}`,
		"empty identity":    `{"recipients": [], "identities": [{"file": ""}]}`,
		// A pre-1.4 X25519 key parses as a recipient nowhere but the legacy
		// parser, so the deployment must move to an age1pq1 key.
		"legacy x25519 recipient": `{"recipients": ["age1ql3z7hjy54pw3hyww5ayyfg7zqgvc7w3j2elw8zmrj2kg5sfn9aqmcac8p"], "identities": []}`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			if err := r.Check("processor", "age", jsontext.Value(raw)); err == nil {
				t.Fatal("config was accepted")
			}
		})
	}
}

// TestBuildRefusesAMalformedRecipient: a public key that does not parse is
// refused before the processor exists, so `validate` never has to build one to
// report it.
func TestBuildRefusesAMalformedRecipient(t *testing.T) {
	_, err := instances.Build(context.Background(), testRegistry(t), processor.Kind, "age",
		jsontext.Value(`{"recipients": ["not-a-key"], "identities": []}`),
		instances.Deps{Instance: "age", Log: slog.New(slog.DiscardHandler)})
	if err == nil {
		t.Fatal("a malformed recipient was accepted")
	}
	if !strings.Contains(err.Error(), "recipients/0") {
		t.Errorf("the error does not name the offending index: %v", err)
	}
}

// TestRecipientErrorOmitsKeyMaterial: age's parser quotes the string it
// rejects, so a private key pasted into recipients must not reach the check or
// construction error.
func TestRecipientErrorOmitsKeyMaterial(t *testing.T) {
	const secret = "AGE-SECRET-KEY-PQ-1THISISNOTAVALIDKEYBUTLOOKSLIKEONEWITHMATERIAL"
	raw := jsontext.Value(`{"recipients": ["` + secret + `"], "identities": []}`)
	r := testRegistry(t)
	err := r.Check("processor", "age", raw)
	if err == nil {
		t.Fatal("a private key pasted as a recipient passed the check")
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("the check echoes private key material: %v", err)
	}
	_, err = instances.Build(context.Background(), r, processor.Kind, "age", raw,
		instances.Deps{Instance: "age", Log: slog.New(slog.DiscardHandler)})
	if err == nil {
		t.Fatal("a private key pasted as a recipient was accepted")
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("construction echoes private key material: %v", err)
	}
}

// TestBuildReturnsOnCancelledContext: construction owes a cancelled context the
// same prompt return as every other call.
func TestBuildReturnsOnCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := instances.Build(ctx, testRegistry(t), processor.Kind, "age",
		jsontext.Value(`{"recipients": ["`+testRecipient+`"], "identities": []}`),
		instances.Deps{Instance: "age", Log: slog.New(slog.DiscardHandler)})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Build with a cancelled context returned %v, want context.Canceled", err)
	}
}

// TestCheckEncode: the encode-side preflight refuses an instance that holds no
// recipient — a configuration fault the run must not discover one artifact at a
// time.
func TestCheckEncode(t *testing.T) {
	identity, err := agecrypto.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sealer := build(t, []string{identity.Recipient().String()}, "").(processor.EncodeChecker)
	if err := sealer.CheckEncode(ctx); err != nil {
		t.Fatalf("CheckEncode on a sealing instance: %v", err)
	}
	err = build(t, nil, writeIdentities(t, identity)).(processor.EncodeChecker).CheckEncode(ctx)
	if err == nil {
		t.Fatal("CheckEncode passed an instance with no recipients")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassPermanent {
		t.Errorf("no recipients is %q, want permanent", class)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := sealer.CheckEncode(cancelled); err == nil {
		t.Fatal("CheckEncode ignored a cancelled context")
	}
}

// TestCheckDecode: the restore-side preflight reads every identity file, and an
// instance with none has nothing to check.
func TestCheckDecode(t *testing.T) {
	identity, err := agecrypto.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	reader := build(t, nil, writeIdentities(t, identity)).(processor.DecodeChecker)
	if err := reader.CheckDecode(ctx); err != nil {
		t.Fatalf("CheckDecode on a readable identity file: %v", err)
	}
	if err := build(t, []string{identity.Recipient().String()}, "").(processor.DecodeChecker).CheckDecode(ctx); err != nil {
		t.Fatalf("CheckDecode with no identities: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := reader.CheckDecode(cancelled); err == nil {
		t.Fatal("CheckDecode ignored a cancelled context")
	}
}

func TestDescribeReturnsOnCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := build(t, []string{testRecipient}, "").Describe(ctx); err == nil {
		t.Fatal("Describe ignored a cancelled context")
	}
}

// cancelAtEnd hands over every byte, then cancels the context and reports the
// cancellation: a copy that reaches the end of its input just as the context
// ends, so the plugin's own check — not its entry guard — is what returns.
type cancelAtEnd struct {
	ctx    context.Context
	cancel context.CancelFunc
	data   []byte
	off    int
}

func (c *cancelAtEnd) Read(p []byte) (int, error) {
	if c.off < len(c.data) {
		n := copy(p, c.data[c.off:])
		c.off += n
		return n, nil
	}
	c.cancel()
	return 0, c.ctx.Err()
}

func TestEncodeReturnsOnCancellationMidStream(t *testing.T) {
	p := build(t, []string{testRecipient}, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := &cancelAtEnd{ctx: ctx, cancel: cancel, data: bytes.Repeat([]byte("payload "), 100_000)}
	if err := p.Encode(ctx, io.Discard, src); !errors.Is(err, context.Canceled) {
		t.Fatalf("Encode cancelled mid-stream returned %v, want context.Canceled", err)
	}
}

func TestDecodeReturnsOnCancellationMidStream(t *testing.T) {
	identity, err := agecrypto.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	p := build(t, []string{identity.Recipient().String()}, writeIdentities(t, identity))
	var sealed bytes.Buffer
	if err := p.Encode(context.Background(), &sealed, bytes.NewReader(bytes.Repeat([]byte("payload "), 100_000))); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := &cancelAtEnd{ctx: ctx, cancel: cancel, data: sealed.Bytes()}
	if err := p.Decode(ctx, io.Discard, src); !errors.Is(err, context.Canceled) {
		t.Fatalf("Decode cancelled mid-stream returned %v, want context.Canceled", err)
	}
}

// failAfter accepts writes while the cumulative count stays within limit, then
// refuses: a destination that dies on the final flush.
type failAfter struct {
	limit   int
	written int
}

func (w *failAfter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.limit {
		return 0, errors.New("destination refused the write")
	}
	w.written += len(p)
	return len(p), nil
}

// TestEncodeCloseErrorIsPermanent: Close writes the authentication tag, so a
// destination that refuses only that last write must fail the encode — a
// truncated ciphertext no identity can open must never read as success.
func TestEncodeCloseErrorIsPermanent(t *testing.T) {
	p := build(t, []string{testRecipient}, "")
	plain := []byte("payload payload payload")
	var full bytes.Buffer
	if err := p.Encode(context.Background(), &full, bytes.NewReader(plain)); err != nil {
		t.Fatal(err)
	}
	w := &failAfter{limit: full.Len() - 1}
	err := p.Encode(context.Background(), w, bytes.NewReader(plain))
	if err == nil {
		t.Fatal("Encode reported success although the destination refused the final write")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassPermanent {
		t.Errorf("a failing destination is %q, want permanent", class)
	}
}

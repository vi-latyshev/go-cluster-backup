package extcmd_test

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/extcmd"
)

func TestBoundedBufferKeepsTheLimit(t *testing.T) {
	b := extcmd.NewBoundedBuffer()
	chunk := strings.Repeat("x", 8<<10)
	for range 4 {
		if _, err := b.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(b.String()); got > 16<<10 {
		t.Fatalf("buffer kept %d bytes, want at most %d", got, 16<<10)
	}
	if b.String() == "" {
		t.Fatal("buffer dropped everything")
	}
}

func TestReplaceEnvReplacesInsteadOfShadowing(t *testing.T) {
	env := []string{"PATH=/bin", "PGPASSWORD=old", "OTHER=1"}
	got := extcmd.ReplaceEnv(env, "PGPASSWORD=new")
	joined := strings.Join(got, " ")
	if strings.Contains(joined, "old") {
		t.Fatalf("the inherited value survived: %v", got)
	}
	if !strings.Contains(joined, "PGPASSWORD=new") || !strings.Contains(joined, "OTHER=1") {
		t.Fatalf("env = %v", got)
	}
	// exec reads an environment literally: without the replacement the first
	// match would win, so the count matters, not just the presence.
	if n := strings.Count(joined, "PGPASSWORD="); n != 1 {
		t.Fatalf("%d PGPASSWORD entries, want exactly one", n)
	}
}

func TestClassifyExit(t *testing.T) {
	permanent := regexp.MustCompile(`refused`)
	transient := regexp.MustCompile(`timeout`)
	fail := errors.New("exit status 1")
	if class, _ := pluginerrors.ClassOf(extcmd.ClassifyExit("bin", fail, "connection refused", permanent, transient)); class != pluginerrors.ClassPermanent {
		t.Fatalf("class = %q, want permanent", class)
	}
	if class, _ := pluginerrors.ClassOf(extcmd.ClassifyExit("bin", fail, "i/o timeout", permanent, transient)); class != pluginerrors.ClassTransient {
		t.Fatalf("class = %q, want transient", class)
	}
	if class, _ := pluginerrors.ClassOf(extcmd.ClassifyExit("bin", fail, "something else", permanent, transient)); class != "" {
		t.Fatalf("class = %q, want unclassified", class)
	}
	if msg := extcmd.ClassifyExit("pg_dump", fail, "boom", permanent, transient).Error(); !strings.Contains(msg, "pg_dump failed: boom") {
		t.Fatalf("message = %q", msg)
	}
}

func TestOutputReturnsStdoutAndClassifies(t *testing.T) {
	plain := regexp.MustCompile(`never`)
	out, err := extcmd.Output(context.Background(), exec.Command("sh", "-c", "echo hello"), classifyPlain(plain))
	if err != nil || strings.TrimSpace(out) != "hello" {
		t.Fatalf("Output = %q, %v", out, err)
	}
	_, err = extcmd.Output(context.Background(), exec.Command("sh", "-c", "echo bad >&2; exit 3"), classifyPlain(plain))
	if err == nil || !strings.Contains(err.Error(), "bad") {
		t.Fatalf("a failed command reported %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// The command itself is context-bound by its caller; a cancelled context
	// is reported as ctx.Err() rather than as the killed process's failure.
	if _, err := extcmd.Output(ctx, exec.CommandContext(ctx, "sh", "-c", "echo x"), classifyPlain(plain)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled context = %v, want context.Canceled", err)
	}
}

func classifyPlain(permanent *regexp.Regexp) func(bin string, err error, detail string) error {
	return func(bin string, err error, detail string) error {
		return extcmd.ClassifyExit(bin, err, detail, permanent, regexp.MustCompile(`never`))
	}
}

func TestRunMergesStreamsAndHonoursTimeout(t *testing.T) {
	out, err := extcmd.Run(context.Background(), time.Minute, "/bin/sh", nil, "-c", "echo one; echo two >&2")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "one") || !strings.Contains(out, "two") {
		t.Fatalf("merged output = %q", out)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := extcmd.Run(ctx, time.Minute, "/bin/sh", nil, "-c", "echo x"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled run = %v, want context.Canceled", err)
	}
}

func TestRunTimeoutIsTransient(t *testing.T) {
	_, err := extcmd.Run(context.Background(), 20*time.Millisecond, "/bin/sleep", nil, "10")
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassTransient {
		t.Fatalf("timed out run = %v (class %q), want transient", err, class)
	}
}

func TestWaitTCP(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	host, port, _ := net.SplitHostPort(l.Addr().String())
	if err := extcmd.WaitTCP(context.Background(), host, port, 2, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := extcmd.WaitTCP(context.Background(), "127.0.0.1", "1", 2, 10*time.Millisecond); err == nil {
		t.Fatal("an unreachable address was accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := extcmd.WaitTCP(ctx, "127.0.0.1", "1", 5, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled wait = %v, want context.Canceled", err)
	}
}

func TestClassifierBindsThePatterns(t *testing.T) {
	classify := extcmd.Classifier(regexp.MustCompile(`refused`), regexp.MustCompile(`timeout`))
	fail := errors.New("exit status 1")
	if class, _ := pluginerrors.ClassOf(classify("psql", fail, "connection refused")); class != pluginerrors.ClassPermanent {
		t.Fatalf("class = %q, want permanent", class)
	}
	if class, _ := pluginerrors.ClassOf(classify("psql", fail, "i/o timeout")); class != pluginerrors.ClassTransient {
		t.Fatalf("class = %q, want transient", class)
	}
}

func TestFindBinaryNamesWhatItLookedFor(t *testing.T) {
	path, err := extcmd.FindBinary("sh")
	if err != nil {
		t.Fatalf("FindBinary(sh) = %v", err)
	}
	if !filepath.IsAbs(path) {
		t.Fatalf("FindBinary returned %q, want an absolute path", path)
	}
	_, err = extcmd.FindBinary("go-cluster-backup-no-such-binary")
	if err == nil {
		t.Fatal("a missing binary was accepted")
	}
	if !strings.Contains(err.Error(), "go-cluster-backup-no-such-binary") {
		t.Fatalf("error does not name the binary: %v", err)
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassPermanent {
		t.Fatalf("class = %q, want permanent", class)
	}
}

// TestWaitTCPReturnsOnCancellationDuringTheWait: a cancelled context interrupts
// the wait between attempts, not only before the first dial — an operator's
// interrupt must not wait out the remaining attempts.
func TestWaitTCPReturnsOnCancellationDuringTheWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	if err := extcmd.WaitTCP(ctx, "127.0.0.1", "1", 50, 200*time.Millisecond); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled wait = %v, want context.Canceled", err)
	}
}

func TestWaitTCPNoTrailingSleep(t *testing.T) {
	start := time.Now()
	err := extcmd.WaitTCP(context.Background(), "127.0.0.1", "1", 1, 5*time.Second)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("an unreachable address was accepted")
	}
	if elapsed >= time.Second {
		t.Fatalf("WaitTCP slept after final attempt: took %s, want < 1s", elapsed)
	}
}

func TestReadPasswordTrimsTheTrailingNewline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(path, []byte("secret-value\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := extcmd.ReadPassword(path)
	if err != nil || got != "secret-value" {
		t.Fatalf("ReadPassword = %q, %v", got, err)
	}
	if _, err := extcmd.ReadPassword(filepath.Join(t.TempDir(), "gone")); err == nil {
		t.Fatal("a missing password file was accepted")
	}
}

// TestReadSecretFileBoundsAndTrims: the endpoint reader is the password reader
// plus a byte ceiling — the same CR/LF trim, a file of exactly the limit read
// whole, one byte more refused, and an error that names the file without ever
// quoting what it holds.
func TestReadSecretFileBoundsAndTrims(t *testing.T) {
	dir := t.TempDir()
	atLimit := filepath.Join(dir, "at-limit")
	if err := os.WriteFile(atLimit, []byte("token\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := extcmd.ReadSecretFile(atLimit, 7)
	if err != nil || got != "token" {
		t.Fatalf("ReadSecretFile = %q, %v; want the value with the trailing CR/LF trimmed", got, err)
	}
	over := filepath.Join(dir, "over")
	if err := os.WriteFile(over, []byte("TOKEN-SENTINEL"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := extcmd.ReadSecretFile(over, 5); err == nil {
		t.Fatal("a file above the limit was accepted")
	} else if !strings.Contains(err.Error(), over) {
		t.Errorf("the refusal does not name the file: %v", err)
	} else if strings.Contains(err.Error(), "TOKEN-SENTINEL") {
		t.Errorf("the refusal quotes the file's bytes: %v", err)
	}
	whole := filepath.Join(dir, "whole")
	if err := os.WriteFile(whole, []byte("whole-value\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := extcmd.ReadSecretFile(whole, 0); err != nil || got != "whole-value" {
		t.Fatalf("a zero limit = %q, %v; want the whole file trimmed", got, err)
	}
	if _, err := extcmd.ReadSecretFile(filepath.Join(dir, "gone"), 4096); err == nil {
		t.Fatal("a missing secret file was accepted")
	}
}

// TestReadSecretFileFollowsAProjectedSecretLink: a projected Secret mounts each
// key as a symlink into the volume, and the reader must take the file it names.
func TestReadSecretFileFollowsAProjectedSecretLink(t *testing.T) {
	dir := t.TempDir()
	real := filepath.Join(dir, "..2026_11_12_04_20_00.01")
	if err := os.WriteFile(real, []byte("projected\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "token")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	got, err := extcmd.ReadSecretFile(link, 4096)
	if err != nil || got != "projected" {
		t.Fatalf("ReadSecretFile through the projected link = %q, %v", got, err)
	}
}

func TestCheckScratchDir(t *testing.T) {
	if err := extcmd.CheckScratchDir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(t.TempDir(), "gone")
	if err := extcmd.CheckScratchDir(missing); err == nil || !strings.Contains(err.Error(), "scratch_dir") {
		t.Fatalf("missing dir = %v", err)
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := extcmd.CheckScratchDir(file); err == nil {
		t.Fatal("a file passed as a scratch dir")
	}
	if os.Getuid() != 0 {
		readOnly := t.TempDir()
		if err := os.Chmod(readOnly, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(readOnly, 0o700) })
		if err := extcmd.CheckScratchDir(readOnly); err == nil || !strings.Contains(err.Error(), "not writable") {
			t.Fatalf("read-only dir = %v", err)
		}
	}
}

package pgclient

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	pluginerrors "github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
)

// TestStreamReportsAPipeItCannotTake: os.Pipe can fail on a host out of
// descriptors, and that is a retry rather than a panic.
func TestStreamReportsAPipeItCannotTake(t *testing.T) {
	orig := stdoutPipe
	stdoutPipe = func(*exec.Cmd) (io.ReadCloser, error) {
		return nil, errors.New("injected pipe failure")
	}
	t.Cleanup(func() { stdoutPipe = orig })

	_, err := (&Conn{}).Stream(context.Background(), exec.Command("true"), io.Discard)
	if err == nil {
		t.Fatal("a command whose stdout pipe could not be taken was started")
	}
	if class, _ := pluginerrors.ClassOf(err); class != pluginerrors.ClassTransient {
		t.Fatalf("class = %q, want transient (%v)", class, err)
	}
}

type failWriter struct{ err error }

func (w failWriter) Write([]byte) (int, error) { return 0, w.err }

// TestStreamInterruptsOnWriteFailure: when dst fails without context
// cancellation, Stream sends SIGINT first and escalates to SIGKILL after
// cancelWaitDelay if the child ignores it.
func TestStreamInterruptsOnWriteFailure(t *testing.T) {
	writeErr := errors.New("injected write failure")

	t.Run("traps SIGINT and exits cleanly", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("STUB_LOG", dir)
		script := `trap ': > "$STUB_LOG/got-int"; exit 0' INT; : > "$STUB_LOG/started"; printf 'x'; while [ ! -e "$STUB_LOG/got-int" ]; do /bin/sleep 0.01; done`
		cmd := exec.Command("/bin/sh", "-c", script)
		done := make(chan error, 1)
		go func() {
			_, err := (&Conn{}).Stream(context.Background(), cmd, failWriter{err: writeErr})
			done <- err
		}()
		waitMarker(t, filepath.Join(dir, "started"))
		select {
		case err := <-done:
			if !errors.Is(err, writeErr) {
				t.Fatalf("Stream = %v, want %v", err, writeErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Stream did not return after SIGINT")
		}
		if _, err := os.Stat(filepath.Join(dir, "got-int")); err != nil {
			t.Fatalf("child did not receive SIGINT: %v", err)
		}
	})

	t.Run("ignores SIGINT and is killed after cancelWaitDelay", func(t *testing.T) {
		orig := cancelWaitDelay
		cancelWaitDelay = 50 * time.Millisecond
		t.Cleanup(func() { cancelWaitDelay = orig })

		dir := t.TempDir()
		t.Setenv("STUB_LOG", dir)
		script := `trap '' INT; : > "$STUB_LOG/started"; printf 'x'; exec /bin/sleep 30`
		cmd := exec.Command("/bin/sh", "-c", script)
		done := make(chan error, 1)
		go func() {
			_, err := (&Conn{}).Stream(context.Background(), cmd, failWriter{err: writeErr})
			done <- err
		}()
		waitMarker(t, filepath.Join(dir, "started"))
		select {
		case err := <-done:
			if !errors.Is(err, writeErr) {
				t.Fatalf("Stream = %v, want %v", err, writeErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Stream did not escalate SIGINT to SIGKILL")
		}
	})
}

func waitMarker(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never appeared", path)
		}
		time.Sleep(time.Millisecond)
	}
}

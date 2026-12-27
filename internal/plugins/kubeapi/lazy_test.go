package kubeapi_test

import (
	"os"
	"sync"
	"testing"

	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/kubeapi"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/kubeapi/kubeapitest"
)

func TestClientClose(t *testing.T) {
	var nilClient *kubeapi.Client
	if err := nilClient.Close(); err != nil {
		t.Fatalf("nil Client.Close() = %v, want nil", err)
	}
	if err := (&kubeapi.Client{}).Close(); err != nil {
		t.Fatalf("zero Client.Close() = %v, want nil", err)
	}
	srv := kubeapitest.New(t)
	c := client(t, srv)
	if err := c.Close(); err != nil {
		t.Fatalf("first live Client.Close() = %v, want nil", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second live Client.Close() = %v, want nil", err)
	}
}

func TestLazyCloseBeforeClient(t *testing.T) {
	l := kubeapi.NewLazy(kubeapi.Options{})
	if err := l.Close(); err != nil {
		t.Fatalf("Close() before Client() = %v, want nil", err)
	}
}

func TestLazyDoesNotCacheErrors(t *testing.T) {
	srv := kubeapitest.New(t)
	opts := srv.Connection(t, testHostEnv, testPortEnv)
	host := os.Getenv(testHostEnv)
	t.Setenv(testHostEnv, "")

	l := kubeapi.NewLazy(opts)
	if c, err := l.Client(); err == nil || c != nil {
		t.Fatalf("Client() with unset host = (%v, %v), want (nil, error)", c, err)
	}

	t.Setenv(testHostEnv, host)
	c, err := l.Client()
	if err != nil {
		t.Fatalf("Client() after restoring host = %v, want nil error", err)
	}
	if c == nil {
		t.Fatal("Client() after restoring host returned nil client")
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close() = %v, want nil", err)
	}
}

func TestLazyConcurrentClientAndDoubleClose(t *testing.T) {
	srv := kubeapitest.New(t)
	opts := srv.Connection(t, testHostEnv, testPortEnv)
	l := kubeapi.NewLazy(opts)

	const goroutines = 16
	clients := make([]*kubeapi.Client, goroutines)
	errs := make([]error, goroutines)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := range goroutines {
		go func(idx int) {
			defer wg.Done()
			<-start
			clients[idx], errs[idx] = l.Client()
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range goroutines {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: Client() error = %v", i, errs[i])
		}
		if clients[i] == nil {
			t.Fatalf("goroutine %d: Client() returned nil", i)
		}
		if clients[i] != clients[0] {
			t.Fatalf("goroutine %d: Client() returned %p, want %p", i, clients[i], clients[0])
		}
	}

	if err := l.Close(); err != nil {
		t.Fatalf("first Lazy.Close() = %v, want nil", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("second Lazy.Close() = %v, want nil", err)
	}
}

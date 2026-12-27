package kubeapi

import "sync"

// Close releases idle connections held by the client. It is safe on a nil
// receiver, a zero Client, and repeated calls.
func (c *Client) Close() error {
	if c != nil && c.http != nil {
		c.http.CloseIdleConnections()
	}
	return nil
}

// Lazy constructs a Client on first use under a mutex and caches only a
// successful result.
type Lazy struct {
	opts   Options
	mu     sync.Mutex
	client *Client
}

// NewLazy returns a Lazy that builds a Client with opts on first demand.
func NewLazy(opts Options) *Lazy {
	return &Lazy{opts: opts}
}

// Client returns the cached Client, calling New(opts) if none is held. Errors
// are never cached so a subsequent call can succeed once the environment or CA
// file is ready.
func (l *Lazy) Client() (*Client, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.client != nil {
		return l.client, nil
	}
	c, err := New(l.opts)
	if err != nil {
		return nil, err
	}
	l.client = c
	return c, nil
}

// Close detaches and closes the cached Client, if any.
func (l *Lazy) Close() error {
	l.mu.Lock()
	c := l.client
	l.client = nil
	l.mu.Unlock()
	return c.Close()
}

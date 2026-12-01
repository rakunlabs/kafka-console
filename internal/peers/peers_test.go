package peers

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rakunlabs/kafka-console/internal/config"
)

func freeUDPPort(t *testing.T) int {
	t.Helper()

	c, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	return c.LocalAddr().(*net.UDPAddr).Port
}

func TestDisabledIsNil(t *testing.T) {
	g, err := New(t.Context(), config.Peers{})
	if err != nil || g != nil {
		t.Fatalf("New(disabled) = %v, %v; want nil, nil", g, err)
	}

	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
}

// A lone instance leads, runs the work until the context ends, and leaves.
func TestLeadRunsUntilCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	g, err := New(ctx, config.Peers{
		Enabled:           true,
		DNSAddr:           "localhost",
		BindAddr:          "127.0.0.1",
		Port:              freeUDPPort(t),
		Replicas:          1,
		HeartbeatInterval: 200 * time.Millisecond,
		HeartbeatTimeout:  time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	var (
		started = make(chan struct{})
		stopped atomic.Bool
	)

	g.Lead(ctx, "work", func(ctx context.Context) {
		close(started)
		<-ctx.Done()
		stopped.Store(true)
	})

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the lone instance did not lead")
	}

	cancel()

	done := make(chan error, 1)
	go func() { done <- g.Close() }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return")
	}

	if !stopped.Load() {
		t.Error("Close returned before the work ended")
	}
}

// A port already in use fails New instead of leaving the instance outside
// the group without saying so.
func TestPortInUseFails(t *testing.T) {
	c, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	_, err = New(t.Context(), config.Peers{
		Enabled:  true,
		DNSAddr:  "localhost",
		BindAddr: "127.0.0.1",
		Port:     c.LocalAddr().(*net.UDPAddr).Port,
	})
	if err == nil {
		t.Fatal("New on a port in use succeeded")
	}
}

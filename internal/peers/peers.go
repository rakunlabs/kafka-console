// Package peers joins console instances with rakunlabs/alan so that work
// which must run once in the deployment, such as reading the Kafka metrics,
// runs on the leader only and moves to another instance when it goes away.
package peers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/rakunlabs/alan"

	"github.com/rakunlabs/kafka-console/internal/config"
)

// retryDelay is how long an instance waits before trying for the
// leadership again after its work ended without the context ending.
const retryDelay = 5 * time.Second

// Group is this instance's membership.
type Group struct {
	alan *alan.Alan
	// stop ends alan's own context.
	stop context.CancelFunc

	// running is the membership itself, leading the work led with Lead;
	// the work ends first so its leadership is released while still in
	// the group.
	running sync.WaitGroup
	leading sync.WaitGroup
}

// New starts the membership when cfg is enabled; it returns nil otherwise.
// It returns once the instance listens, so a port in use fails startup.
func New(ctx context.Context, cfg config.Peers) (*Group, error) {
	if !cfg.Enabled {
		return nil, nil
	}

	ac := alan.Config{
		DNSAddr:           cfg.DNSAddr,
		BindAddr:          cfg.BindAddr,
		Port:              cfg.Port,
		Replicas:          cfg.Replicas,
		HeartbeatInterval: cfg.HeartbeatInterval,
		HeartbeatTimeout:  cfg.HeartbeatTimeout,
		RefreshInterval:   cfg.RefreshInterval,
	}
	if cfg.SecurityKey != "" {
		ac.Security = alan.SecurityConfig{Enabled: true, Key: []byte(cfg.SecurityKey)}
	}

	a, err := alan.New(ac)
	if err != nil {
		return nil, fmt.Errorf("peers; %w", err)
	}

	a.OnPeerJoin(func(addr *net.UDPAddr) { slog.Info("peers: peer joined", "addr", addr.String()) })
	a.OnPeerLeave(func(addr *net.UDPAddr) { slog.Info("peers: peer left", "addr", addr.String()) })

	// alan stops as soon as its context ends. It gets its own, ended by
	// Close, so leadership held under ctx is released while still in the
	// group, and the others take over at once.
	alanCtx, stop := context.WithCancel(context.WithoutCancel(ctx))

	g := &Group{alan: a, stop: stop}

	started := make(chan error, 1)
	g.running.Go(func() {
		err := a.Start(alanCtx)
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("peers: stopped", "error", err)
		}

		started <- err
	})

	select {
	case <-a.Ready():
	case err := <-started:
		stop()

		return nil, fmt.Errorf("peers; %w", err)
	case <-ctx.Done():
		// Ending alan's context stops it however far Start got; Stop
		// alone does nothing before Start marks it running.
		stop()
		_ = a.Stop()
		g.running.Wait()

		return nil, ctx.Err()
	}

	slog.Info("peers: joined", "addr", a.LocalAddr().String(), "dns", cfg.DNSAddr,
		"replicas", cfg.Replicas, "secure", a.IsSecure())

	return g, nil
}

// Lead runs fn while this instance holds the leadership for key, in the
// background until ctx ends. fn's context ends when the leadership is lost
// (the majority is no longer in sight) or ctx ends; the instance then tries
// again.
func (g *Group) Lead(ctx context.Context, key string, fn func(ctx context.Context)) {
	g.leading.Go(func() {
		_ = g.alan.LeaderLoop(ctx, key, retryDelay, func(ctx context.Context) error {
			slog.Info("peers: leading", "work", key)
			fn(ctx)
			slog.Info("peers: stopped leading", "work", key)

			return nil
		})
	})
}

// Close leaves the group, telling the others so the leadership moves at
// once rather than after the heartbeat timeout. The context given to Lead
// must have ended, or Close waits for it.
func (g *Group) Close() error {
	if g == nil {
		return nil
	}

	g.leading.Wait()

	err := g.alan.Stop()
	g.stop()
	g.running.Wait()

	return err
}

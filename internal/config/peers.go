package config

import (
	"fmt"
	"log/slog"
	"time"
)

// Peers joins the console's instances (not Kafka clusters) into one group with rakunlabs/alan
// (QUIC peer discovery and distributed locks), so work that must run once
// runs on one instance only: the Kafka metrics are read and exported by the
// leader alone. Off, every instance works on its own.
type Peers struct {
	Enabled bool `cfg:"enabled"`
	// DNSAddr resolves to every instance's address, such as a Kubernetes
	// headless service (kafka-console-headless.ns.svc.cluster.local).
	DNSAddr string `cfg:"dns_addr"`
	// BindAddr is the local address to listen on; empty is all.
	BindAddr string `cfg:"bind_addr"`
	// Port is the UDP port every instance listens on; it must be the same
	// on all of them.
	Port int `cfg:"port" default:"7946"`
	// Replicas is the number of instances. A leader is chosen only while a
	// majority of them see each other, so a split network cannot have two.
	// 0 turns the majority rule off.
	Replicas int `cfg:"replicas"`
	// SecurityKey admits only instances with the same key. Traffic is
	// encrypted either way; without a key anyone reaching the port can join
	// and take the leadership.
	SecurityKey string `cfg:"security_key" log:"-"`

	HeartbeatInterval time.Duration `cfg:"heartbeat_interval"`
	// HeartbeatTimeout is how long an instance may be silent before the
	// others drop it, which is also how long a crashed leader's work waits
	// to move to another instance.
	HeartbeatTimeout time.Duration `cfg:"heartbeat_timeout"`
	RefreshInterval  time.Duration `cfg:"refresh_interval"`
}

func (c Peers) validate() error {
	if !c.Enabled {
		return nil
	}

	if c.DNSAddr == "" {
		return fmt.Errorf("peers.dns_addr is required: it is how the instances find each other")
	}

	if c.Port < 1 || c.Port > 65535 {
		return fmt.Errorf("peers.port %d is not a port", c.Port)
	}

	if c.Replicas < 0 {
		return fmt.Errorf("peers.replicas must not be negative")
	}

	for _, d := range []struct {
		name  string
		value time.Duration
	}{
		{"heartbeat_interval", c.HeartbeatInterval},
		{"heartbeat_timeout", c.HeartbeatTimeout},
	} {
		if d.value < 0 {
			return fmt.Errorf("peers.%s must not be negative", d.name)
		}
	}

	if c.SecurityKey == "" {
		slog.Warn("peers.security_key is not set: anyone reaching the peers port can join and take the leadership")
	}

	if c.Replicas == 0 {
		slog.Warn("peers.replicas is not set: without a majority rule two instances may lead at once while the network is split")
	}

	return nil
}

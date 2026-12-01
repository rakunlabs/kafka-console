package config

import (
	"strings"
	"testing"
)

func TestPeersValidate(t *testing.T) {
	ok := Peers{Enabled: true, DNSAddr: "console-headless", Port: 7946, Replicas: 3, SecurityKey: "k"}
	if err := ok.validate(); err != nil {
		t.Fatal(err)
	}

	if err := (Peers{Port: -1}).validate(); err != nil {
		t.Fatalf("disabled peers must not be validated: %v", err)
	}

	for name, tc := range map[string]struct {
		edit func(*Peers)
		want string
	}{
		"dns":      {func(p *Peers) { p.DNSAddr = "" }, "dns_addr"},
		"port":     {func(p *Peers) { p.Port = 70000 }, "port"},
		"replicas": {func(p *Peers) { p.Replicas = -1 }, "replicas"},
		"timeout":  {func(p *Peers) { p.HeartbeatTimeout = -1 }, "heartbeat_timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			p := ok
			tc.edit(&p)

			err := p.validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validate() = %v, want error with %q", err, tc.want)
			}
		})
	}
}

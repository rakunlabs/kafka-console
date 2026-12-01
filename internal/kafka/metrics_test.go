package kafka

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/rakunlabs/kafka-console/internal/config"
)

// Topic configs are read once per refresh, and only for new topics in
// between; the snapshot also asks only for the configured keys.
func TestMetricsSnapshotReusesConfigs(t *testing.T) {
	fake, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fake.Close)

	c, err := New("test", &config.Cluster{Brokers: fake.ListenAddrs()}, Settings{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)

	if _, err := c.admin.CreateTopic(t.Context(), 1, 1, map[string]*string{"cleanup.policy": kmsg.StringPtr("compact")}, "a"); err != nil {
		t.Fatal(err)
	}

	var (
		describes int
		names     [][]string
	)

	fake.ControlKey(int16(kmsg.DescribeConfigs), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		fake.KeepControl()

		describes++
		for _, r := range kreq.(*kmsg.DescribeConfigsRequest).Resources {
			names = append(names, r.ConfigNames)
		}

		return nil, nil, false
	})

	opts := MetricsOptions{
		Topics:         true,
		TopicConfigs:   []string{"cleanup.policy"},
		InfoRefresh:    time.Hour,
		LogDirs:        true,
		LogDirsRefresh: time.Hour,
	}

	snap, err := c.MetricsSnapshot(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}

	if len(snap.Topics) != 1 || snap.Topics[0].Configs[0] != "compact" {
		t.Fatalf("topics = %+v, want a with cleanup.policy compact", snap.Topics)
	}

	if _, err := c.MetricsSnapshot(t.Context(), opts); err != nil {
		t.Fatal(err)
	}

	if describes != 1 {
		t.Errorf("describe configs sent %d times, want once within the refresh", describes)
	}

	for _, n := range names {
		if len(n) != 1 || n[0] != "cleanup.policy" {
			t.Errorf("config names = %v, want only cleanup.policy", n)
		}
	}

	if _, err := c.admin.CreateTopic(t.Context(), 1, 1, nil, "b"); err != nil {
		t.Fatal(err)
	}

	// The cached metadata would show the new topic within MetadataMinAge.
	c.client.ForceMetadataRefresh()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if snap, err = c.MetricsSnapshot(t.Context(), opts); err != nil {
			t.Fatal(err)
		}

		if len(snap.Topics) == 2 || time.Now().After(deadline) {
			break
		}

		time.Sleep(100 * time.Millisecond)
	}

	if describes != 2 || len(names[len(names)-1]) != 1 {
		t.Errorf("a new topic must be described at once, alone: describes=%d", describes)
	}

	for _, tm := range snap.Topics {
		if tm.Name == "b" && tm.Configs[0] != "delete" {
			t.Errorf("b cleanup.policy = %q, want delete", tm.Configs[0])
		}
	}

	if snap.BrokerLogDirSize == nil {
		t.Error("log dir sizes missing")
	}
}

// A principal that may not see one topic and one group still gets the rest,
// and the parts it is refused are not asked again on every snapshot.
func TestMetricsSnapshotWithPartialAccess(t *testing.T) {
	c, _ := restrictedCluster(t)

	opts := MetricsOptions{
		Topics:         true,
		TopicConfigs:   []string{"cleanup.policy"},
		InfoRefresh:    time.Hour,
		Groups:         true,
		LogDirs:        true,
		LogDirsRefresh: time.Hour,
		PartitionLevel: true,
	}

	snap, err := c.MetricsSnapshot(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}

	var open *TopicMetrics
	for i, tm := range snap.Topics {
		switch tm.Name {
		case "secret":
			t.Error("secret topic is exported")
		case "open":
			open = &snap.Topics[i]
		}
	}

	if open == nil || !open.Complete || open.HighSum != 3 {
		t.Fatalf("open topic = %+v, want complete with 3 records", open)
	}

	var mixed *GroupMetrics
	for i, g := range snap.Groups {
		switch g.Name {
		case "hidden-group":
			t.Error("hidden group is exported")
		case "mixed":
			mixed = &snap.Groups[i]
		}
	}

	// Committed at 1 of 3 on partition 0; the secret topic has no lag.
	if mixed == nil || mixed.Lag["open"] != 2 {
		t.Fatalf("mixed group = %+v, want lag 2 on open", mixed)
	}

	if _, ok := mixed.Lag["secret"]; ok {
		t.Error("lag on a topic the console may not read")
	}

	if !snap.OK() {
		t.Errorf("refused topics and groups are left out, not errors: %v", snap.Errors)
	}
}

// A refused part is read again only after its refresh, and keeps reporting
// its error until then.
func TestMetricsSnapshotDoesNotRetryRefusedParts(t *testing.T) {
	fake, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fake.Close)

	c, err := New("test", &config.Cluster{Brokers: fake.ListenAddrs()}, Settings{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)

	var logDirs int

	fake.ControlKey(int16(kmsg.DescribeLogDirs), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		fake.KeepControl()
		logDirs++

		resp := kreq.ResponseKind().(*kmsg.DescribeLogDirsResponse)
		resp.ErrorCode = kerr.ClusterAuthorizationFailed.Code

		return resp, nil, true
	})

	opts := MetricsOptions{LogDirs: true, LogDirsRefresh: time.Hour}

	for range 3 {
		snap, err := c.MetricsSnapshot(t.Context(), opts)
		if err != nil {
			t.Fatal(err)
		}

		if snap.OK() {
			t.Error("a refused log dir read must keep its error")
		}
	}

	if logDirs != 1 {
		t.Errorf("describe log dirs sent %d times, want once within the refresh", logDirs)
	}
}

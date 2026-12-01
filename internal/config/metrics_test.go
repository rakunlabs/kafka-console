package config

import (
	"strings"
	"testing"
	"time"
)

func TestKafkaMetricsMatcher(t *testing.T) {
	match, err := KafkaMetricsTopics{
		Allowed: []string{"/^orders-.*/", "audit"},
		Ignored: []string{"/-dlq$/"},
	}.Matcher()
	if err != nil {
		t.Fatal(err)
	}

	for name, want := range map[string]bool{
		"orders-eu":     true,
		"orders-eu-dlq": false,
		"audit":         true,
		"audit-2":       false,
		"payments":      false,
	} {
		if got := match(name); got != want {
			t.Errorf("match(%q) = %v, want %v", name, got, want)
		}
	}

	all, err := KafkaMetricsGroups{Ignored: []string{"a.b"}}.Matcher()
	if err != nil {
		t.Fatal(err)
	}

	// A literal is not a pattern: the dot matches only a dot.
	if !all("anything") || all("a.b") || !all("axb") {
		t.Error("empty allowed must match all except the ignored literal")
	}
}

func TestKafkaMetricsValidate(t *testing.T) {
	clusters := map[string]*Cluster{"local": {Brokers: []string{"x:9092"}}}
	ok := func() KafkaMetrics {
		m := KafkaMetrics{
			Enabled: true, Namespace: "kminion", Interval: time.Minute, Timeout: time.Second,
			Topics:         KafkaMetricsTopics{Granularity: "partition"},
			ConsumerGroups: KafkaMetricsGroups{Granularity: "topic"},
		}

		return m
	}

	if err := ok().validate(clusters); err != nil {
		t.Fatal(err)
	}

	for name, tc := range map[string]struct {
		edit func(*KafkaMetrics)
		want string
	}{
		"namespace":   {func(m *KafkaMetrics) { m.Namespace = "k-minion" }, "namespace"},
		"interval":    {func(m *KafkaMetrics) { m.Interval = 0 }, "interval"},
		"cluster":     {func(m *KafkaMetrics) { m.Clusters = []string{"prod"} }, `"prod"`},
		"granularity": {func(m *KafkaMetrics) { m.Topics.Granularity = "broker" }, "granularity"},
		"regex":       {func(m *KafkaMetrics) { m.ConsumerGroups.Allowed = []string{"/(/"} }, "consumer_groups.allowed"},
		"timeout":     {func(m *KafkaMetrics) { m.Timeout = 2 * time.Minute }, "timeout"},
		"label":       {func(m *KafkaMetrics) { m.ClusterLabel = "kafka-cluster" }, "cluster_label"},
		"clash":       {func(m *KafkaMetrics) { m.ClusterLabel = "topic_name" }, "kafka_cluster"},
		"config key":  {func(m *KafkaMetrics) { m.Topics.InfoConfigKeys = []string{"retention-ms"} }, "info_config_keys"},
	} {
		t.Run(name, func(t *testing.T) {
			m := ok()
			tc.edit(&m)

			err := m.validate(clusters)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validate() = %v, want error with %q", err, tc.want)
			}
		})
	}

	off := KafkaMetrics{Namespace: "bad name"}
	if err := off.validate(clusters); err != nil {
		t.Fatalf("disabled export must not be validated: %v", err)
	}
}

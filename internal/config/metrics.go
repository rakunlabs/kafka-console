package config

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Granularities of topic and consumer group metrics.
const (
	GranularityPartition = "partition"
	GranularityTopic     = "topic"
)

var labelName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// reservedLabels are the labels the exported metrics already carry; a
// cluster label or topic config label with one of these names would clash.
var reservedLabels = []string{
	"version", "cluster_version", "broker_count", "controller_id", "cluster_id",
	"broker_id", "address", "port", "rack_id", "is_controller",
	"topic_name", "partition_id", "partition_count", "replication_factor",
	"group_id", "protocol", "protocol_type", "state", "coordinator_id",
}

// KafkaMetrics exports cluster metrics under kminion's names and labels
// (kminion_kafka_topic_partition_high_water_mark, ..._consumer_group_topic_lag
// and the rest), so the kminion Grafana dashboards work on them unchanged.
// They go out through the telemetry collector, so they need one.
type KafkaMetrics struct {
	Enabled bool `cfg:"enabled"`
	// Namespace is the metric name prefix; kminion's dashboards expect
	// "kminion".
	Namespace string `cfg:"namespace" default:"kminion"`
	// Interval is how often each cluster is read. Exports in between send
	// the last reading, so this, not the export interval, sets the load on
	// the brokers.
	Interval time.Duration `cfg:"interval" default:"30s"`
	// Timeout bounds one reading of one cluster.
	Timeout time.Duration `cfg:"timeout" default:"25s"`
	// ClusterLabel names the label that carries the console's cluster name,
	// so several clusters can be told apart; "-" leaves it out, as kminion
	// does with its one cluster.
	ClusterLabel string `cfg:"cluster_label" default:"cluster"`
	// Clusters limits the export to these clusters; empty exports all.
	Clusters []string `cfg:"clusters"`

	Topics         KafkaMetricsTopics  `cfg:"topics"`
	ConsumerGroups KafkaMetricsGroups  `cfg:"consumer_groups"`
	LogDirs        KafkaMetricsLogDirs `cfg:"log_dirs"`
}

// KafkaMetricsLogDirs are the broker and topic sizes on disk.
type KafkaMetricsLogDirs struct {
	Enabled *bool `cfg:"enabled"`
	// Refresh is how often sizes are read. It asks every broker for every
	// partition it holds, the most expensive read, so it runs apart from
	// the interval; readings in between reuse the last one.
	Refresh time.Duration `cfg:"refresh" default:"1m"`
}

func (l KafkaMetricsLogDirs) On() bool { return l.Enabled == nil || *l.Enabled }

// KafkaMetricsTopics are the topic info and watermark metrics.
type KafkaMetricsTopics struct {
	Enabled *bool `cfg:"enabled"`
	// Granularity "partition" (default) also exports per-partition
	// watermarks; "topic" only the sums.
	Granularity string `cfg:"granularity" default:"partition"`
	// Allowed and Ignored pick topics: a literal name, or a regular
	// expression between slashes ("/^orders-.*/"). Empty allowed means all;
	// ignored wins over allowed.
	Allowed []string `cfg:"allowed"`
	Ignored []string `cfg:"ignored"`
	// InfoConfigKeys are topic configs added as labels to topic_info, with
	// dots turned into underscores. Default cleanup.policy.
	InfoConfigKeys []string `cfg:"info_config_keys"`
	// InfoRefresh is how often those configs and the cluster version are
	// read again; new topics are read at once.
	InfoRefresh time.Duration `cfg:"info_refresh" default:"5m"`
}

func (t KafkaMetricsTopics) On() bool { return t.Enabled == nil || *t.Enabled }

// Matcher reports whether a topic is exported.
func (t KafkaMetricsTopics) Matcher() (func(string) bool, error) {
	return nameMatcher(t.Allowed, t.Ignored)
}

// KafkaMetricsGroups are the consumer group state, member and lag metrics.
type KafkaMetricsGroups struct {
	Enabled *bool `cfg:"enabled"`
	// Granularity "partition" (default) also exports per-partition lag;
	// "topic" only the per-topic sums.
	Granularity string `cfg:"granularity" default:"partition"`
	// Allowed and Ignored pick groups like the topic ones.
	Allowed []string `cfg:"allowed"`
	Ignored []string `cfg:"ignored"`
}

func (g KafkaMetricsGroups) On() bool { return g.Enabled == nil || *g.Enabled }

// Matcher reports whether a group is exported.
func (g KafkaMetricsGroups) Matcher() (func(string) bool, error) {
	return nameMatcher(g.Allowed, g.Ignored)
}

// nameMatcher picks names the way kminion does: an entry is a literal name,
// or a regular expression between slashes. Empty allowed means all; ignored
// wins over allowed.
func nameMatcher(allowedNames, ignoredNames []string) (func(string) bool, error) {
	allowed, err := compileNames(allowedNames)
	if err != nil {
		return nil, fmt.Errorf("allowed; %w", err)
	}

	ignored, err := compileNames(ignoredNames)
	if err != nil {
		return nil, fmt.Errorf("ignored; %w", err)
	}

	match := func(res []*regexp.Regexp, name string) bool {
		return slices.ContainsFunc(res, func(re *regexp.Regexp) bool { return re.MatchString(name) })
	}

	return func(name string) bool {
		if len(allowed) > 0 && !match(allowed, name) {
			return false
		}

		return !match(ignored, name)
	}, nil
}

func compileNames(entries []string) ([]*regexp.Regexp, error) {
	out := make([]*regexp.Regexp, 0, len(entries))

	for _, e := range entries {
		expr := "^" + regexp.QuoteMeta(e) + "$"
		if len(e) >= 2 && strings.HasPrefix(e, "/") && strings.HasSuffix(e, "/") {
			expr = e[1 : len(e)-1]
		}

		re, err := regexp.Compile(expr)
		if err != nil {
			return nil, fmt.Errorf("%q; %w", e, err)
		}

		out = append(out, re)
	}

	return out, nil
}

// ExportsCluster reports whether the cluster's metrics are exported.
func (m KafkaMetrics) ExportsCluster(name string) bool {
	return len(m.Clusters) == 0 || slices.Contains(m.Clusters, name)
}

func (m *KafkaMetrics) normalize() {
	m.Topics.Granularity = strings.ToLower(strings.TrimSpace(m.Topics.Granularity))
	m.ConsumerGroups.Granularity = strings.ToLower(strings.TrimSpace(m.ConsumerGroups.Granularity))

	if m.Topics.InfoConfigKeys == nil {
		m.Topics.InfoConfigKeys = []string{"cleanup.policy"}
	}
}

func (m KafkaMetrics) validate(clusters map[string]*Cluster) error {
	if !m.Enabled {
		return nil
	}

	if m.Namespace == "" || !labelName.MatchString(m.Namespace) {
		return fmt.Errorf("kafka_metrics.namespace %q must be letters, digits and underscores", m.Namespace)
	}

	if m.Interval <= 0 || m.Timeout <= 0 {
		return fmt.Errorf("kafka_metrics.interval and kafka_metrics.timeout must be positive")
	}

	if m.Timeout > m.Interval {
		return fmt.Errorf("kafka_metrics.timeout (%s) must not be longer than kafka_metrics.interval (%s)", m.Timeout, m.Interval)
	}

	if m.Topics.InfoRefresh < 0 || m.LogDirs.Refresh < 0 {
		return fmt.Errorf("kafka_metrics.topics.info_refresh and kafka_metrics.log_dirs.refresh must not be negative")
	}

	if l := m.ClusterLabel; l != "" && l != "-" {
		if !labelName.MatchString(l) {
			return fmt.Errorf("kafka_metrics.cluster_label %q must be letters, digits and underscores", l)
		}

		if slices.Contains(reservedLabels, l) {
			return fmt.Errorf("kafka_metrics.cluster_label %q is a label of the exported metrics; pick another, such as kafka_cluster", l)
		}
	}

	for _, key := range m.Topics.InfoConfigKeys {
		if l := strings.ReplaceAll(key, ".", "_"); !labelName.MatchString(l) || slices.Contains(reservedLabels, l) {
			return fmt.Errorf("kafka_metrics.topics.info_config_keys: %q does not make a usable label", key)
		}
	}

	for _, name := range m.Clusters {
		if _, ok := clusters[name]; !ok {
			return fmt.Errorf("kafka_metrics.clusters: cluster %q is not configured", name)
		}
	}

	for _, g := range []struct{ at, value string }{
		{"topics", m.Topics.Granularity},
		{"consumer_groups", m.ConsumerGroups.Granularity},
	} {
		if g.value != GranularityPartition && g.value != GranularityTopic {
			return fmt.Errorf("kafka_metrics.%s.granularity %q must be %q or %q", g.at, g.value, GranularityPartition, GranularityTopic)
		}
	}

	if _, err := m.Topics.Matcher(); err != nil {
		return fmt.Errorf("kafka_metrics.topics.%w", err)
	}

	if _, err := m.ConsumerGroups.Matcher(); err != nil {
		return fmt.Errorf("kafka_metrics.consumer_groups.%w", err)
	}

	return nil
}

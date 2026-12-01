// Package metrics exports Kafka cluster metrics with kminion's names and
// labels through OpenTelemetry, so kminion's Grafana dashboards work on the
// console's metrics unchanged.
//
// Each cluster is read every interval in the background, and the meter's
// callbacks report the last reading. Exports therefore never wait on Kafka,
// and the load on the brokers is set by the interval alone.
package metrics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/rakunlabs/kafka-console/internal/config"
	"github.com/rakunlabs/kafka-console/internal/kafka"
)

// ScopeName is the instrumentation scope of the exported metrics.
const ScopeName = "github.com/rakunlabs/kafka-console/internal/metrics"

// SeriesLimit is the OpenTelemetry SDK's limit on series per metric, which
// tell's meter provider keeps: 2000 unless OTEL_GO_X_CARDINALITY_LIMIT sets
// it, 0 or less for none.
func SeriesLimit() int {
	v := strings.TrimSpace(os.Getenv("OTEL_GO_X_CARDINALITY_LIMIT"))
	if v == "" {
		return 2000
	}

	n, err := strconv.Atoi(v)
	if err != nil {
		return 2000
	}

	return n
}

// Source is one cluster to read; *kafka.Client is one.
type Source interface {
	MetricsSnapshot(ctx context.Context, opts kafka.MetricsOptions) (*kafka.MetricsSnapshot, error)
}

type cluster struct {
	name   string
	source Source
	last   atomic.Pointer[reading]
	// ok is whether the last reading was complete; false also when it
	// failed outright and last is older.
	ok atomic.Bool
	// lastErr is the last failure logged, so a cluster that stays down
	// logs once rather than every interval.
	lastErr string
}

// Exporter reads the clusters and reports them through a meter.
type Exporter struct {
	cfg      config.KafkaMetrics
	opts     kafka.MetricsOptions
	clusters []*cluster
	version  string
	// seriesLimit is the SDK's cardinality limit, for the warning.
	seriesLimit int
	warnedLimit atomic.Bool

	in instruments

	// active is set while Run runs; exports are empty otherwise.
	active atomic.Bool

	reg    metric.Registration
	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

// New registers the instruments on provider. Start begins reading.
func New(cfg config.KafkaMetrics, version string, provider metric.MeterProvider, sources map[string]Source, names []string, seriesLimit int) (*Exporter, error) {
	topicAllowed, err := cfg.Topics.Matcher()
	if err != nil {
		return nil, fmt.Errorf("topics; %w", err)
	}

	groupAllowed, err := cfg.ConsumerGroups.Matcher()
	if err != nil {
		return nil, fmt.Errorf("consumer groups; %w", err)
	}

	e := &Exporter{
		cfg:         cfg,
		version:     version,
		seriesLimit: seriesLimit,
		opts: kafka.MetricsOptions{
			Topics:         cfg.Topics.On(),
			TopicAllowed:   topicAllowed,
			TopicConfigs:   cfg.Topics.InfoConfigKeys,
			InfoRefresh:    cfg.Topics.InfoRefresh,
			Groups:         cfg.ConsumerGroups.On(),
			GroupAllowed:   groupAllowed,
			LogDirs:        cfg.LogDirs.On(),
			LogDirsRefresh: cfg.LogDirs.Refresh,
			PartitionLevel: cfg.Topics.Granularity != config.GranularityTopic || cfg.ConsumerGroups.Granularity != config.GranularityTopic,
		},
	}

	for _, name := range names {
		if src, ok := sources[name]; ok && cfg.ExportsCluster(name) {
			e.clusters = append(e.clusters, &cluster{name: name, source: src})
		}
	}

	if err := e.register(provider.Meter(ScopeName)); err != nil {
		return nil, err
	}

	return e, nil
}

// Start runs the export in the background until ctx ends.
func (e *Exporter) Start(ctx context.Context) {
	go e.Run(ctx)
}

// Run reads every cluster now and then every interval, and exports the
// readings, until ctx ends. Nothing is exported outside Run, so an instance
// that runs it only while it leads sends no Kafka series otherwise. Close
// waits for every Run, however it was started.
func (e *Exporter) Run(ctx context.Context) {
	// Added under the lock Close takes, so a Run starting while Close
	// waits either is waited for or does not run at all.
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()

		return
	}
	e.wg.Add(1)
	e.mu.Unlock()

	defer e.wg.Done()

	var wg sync.WaitGroup

	e.active.Store(true)

	for _, c := range e.clusters {
		wg.Go(func() { e.loop(ctx, c) })
	}

	wg.Wait()

	e.active.Store(false)

	for _, c := range e.clusters {
		c.last.Store(nil)
		c.ok.Store(false)
	}
}

// Close stops reporting and waits for the readers, which stop with the
// context given to Start or Run.
func (e *Exporter) Close() error {
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()

	e.wg.Wait()

	if e.reg != nil {
		return e.reg.Unregister()
	}

	return nil
}

func (e *Exporter) loop(ctx context.Context, c *cluster) {
	ticker := time.NewTicker(e.cfg.Interval)
	defer ticker.Stop()

	for {
		e.read(ctx, c)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (e *Exporter) read(ctx context.Context, c *cluster) {
	ctx, cancel := context.WithTimeout(ctx, e.cfg.Timeout)
	defer cancel()

	snap, err := c.source.MetricsSnapshot(ctx, e.opts)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			c.report("kafka metrics: read failed", err)
		}

		// Watermarks and lag from an older reading would look current;
		// like a failed kminion scrape, only exporter_up 0 is reported.
		c.last.Store(nil)
		c.ok.Store(false)

		return
	}

	if snap.OK() {
		c.report("", nil)
	} else {
		c.report("kafka metrics: read incomplete", errors.Join(snap.Errors...))
	}

	c.last.Store(&reading{at: snap.At, points: e.points(c.name, snap)})
	c.ok.Store(snap.OK())
}

// report logs a failure when it differs from the last one, at debug level
// while it repeats, and once when reads recover.
func (c *cluster) report(msg string, err error) {
	if err == nil {
		if c.lastErr != "" {
			slog.Info("kafka metrics: read recovered", "cluster", c.name)
			c.lastErr = ""
		}

		return
	}

	text := err.Error()
	if text == c.lastErr {
		slog.Debug(msg, "cluster", c.name, "error", text)

		return
	}

	c.lastErr = text
	slog.Warn(msg, "cluster", c.name, "error", text)
}

// fresh returns the cluster's last reading unless it is so old that
// reporting it would hide that reads stopped working.
func (e *Exporter) fresh(c *cluster) *reading {
	r := c.last.Load()
	if r == nil || time.Since(r.at) > 3*e.cfg.Interval+e.cfg.Timeout {
		return nil
	}

	return r
}

type instruments struct {
	up, clusterInfo, brokerInfo                                       metric.Int64ObservableGauge
	brokerLogDirSize, topicLogDirSize                                 metric.Int64ObservableGauge
	topicInfo, partitionLow, topicLowSum, partitionHigh, topicHighSum metric.Int64ObservableGauge
	groupInfo, groupMembers, groupEmptyMembers                        metric.Int64ObservableGauge
	groupTopicMembers, groupTopicAssigned, groupTopicOffsetSum        metric.Int64ObservableGauge
	groupPartitionLag, groupTopicLag                                  metric.Int64ObservableGauge
}

func (e *Exporter) register(meter metric.Meter) error {
	var (
		in   = &e.in
		errs []error
	)

	gauge := func(dst *metric.Int64ObservableGauge, name, help string) {
		g, err := meter.Int64ObservableGauge(e.cfg.Namespace+"_"+name, metric.WithDescription(help))
		if err != nil {
			errs = append(errs, fmt.Errorf("%s; %w", name, err))

			return
		}

		*dst = g
	}

	gauge(&in.up, "exporter_up", "Build info about this Prometheus Exporter. Gauge value is 0 if one or more scrapes have failed.")
	gauge(&in.clusterInfo, "kafka_cluster_info", "Kafka cluster information")
	gauge(&in.brokerInfo, "kafka_broker_info", "Kafka broker information")
	gauge(&in.brokerLogDirSize, "kafka_broker_log_dir_size_total_bytes", "The summed size in bytes of all log dirs for a given broker")
	gauge(&in.topicLogDirSize, "kafka_topic_log_dir_size_total_bytes", "The summed size in bytes of partitions for a given topic. This includes the used space for replica partitions.")
	gauge(&in.topicInfo, "kafka_topic_info", "Info labels for a given topic")
	gauge(&in.partitionLow, "kafka_topic_partition_low_water_mark", "Partition Low Water Mark")
	gauge(&in.topicLowSum, "kafka_topic_low_water_mark_sum", "Sum of all the topic's partition low water marks")
	gauge(&in.partitionHigh, "kafka_topic_partition_high_water_mark", "Partition High Water Mark")
	gauge(&in.topicHighSum, "kafka_topic_high_water_mark_sum", "Sum of all the topic's partition high water marks")
	gauge(&in.groupInfo, "kafka_consumer_group_info", "Consumer Group info metrics. It will report 1 if the group is in the stable state, otherwise 0.")
	gauge(&in.groupMembers, "kafka_consumer_group_members", "Consumer Group member count metrics. It will report the number of members in the consumer group")
	gauge(&in.groupEmptyMembers, "kafka_consumer_group_empty_members", "It will report the number of members in the consumer group with no partition assigned")
	gauge(&in.groupTopicMembers, "kafka_consumer_group_topic_members", "It will report the number of members in the consumer group assigned on a given topic")
	gauge(&in.groupTopicAssigned, "kafka_consumer_group_topic_assigned_partitions", "It will report the number of partitions assigned in the consumer group for a given topic")
	gauge(&in.groupTopicOffsetSum, "kafka_consumer_group_topic_offset_sum", "The sum of all committed group offsets across all partitions in a topic")
	gauge(&in.groupPartitionLag, "kafka_consumer_group_topic_partition_lag", "The number of messages a consumer group is lagging behind the latest offset of a partition")
	gauge(&in.groupTopicLag, "kafka_consumer_group_topic_lag", "The number of messages a consumer group is lagging behind across all partitions in a topic")

	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		e.observe(o)

		return nil
	},
		in.up, in.clusterInfo, in.brokerInfo,
		in.brokerLogDirSize, in.topicLogDirSize,
		in.topicInfo, in.partitionLow, in.topicLowSum, in.partitionHigh, in.topicHighSum,
		in.groupInfo, in.groupMembers, in.groupEmptyMembers,
		in.groupTopicMembers, in.groupTopicAssigned, in.groupTopicOffsetSum,
		in.groupPartitionLag, in.groupTopicLag,
	)
	if err != nil {
		return fmt.Errorf("register callback; %w", err)
	}

	e.reg = reg

	return nil
}

// reading is a cluster's last snapshot turned into ready observations, so
// an export only replays them: the label sets are built once per interval,
// not on every export.
type reading struct {
	at     time.Time
	points []point
}

type point struct {
	inst  *metric.Int64ObservableGauge
	value int64
	opt   metric.ObserveOption
}

func (e *Exporter) observe(o metric.Observer) {
	if !e.active.Load() {
		return
	}

	var counts map[*metric.Int64ObservableGauge]int
	if e.seriesLimit > 0 && !e.warnedLimit.Load() {
		counts = map[*metric.Int64ObservableGauge]int{}
	}

	for _, c := range e.clusters {
		r := e.fresh(c)

		up := int64(0)
		if r != nil && c.ok.Load() {
			up = 1
		}

		o.ObserveInt64(e.in.up, up, with(e.attrs(c.name), attribute.String("version", e.version)))

		if r == nil {
			continue
		}

		for _, p := range r.points {
			o.ObserveInt64(*p.inst, p.value, p.opt)
		}

		if counts != nil {
			for _, p := range r.points {
				counts[p.inst]++
			}
		}
	}

	for _, n := range counts {
		if n > e.seriesLimit && e.warnedLimit.CompareAndSwap(false, true) {
			slog.Warn("kafka metrics: a metric has more series than the OpenTelemetry SDK keeps; the rest are merged into one overflow series. Set OTEL_GO_X_CARDINALITY_LIMIT higher (0 for no limit), use topic granularity or filter topics and groups",
				"series", n, "limit", e.seriesLimit)
		}
	}
}

// points turns a snapshot into the observations exports replay.
func (e *Exporter) points(clusterName string, s *kafka.MetricsSnapshot) []point {
	b := builder{attrs: e.attrs(clusterName)}
	in := &e.in

	e.observeCluster(&b, in, s)
	e.observeTopics(&b, in, s)
	e.observeGroups(&b, in, s)

	return b.points
}

type builder struct {
	attrs  attrsFn
	points []point
}

func (b *builder) add(inst *metric.Int64ObservableGauge, value int64, kv ...attribute.KeyValue) {
	b.points = append(b.points, point{inst: inst, value: value, opt: with(b.attrs, kv...)})
}

// attrs returns a function adding the cluster label, unless it is off, to
// a metric's own labels.
func (e *Exporter) attrs(clusterName string) func(...attribute.KeyValue) []attribute.KeyValue {
	label := e.cfg.ClusterLabel
	if label == "" || label == "-" {
		return func(kv ...attribute.KeyValue) []attribute.KeyValue { return kv }
	}

	cl := attribute.String(label, clusterName)

	return func(kv ...attribute.KeyValue) []attribute.KeyValue {
		return append(kv[:len(kv):len(kv)], cl)
	}
}

type attrsFn = func(...attribute.KeyValue) []attribute.KeyValue

func with(attrs attrsFn, kv ...attribute.KeyValue) metric.ObserveOption {
	return metric.WithAttributes(attrs(kv...)...)
}

func id(v int32) string { return strconv.Itoa(int(v)) }

func (e *Exporter) observeCluster(b *builder, in *instruments, s *kafka.MetricsSnapshot) {
	b.add(&in.clusterInfo, 1,
		attribute.String("cluster_version", s.Version),
		attribute.String("broker_count", strconv.Itoa(len(s.Brokers))),
		attribute.String("controller_id", id(s.Controller)),
		attribute.String("cluster_id", s.ClusterID),
	)

	for _, br := range s.Brokers {
		rack := ""
		if br.Rack != nil {
			rack = *br.Rack
		}

		broker := []attribute.KeyValue{
			attribute.String("broker_id", id(br.ID)),
			attribute.String("address", br.Host),
			attribute.String("port", id(br.Port)),
			attribute.String("rack_id", rack),
		}

		b.add(&in.brokerInfo, 1, append(broker[:len(broker):len(broker)], attribute.String("is_controller", strconv.FormatBool(br.Controller)))...)

		if size, ok := s.BrokerLogDirSize[br.ID]; ok {
			b.add(&in.brokerLogDirSize, size, broker...)
		}
	}

	for topic, size := range s.TopicLogDirSize {
		b.add(&in.topicLogDirSize, size, attribute.String("topic_name", topic))
	}
}

func (e *Exporter) observeTopics(b *builder, in *instruments, s *kafka.MetricsSnapshot) {
	perPartition := e.cfg.Topics.Granularity != config.GranularityTopic

	for _, t := range s.Topics {
		topic := attribute.String("topic_name", t.Name)

		info := []attribute.KeyValue{
			topic,
			attribute.String("partition_count", strconv.Itoa(t.Partitions)),
			attribute.String("replication_factor", strconv.Itoa(t.ReplicationFactor)),
		}
		for i, key := range e.cfg.Topics.InfoConfigKeys {
			if i < len(t.Configs) {
				info = append(info, attribute.String(strings.ReplaceAll(key, ".", "_"), t.Configs[i]))
			}
		}

		b.add(&in.topicInfo, 1, info...)

		if t.Complete {
			b.add(&in.topicLowSum, t.LowSum, topic)
			b.add(&in.topicHighSum, t.HighSum, topic)
		}

		if !perPartition {
			continue
		}

		for p, v := range t.Low {
			b.add(&in.partitionLow, v, topic, attribute.String("partition_id", id(p)))
		}

		for p, v := range t.High {
			b.add(&in.partitionHigh, v, topic, attribute.String("partition_id", id(p)))
		}
	}
}

func (e *Exporter) observeGroups(b *builder, in *instruments, s *kafka.MetricsSnapshot) {
	perPartition := e.cfg.ConsumerGroups.Granularity != config.GranularityTopic

	for _, g := range s.Groups {
		group := attribute.String("group_id", g.Name)

		stable := int64(0)
		if g.State == "Stable" {
			stable = 1
		}

		b.add(&in.groupInfo, stable,
			group,
			attribute.String("protocol", g.Protocol),
			attribute.String("protocol_type", g.ProtocolType),
			attribute.String("state", g.State),
			attribute.String("coordinator_id", id(g.Coordinator)),
		)
		b.add(&in.groupMembers, int64(g.Members), group)

		if g.EmptyMembers > 0 {
			b.add(&in.groupEmptyMembers, int64(g.EmptyMembers), group)
		}

		for topic, n := range g.TopicMembers {
			b.add(&in.groupTopicMembers, int64(n), group, attribute.String("topic_name", topic))
		}

		for topic, n := range g.TopicAssigned {
			b.add(&in.groupTopicAssigned, int64(n), group, attribute.String("topic_name", topic))
		}

		for topic, lag := range g.Lag {
			t := attribute.String("topic_name", topic)
			b.add(&in.groupTopicLag, lag, group, t)
			b.add(&in.groupTopicOffsetSum, g.OffsetSum[topic], group, t)

			if !perPartition {
				continue
			}

			for p, l := range g.PartitionLag[topic] {
				b.add(&in.groupPartitionLag, l, group, t, attribute.String("partition_id", id(p)))
			}
		}
	}
}

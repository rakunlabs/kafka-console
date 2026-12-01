package metrics

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	metricsdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/rakunlabs/kafka-console/internal/config"
	"github.com/rakunlabs/kafka-console/internal/kafka"
)

// The exported names and labels are what kminion's dashboards query, so
// they are checked by name here.
func TestExporterKminionMetrics(t *testing.T) {
	fake, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fake.Close)

	ctx := t.Context()

	cl, err := kgo.NewClient(kgo.SeedBrokers(fake.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)

	admin := kadm.NewClient(cl)
	if _, err := admin.CreateTopic(ctx, 2, 1, nil, "orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.CreateTopic(ctx, 1, 1, nil, "ignored"); err != nil {
		t.Fatal(err)
	}

	for i := range 5 {
		r := &kgo.Record{Topic: "orders", Partition: int32(i % 2), Value: []byte("x")}
		if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	// Partition 0 has 3 records, partition 1 has 2; the group read one of
	// partition 0, so its lag is 2 + 2.
	offs := make(kadm.Offsets)
	offs.Add(kadm.Offset{Topic: "orders", Partition: 0, At: 1})
	offs.Add(kadm.Offset{Topic: "orders", Partition: 1, At: 0})
	if _, err := admin.CommitOffsets(ctx, "billing", offs); err != nil {
		t.Fatal(err)
	}

	client, err := kafka.New("local", &config.Cluster{Brokers: fake.ListenAddrs()}, kafka.Settings{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)

	cfg := config.KafkaMetrics{
		Enabled:      true,
		Namespace:    "kminion",
		Interval:     time.Minute,
		Timeout:      10 * time.Second,
		ClusterLabel: "cluster",
		Topics: config.KafkaMetricsTopics{
			Granularity:    config.GranularityPartition,
			Ignored:        []string{"ignored"},
			InfoConfigKeys: []string{"cleanup.policy"},
		},
		ConsumerGroups: config.KafkaMetricsGroups{Granularity: config.GranularityPartition},
	}

	reader := metricsdk.NewManualReader()
	provider := metricsdk.NewMeterProvider(metricsdk.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	e, err := New(cfg, "test", provider, map[string]Source{"local": client}, []string{"local"}, 0)
	if err != nil {
		t.Fatal(err)
	}

	e.active.Store(true)
	e.read(ctx, e.clusters[0])

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}

	got := points(rm)

	expect := func(name string, want int64, labels map[string]string) {
		t.Helper()

		for _, p := range got[name] {
			if matches(p.Attributes, labels) {
				if p.Value != want {
					t.Errorf("%s%v = %d, want %d", name, labels, p.Value, want)
				}

				return
			}
		}

		t.Errorf("%s%v missing; have %v", name, labels, got[name])
	}

	expect("kminion_exporter_up", 1, map[string]string{"cluster": "local", "version": "test"})
	expect("kminion_kafka_cluster_info", 1, map[string]string{"broker_count": "1", "cluster": "local"})
	expect("kminion_kafka_broker_info", 1, map[string]string{"broker_id": "0", "is_controller": "true"})
	expect("kminion_kafka_topic_info", 1, map[string]string{"topic_name": "orders", "partition_count": "2", "replication_factor": "1"})
	expect("kminion_kafka_topic_high_water_mark_sum", 5, map[string]string{"topic_name": "orders"})
	expect("kminion_kafka_topic_low_water_mark_sum", 0, map[string]string{"topic_name": "orders"})
	expect("kminion_kafka_topic_partition_high_water_mark", 3, map[string]string{"topic_name": "orders", "partition_id": "0"})
	expect("kminion_kafka_topic_partition_high_water_mark", 2, map[string]string{"topic_name": "orders", "partition_id": "1"})
	expect("kminion_kafka_consumer_group_info", 0, map[string]string{"group_id": "billing", "state": "Empty"})
	expect("kminion_kafka_consumer_group_members", 0, map[string]string{"group_id": "billing"})
	expect("kminion_kafka_consumer_group_topic_lag", 4, map[string]string{"group_id": "billing", "topic_name": "orders"})
	expect("kminion_kafka_consumer_group_topic_offset_sum", 1, map[string]string{"group_id": "billing", "topic_name": "orders"})
	expect("kminion_kafka_consumer_group_topic_partition_lag", 2, map[string]string{"group_id": "billing", "topic_name": "orders", "partition_id": "0"})

	for _, p := range got["kminion_kafka_topic_info"] {
		if v, _ := p.Attributes.Value("topic_name"); v.AsString() == "ignored" {
			t.Error("ignored topic is exported")
		}
	}
}

func points(rm metricdata.ResourceMetrics) map[string][]metricdata.DataPoint[int64] {
	out := map[string][]metricdata.DataPoint[int64]{}

	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if g, ok := m.Data.(metricdata.Gauge[int64]); ok {
				out[m.Name] = append(out[m.Name], g.DataPoints...)
			}
		}
	}

	return out
}

func matches(set attribute.Set, labels map[string]string) bool {
	for k, want := range labels {
		v, ok := set.Value(attribute.Key(k))
		if !ok || v.AsString() != want {
			return false
		}
	}

	return true
}

func TestTopicGranularityDropsPartitionSeries(t *testing.T) {
	cfg := config.KafkaMetrics{
		Namespace: "kminion", Interval: time.Minute, Timeout: time.Second, ClusterLabel: "-",
		Topics:         config.KafkaMetricsTopics{Granularity: config.GranularityTopic},
		ConsumerGroups: config.KafkaMetricsGroups{Granularity: config.GranularityTopic},
	}

	reader := metricsdk.NewManualReader()
	provider := metricsdk.NewMeterProvider(metricsdk.WithReader(reader))

	src := staticSource{&kafka.MetricsSnapshot{
		At:         time.Now(),
		Controller: 1,
		Topics: []kafka.TopicMetrics{{
			Name: "a", Partitions: 1, ReplicationFactor: 1, Complete: true, HighSum: 7,
			High: map[int32]int64{0: 7}, Low: map[int32]int64{0: 0},
		}},
		Groups: []kafka.GroupMetrics{{
			Name: "g", State: "Stable",
			Lag: map[string]int64{"a": 3}, OffsetSum: map[string]int64{"a": 4},
			PartitionLag: map[string]map[int32]int64{"a": {0: 3}},
		}},
	}}

	e, err := New(cfg, "test", provider, map[string]Source{"x": src}, []string{"x"}, 0)
	if err != nil {
		t.Fatal(err)
	}

	e.active.Store(true)
	e.read(t.Context(), e.clusters[0])

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}

	got := points(rm)

	if len(got["kminion_kafka_topic_partition_high_water_mark"]) != 0 || len(got["kminion_kafka_consumer_group_topic_partition_lag"]) != 0 {
		t.Error("partition series exported with topic granularity")
	}

	if len(got["kminion_kafka_topic_high_water_mark_sum"]) != 1 || len(got["kminion_kafka_consumer_group_topic_lag"]) != 1 {
		t.Error("topic series missing")
	}

	for _, p := range got["kminion_kafka_consumer_group_info"] {
		if _, ok := p.Attributes.Value("cluster"); ok {
			t.Error(`cluster label set with cluster_label "-"`)
		}
	}
}

type staticSource struct{ s *kafka.MetricsSnapshot }

func (s staticSource) MetricsSnapshot(context.Context, kafka.MetricsOptions) (*kafka.MetricsSnapshot, error) {
	return s.s, nil
}

type flakySource struct {
	snap *kafka.MetricsSnapshot
	err  error
}

func (f *flakySource) MetricsSnapshot(context.Context, kafka.MetricsOptions) (*kafka.MetricsSnapshot, error) {
	return f.snap, f.err
}

// A failed reading must not leave the previous watermarks and lag exported
// as if they were current: only exporter_up 0 remains.
func TestFailedReadDropsSeries(t *testing.T) {
	cfg := config.KafkaMetrics{
		Namespace: "kminion", Interval: time.Minute, Timeout: time.Second, ClusterLabel: "cluster",
		Topics:         config.KafkaMetricsTopics{Granularity: config.GranularityPartition},
		ConsumerGroups: config.KafkaMetricsGroups{Granularity: config.GranularityPartition},
	}

	reader := metricsdk.NewManualReader()
	provider := metricsdk.NewMeterProvider(metricsdk.WithReader(reader))

	src := &flakySource{snap: &kafka.MetricsSnapshot{
		At:     time.Now(),
		Topics: []kafka.TopicMetrics{{Name: "a", Partitions: 1, Complete: true, HighSum: 7}},
	}}

	e, err := New(cfg, "test", provider, map[string]Source{"x": src}, []string{"x"}, 0)
	if err != nil {
		t.Fatal(err)
	}

	collect := func() map[string][]metricdata.DataPoint[int64] {
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &rm); err != nil {
			t.Fatal(err)
		}

		return points(rm)
	}

	e.active.Store(true)
	e.read(t.Context(), e.clusters[0])
	if got := collect(); len(got["kminion_kafka_topic_high_water_mark_sum"]) != 1 || got["kminion_exporter_up"][0].Value != 1 {
		t.Fatalf("first reading not exported: %v", got)
	}

	src.err = context.DeadlineExceeded
	e.read(t.Context(), e.clusters[0])

	got := collect()
	if len(got["kminion_kafka_topic_high_water_mark_sum"]) != 0 {
		t.Error("watermarks of a failed reading are still exported")
	}

	if up := got["kminion_exporter_up"]; len(up) != 1 || up[0].Value != 0 {
		t.Errorf("exporter_up = %v, want 0", up)
	}
}

func TestSeriesLimitWarnsOnce(t *testing.T) {
	cfg := config.KafkaMetrics{
		Namespace: "kminion", Interval: time.Minute, Timeout: time.Second, ClusterLabel: "-",
		Topics:         config.KafkaMetricsTopics{Granularity: config.GranularityTopic},
		ConsumerGroups: config.KafkaMetricsGroups{Granularity: config.GranularityTopic},
	}

	var topics []kafka.TopicMetrics
	for i := range 5 {
		topics = append(topics, kafka.TopicMetrics{Name: string(rune('a' + i)), Complete: true})
	}

	reader := metricsdk.NewManualReader()
	provider := metricsdk.NewMeterProvider(metricsdk.WithReader(reader))

	e, err := New(cfg, "test", provider, map[string]Source{"x": staticSource{&kafka.MetricsSnapshot{At: time.Now(), Topics: topics}}}, []string{"x"}, 3)
	if err != nil {
		t.Fatal(err)
	}

	e.active.Store(true)
	e.read(t.Context(), e.clusters[0])

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}

	if !e.warnedLimit.Load() {
		t.Error("no warning for 5 topic series over a limit of 3")
	}
}

// Outside Run, as on an instance that does not lead, nothing is exported,
// exporter_up neither: the leader is the only source.
func TestRunExportsOnlyWhileRunning(t *testing.T) {
	cfg := config.KafkaMetrics{
		Namespace: "kminion", Interval: time.Hour, Timeout: time.Second, ClusterLabel: "cluster",
		Topics:         config.KafkaMetricsTopics{Granularity: config.GranularityTopic},
		ConsumerGroups: config.KafkaMetricsGroups{Granularity: config.GranularityTopic},
	}

	reader := metricsdk.NewManualReader()
	provider := metricsdk.NewMeterProvider(metricsdk.WithReader(reader))

	src := staticSource{&kafka.MetricsSnapshot{
		At:     time.Now(),
		Topics: []kafka.TopicMetrics{{Name: "a", Partitions: 1, Complete: true, HighSum: 7}},
	}}

	e, err := New(cfg, "test", provider, map[string]Source{"x": src}, []string{"x"}, 0)
	if err != nil {
		t.Fatal(err)
	}

	count := func() int {
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &rm); err != nil {
			t.Fatal(err)
		}

		n := 0
		for _, ps := range points(rm) {
			n += len(ps)
		}

		return n
	}

	if n := count(); n != 0 {
		t.Fatalf("%d points before Run", n)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		e.Run(ctx)
		close(done)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for count() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("nothing exported while running")
		}

		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	<-done

	if n := count(); n != 0 {
		t.Errorf("%d points after Run ended", n)
	}
}

// Close waits for a Run started by someone else, such as the leadership,
// and a Run starting after Close does not run.
func TestCloseWaitsForRun(t *testing.T) {
	cfg := config.KafkaMetrics{
		Namespace: "kminion", Interval: time.Hour, Timeout: time.Second, ClusterLabel: "-",
		Topics:         config.KafkaMetricsTopics{Granularity: config.GranularityTopic},
		ConsumerGroups: config.KafkaMetricsGroups{Granularity: config.GranularityTopic},
	}

	provider := metricsdk.NewMeterProvider(metricsdk.WithReader(metricsdk.NewManualReader()))

	src := &blockingSource{entered: make(chan struct{}), release: make(chan struct{})}

	e, err := New(cfg, "test", provider, map[string]Source{"x": src}, []string{"x"}, 0)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	go e.Run(ctx)

	<-src.entered
	cancel()

	closed := make(chan struct{})
	go func() {
		_ = e.Close()
		close(closed)
	}()

	select {
	case <-closed:
		t.Fatal("Close returned while a reading was running")
	case <-time.After(100 * time.Millisecond):
	}

	close(src.release)
	<-closed

	ran := make(chan struct{})
	go func() {
		e.Run(t.Context())
		close(ran)
	}()

	select {
	case <-ran:
	case <-time.After(time.Second):
		t.Fatal("Run after Close did not return at once")
	}
}

type blockingSource struct {
	entered, release chan struct{}
	once             sync.Once
}

func (b *blockingSource) MetricsSnapshot(ctx context.Context, _ kafka.MetricsOptions) (*kafka.MetricsSnapshot, error) {
	b.once.Do(func() { close(b.entered) })
	<-b.release

	return nil, ctx.Err()
}

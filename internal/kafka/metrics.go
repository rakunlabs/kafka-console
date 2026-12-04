package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// MetricsOptions choose what a metrics snapshot reads.
type MetricsOptions struct {
	Topics       bool
	TopicAllowed func(string) bool
	TopicConfigs []string
	// InfoRefresh is how long topic configs and the cluster version are
	// reused; topics not read yet are read at once. 0 reads every time.
	InfoRefresh  time.Duration
	Groups       bool
	GroupAllowed func(string) bool
	LogDirs      bool
	// LogDirsRefresh is how long log dir sizes are reused. 0 reads every
	// time.
	LogDirsRefresh time.Duration
	PartitionLevel bool
}

// MetricsSnapshot is one reading of a cluster for the kminion-style metrics.
// A part that could not be read is left empty and counted in Errors, so the
// rest is still exported.
type MetricsSnapshot struct {
	At        time.Time
	ClusterID string
	Version   string
	// Controller is -1 when unknown.
	Controller int32
	Brokers    []Broker

	// BrokerLogDirSize is keyed by broker id. TopicLogDirSize is only set
	// when every broker answered, as a partial sum would be misleading.
	BrokerLogDirSize map[int32]int64
	TopicLogDirSize  map[string]int64

	Topics []TopicMetrics
	Groups []GroupMetrics

	Errors []error
}

// OK reports whether every part was read.
func (s *MetricsSnapshot) OK() bool { return len(s.Errors) == 0 }

type TopicMetrics struct {
	Name              string
	Partitions        int
	ReplicationFactor int
	// Configs holds the asked-for config values: "nil" for an unset value
	// and "N/A" for one the broker did not return, as kminion writes them.
	Configs []string
	// LowSum and HighSum are only valid when Complete: every partition's
	// watermark was read.
	LowSum, HighSum int64
	Complete        bool
	// Low and High are per partition, set with PartitionLevel.
	Low, High map[int32]int64
}

type GroupMetrics struct {
	Name         string
	State        string
	Protocol     string
	ProtocolType string
	Coordinator  int32
	Members      int
	EmptyMembers int
	// TopicMembers and TopicAssigned count members and assigned partitions
	// per topic, from the members' assignments.
	TopicMembers  map[string]int
	TopicAssigned map[string]int
	// Lag and OffsetSum are per topic from committed offsets; PartitionLag
	// per topic and partition with PartitionLevel.
	Lag          map[string]int64
	OffsetSum    map[string]int64
	PartitionLag map[string]map[int32]int64
}

// metricsState keeps what the metrics reads reuse between snapshots: the
// slowly changing parts, read less often than the watermarks and lag.
type metricsState struct {
	// mu makes snapshots of one cluster run one at a time, so a slow
	// cluster cannot pile up reads.
	mu sync.Mutex

	// Each part keeps its last error too: a failed read is retried after
	// the same refresh, not on every snapshot (a missing ACL would
	// otherwise repeat the most expensive requests every interval), and
	// its error is reported on every snapshot until then, so
	// exporter_up does not flip between 0 and 1.
	version    string
	versionErr error
	versionAt  time.Time

	configs    map[string][]string
	configsErr error
	configsAt  time.Time

	logDirs    *logDirSizes
	logDirsErr error
	logDirsAt  time.Time
}

type logDirSizes struct {
	broker map[int32]int64
	topic  map[string]int64
}

// describeGroupsBatch bounds the groups in one describe, so a cluster with
// thousands of groups is not held in memory in one response with every
// member's assignment.
const describeGroupsBatch = 200

// MetricsSnapshot reads the cluster for the exported metrics. It fails only
// when the metadata, which every part needs, cannot be read. Snapshots of one
// cluster do not overlap; a caller waits for the running one.
func (c *Client) MetricsSnapshot(ctx context.Context, opts MetricsOptions) (*MetricsSnapshot, error) {
	st := &c.metricsState
	st.mu.Lock()
	defer st.mu.Unlock()

	meta, err := c.metadata(ctx)
	if err != nil {
		return nil, fmt.Errorf("metadata; %w", err)
	}

	now := time.Now()

	s := &MetricsSnapshot{
		At:         now,
		ClusterID:  meta.Cluster,
		Controller: meta.Controller,
		Brokers:    brokers(meta),
	}

	allowTopic := orAll(opts.TopicAllowed)

	// Watermarks are listed only for the topics that are exported: lag is
	// reported only for those too.
	topics := make(kadm.TopicsSet)
	for name, td := range meta.Topics {
		if td.Err != nil || !allowTopic(name) {
			continue
		}

		for p := range td.Partitions {
			topics.Add(name, p)
		}
	}

	var (
		mu sync.Mutex
		wg sync.WaitGroup

		starts, ends kadm.ListedOffsets
		groups       []GroupMetrics
		fetched      kadm.FetchOffsetsResponses
	)

	fail := func(part string, err error) {
		mu.Lock()
		defer mu.Unlock()

		s.Errors = append(s.Errors, fmt.Errorf("%s; %w", part, err))
	}

	wg.Go(func() { s.Version = c.metricsVersion(ctx, st, meta.Cluster, opts.InfoRefresh, now, fail) })

	if opts.Topics {
		wg.Go(func() { starts = c.listOffsetsAt(ctx, topics, -2, fail) })
	}

	if opts.Groups || opts.Topics {
		wg.Go(func() { ends = c.listOffsetsAt(ctx, topics, -1, fail) })
	}

	if opts.Topics && len(opts.TopicConfigs) > 0 {
		wg.Go(func() { c.metricsConfigs(ctx, st, slices.Collect(maps.Keys(topics)), opts, now, fail) })
	}

	if opts.LogDirs {
		wg.Go(func() { c.metricsLogDirs(ctx, st, s, opts.LogDirsRefresh, now, fail) })
	}

	if opts.Groups {
		wg.Go(func() {
			var err error
			if groups, fetched, err = c.metricsGroups(ctx, orAll(opts.GroupAllowed)); err != nil {
				fail("consumer groups", err)
			}
		})
	}

	wg.Wait()

	if opts.Topics {
		s.Topics = metricsTopics(meta, allowTopic, opts, starts, ends, st.configs, fail)
	}

	if opts.Groups {
		s.Groups = metricsLag(groups, fetched, allowTopic, ends, opts.PartitionLevel, fail)
	}

	return s, nil
}

func orAll(f func(string) bool) func(string) bool {
	if f == nil {
		return func(string) bool { return true }
	}

	return f
}

// listOffsetsAt lists the start (-2) or end (-1) offsets of the partitions,
// one request to each partition's leader. kadm's listing reads the metadata
// again first and fails entirely on one topic the console may not read; here
// the snapshot's partitions are used and such a topic only marks its own
// partitions, so a principal limited by ACLs costs no extra requests.
func (c *Client) listOffsetsAt(ctx context.Context, set kadm.TopicsSet, at int64, fail func(string, error)) kadm.ListedOffsets {
	out := make(kadm.ListedOffsets, len(set))
	if len(set) == 0 {
		return out
	}

	req := kmsg.NewPtrListOffsetsRequest()
	for topic, parts := range set {
		rt := kmsg.NewListOffsetsRequestTopic()
		rt.Topic = topic

		for p := range parts {
			rp := kmsg.NewListOffsetsRequestTopicPartition()
			rp.Partition = p
			rp.Timestamp = at
			rt.Partitions = append(rt.Partitions, rp)
		}

		req.Topics = append(req.Topics, rt)
	}

	var failed error

	for _, shard := range c.client.RequestSharded(ctx, req) {
		if shard.Err != nil {
			failed = shard.Err

			continue
		}

		resp := shard.Resp.(*kmsg.ListOffsetsResponse)
		for _, t := range resp.Topics {
			parts := out[t.Topic]
			if parts == nil {
				parts = map[int32]kadm.ListedOffset{}
				out[t.Topic] = parts
			}

			for _, p := range t.Partitions {
				parts[p.Partition] = kadm.ListedOffset{
					Topic:     t.Topic,
					Partition: p.Partition,
					Offset:    p.Offset,
					Err:       accessErr(kerr.ErrorForCode(p.ErrorCode)),
				}
			}
		}
	}

	// A failed broker leaves its partitions out: metricsTopics counts them
	// as incomplete. Only one error is kept, the rest are alike.
	if failed != nil {
		what := "list end offsets"
		if at == -2 {
			what = "list start offsets"
		}

		fail(what, failed)
	}

	return out
}

// metricsVersion guesses the Kafka version from a broker's API versions,
// read again only after refresh. Redpanda, whose API versions say nothing
// of its own version, is "redpanda", like kminion reports it.
func (c *Client) metricsVersion(ctx context.Context, st *metricsState, clusterID string, refresh time.Duration, now time.Time, fail func(string, error)) string {
	if strings.HasPrefix(clusterID, "redpanda.") {
		return "redpanda"
	}

	if !st.versionAt.IsZero() && now.Sub(st.versionAt) < refresh {
		if st.versionErr != nil {
			fail("api versions", st.versionErr)
		}

		return or(st.version, "unknown")
	}

	st.versionAt, st.versionErr = now, nil

	versions, err := c.admin.ApiVersions(ctx)
	if err == nil {
		err = errors.New("no broker answered")

		for _, v := range versions.Sorted() {
			if v.Err == nil {
				st.version, err = v.VersionGuess(), nil

				break
			}
		}
	}

	if err != nil {
		st.versionErr = err
		fail("api versions", err)
	}

	return or(st.version, "unknown")
}

func or(v, def string) string {
	if v != "" {
		return v
	}

	return def
}

// metricsConfigs reads the asked-for configs of the topics, only those keys,
// again after refresh and at once for topics not read yet.
func (c *Client) metricsConfigs(ctx context.Context, st *metricsState, topics []string, opts MetricsOptions, now time.Time, fail func(string, error)) {
	stale := st.configsAt.IsZero() || now.Sub(st.configsAt) >= opts.InfoRefresh

	read := topics
	if !stale {
		if st.configsErr != nil {
			// Not read again before the refresh, new topics neither: they
			// would fail the same way.
			fail("describe topic configs", st.configsErr)

			return
		}

		read = slices.DeleteFunc(slices.Clone(topics), func(t string) bool {
			_, ok := st.configs[t]

			return ok
		})
	}

	if len(read) == 0 {
		return
	}

	configs, err := c.topicConfigs(ctx, read, opts.TopicConfigs)
	if err != nil {
		fail("describe topic configs", err)
	}

	if !stale {
		if err != nil {
			st.configsErr = err
		}

		maps.Copy(st.configs, configs)

		return
	}

	next := make(map[string][]string, len(topics))
	for _, t := range topics {
		if v, ok := configs[t]; ok {
			next[t] = v
		} else if v, ok := st.configs[t]; ok {
			next[t] = v
		}
	}

	st.configs, st.configsErr, st.configsAt = next, err, now
}

// configsBatch bounds the topics in one describe configs request.
const configsBatch = 1000

// topicConfigs describes only the given config keys of the topics, in the
// order of keys: "nil" for an unset value, "N/A" for one not returned.
// Asking for the keys alone keeps the responses small; kadm asks for all.
func (c *Client) topicConfigs(ctx context.Context, topics, keys []string) (map[string][]string, error) {
	out := make(map[string][]string, len(topics))

	var errs []error

	for batch := range slices.Chunk(topics, configsBatch) {
		req := kmsg.NewPtrDescribeConfigsRequest()
		for _, t := range batch {
			r := kmsg.NewDescribeConfigsRequestResource()
			r.ResourceType = kmsg.ConfigResourceTypeTopic
			r.ResourceName = t
			r.ConfigNames = keys
			req.Resources = append(req.Resources, r)
		}

		resp, err := req.RequestWith(ctx, c.client)
		if err != nil {
			errs = append(errs, err)

			continue
		}

		for _, rc := range resp.Resources {
			if kerr.ErrorForCode(rc.ErrorCode) != nil {
				continue
			}

			values := make([]string, len(keys))
			for i := range values {
				values[i] = "N/A"
			}

			for _, cfg := range rc.Configs {
				if i := slices.Index(keys, cfg.Name); i >= 0 {
					values[i] = "nil"
					if cfg.Value != nil {
						values[i] = *cfg.Value
					}
				}
			}

			out[rc.ResourceName] = values
		}
	}

	if len(out) == 0 {
		return nil, errors.Join(errs...)
	}

	return out, errors.Join(errs...)
}

func (c *Client) metricsLogDirs(ctx context.Context, st *metricsState, s *MetricsSnapshot, refresh time.Duration, now time.Time, fail func(string, error)) {
	if st.logDirsAt.IsZero() || now.Sub(st.logDirsAt) >= refresh {
		sizes, err := c.readLogDirSizes(ctx)

		// A partial reading replaces an older one only for the broker
		// sizes: the older topic sizes stay until a complete one.
		if sizes != nil {
			if sizes.topic == nil && st.logDirs != nil {
				sizes.topic = st.logDirs.topic
			}

			st.logDirs = sizes
		}

		st.logDirsErr, st.logDirsAt = err, now
	}

	if st.logDirsErr != nil {
		fail("describe log dirs", st.logDirsErr)
	}

	if st.logDirs != nil {
		s.BrokerLogDirSize = st.logDirs.broker
		s.TopicLogDirSize = st.logDirs.topic
	}
}

// readLogDirSizes sums partition sizes per broker and per topic. The topic
// sums are left out unless every broker answered.
func (c *Client) readLogDirSizes(ctx context.Context) (*logDirSizes, error) {
	dirs, err := c.admin.DescribeAllLogDirs(ctx, nil)
	if err != nil {
		var se *kadm.ShardErrors
		if !errors.As(err, &se) || se.AllFailed {
			return nil, err
		}
	}

	complete := err == nil
	sizes := &logDirSizes{broker: map[int32]int64{}, topic: map[string]int64{}}

	dirs.Each(func(d kadm.DescribedLogDir) {
		if d.Err != nil {
			complete = false

			return
		}

		for topic, parts := range d.Topics {
			for _, p := range parts {
				sizes.broker[d.Broker] += p.Size
				sizes.topic[topic] += p.Size
			}
		}
	})

	if !complete {
		sizes.topic = nil
		if err == nil {
			err = errors.New("a log dir could not be described")
		}
	}

	return sizes, err
}

func metricsTopics(
	meta kadm.Metadata,
	allow func(string) bool,
	opts MetricsOptions,
	starts, ends kadm.ListedOffsets,
	configs map[string][]string,
	fail func(string, error),
) []TopicMetrics {
	var (
		out     []TopicMetrics
		missing int
		na      []string
	)

	for range opts.TopicConfigs {
		na = append(na, "N/A")
	}

	for _, td := range meta.Topics.Sorted() {
		if td.Err != nil || !allow(td.Topic) {
			continue
		}

		t := TopicMetrics{
			Name:              td.Topic,
			Partitions:        len(td.Partitions),
			ReplicationFactor: -1,
			Complete:          true,
			Configs:           na,
		}

		if v, ok := configs[td.Topic]; ok {
			t.Configs = v
		}

		if p, ok := td.Partitions[0]; ok {
			t.ReplicationFactor = len(p.Replicas)
		} else {
			for _, p := range td.Partitions {
				t.ReplicationFactor = len(p.Replicas)

				break
			}
		}

		if opts.PartitionLevel {
			t.Low = make(map[int32]int64, len(td.Partitions))
			t.High = make(map[int32]int64, len(td.Partitions))
		}

		for p := range td.Partitions {
			lo, okLo := starts.Lookup(td.Topic, p)
			hi, okHi := ends.Lookup(td.Topic, p)

			if okLo && lo.Err == nil {
				t.LowSum += lo.Offset
				if t.Low != nil {
					t.Low[p] = lo.Offset
				}
			} else {
				t.Complete = false
			}

			if okHi && hi.Err == nil {
				t.HighSum += hi.Offset
				if t.High != nil {
					t.High[p] = hi.Offset
				}
			} else {
				t.Complete = false
			}
		}

		if !t.Complete {
			missing++
		}

		out = append(out, t)
	}

	if missing > 0 {
		fail("list offsets", fmt.Errorf("watermarks of %d topics are incomplete", missing))
	}

	return out
}

// metricsGroups describes every allowed group and fetches its committed
// offsets, a batch at a time: state, members and the members' assignments.
// Lag is added by metricsLag.
func (c *Client) metricsGroups(ctx context.Context, allow func(string) bool) ([]GroupMetrics, kadm.FetchOffsetsResponses, error) {
	listed, err := c.admin.ListGroups(ctx)
	if err != nil {
		var se *kadm.ShardErrors
		if !errors.As(err, &se) || se.AllFailed {
			return nil, nil, fmt.Errorf("list groups; %w", err)
		}
	}

	names := make([]string, 0, len(listed))
	for name, lg := range listed {
		// Share and streams groups are not classic groups: describing them
		// this way fails, and they have no committed offsets to lag on.
		if lg.GroupType == "share" || lg.GroupType == "streams" {
			continue
		}

		if allow(name) {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	out := make([]GroupMetrics, 0, len(names))
	fetched := make(kadm.FetchOffsetsResponses, len(names))

	for batch := range slices.Chunk(names, describeGroupsBatch) {
		described, derr := c.describeGroups(ctx, batch...)
		if derr != nil {
			var se *kadm.ShardErrors
			if !errors.As(derr, &se) || se.AllFailed {
				err = errors.Join(err, fmt.Errorf("describe groups; %w", derr))

				continue
			}

			err = errors.Join(err, derr)
		}

		live := make([]string, 0, len(batch))

		for _, name := range batch {
			g, ok := described[name]
			// A group deleted between listing and describing is not a
			// failure.
			if !ok || errors.Is(g.Err, kerr.GroupIDNotFound) {
				continue
			}

			if g.Err != nil {
				// Brokers list every group to a principal that may
				// describe the cluster; the ones it may not describe are
				// left out, like refused topics.
				if errors.Is(g.Err, kerr.GroupAuthorizationFailed) {
					continue
				}

				err = errors.Join(err, fmt.Errorf("group %q; %w", name, g.Err))

				continue
			}

			out = append(out, groupMetrics(g))
			live = append(live, name)
		}

		if len(live) > 0 {
			maps.Copy(fetched, c.admin.FetchManyOffsets(ctx, live...))
		}
	}

	return out, fetched, err
}

func groupMetrics(g kadm.DescribedGroup) GroupMetrics {
	m := GroupMetrics{
		Name:          g.Group,
		State:         g.State,
		Protocol:      g.Protocol,
		ProtocolType:  g.ProtocolType,
		Coordinator:   g.Coordinator.NodeID,
		Members:       len(g.Members),
		TopicMembers:  map[string]int{},
		TopicAssigned: map[string]int{},
	}

	for _, member := range g.Members {
		a, ok := member.Assigned.AsConsumer()
		if !ok {
			// Connect and other protocols carry no topic assignment.
			continue
		}

		if len(a.Topics) == 0 {
			m.EmptyMembers++
		}

		for _, t := range a.Topics {
			topic := strings.ToValidUTF8(t.Topic, "\uFFFD")
			m.TopicMembers[topic]++
			m.TopicAssigned[topic] += len(t.Partitions)
		}
	}

	return m
}

// metricsLag adds each group's lag from its committed offsets, as kminion
// does in its admin API mode: every committed partition counts, whether or
// not a member is assigned to it, so Empty groups show their lag too. Lag is
// against the snapshot's end offsets, so only exported topics have it.
func metricsLag(
	groups []GroupMetrics,
	fetched kadm.FetchOffsetsResponses,
	allowTopic func(string) bool,
	ends kadm.ListedOffsets,
	partitionLevel bool,
	fail func(string, error),
) []GroupMetrics {
	var failed int

	for i := range groups {
		g := &groups[i]
		g.Lag = map[string]int64{}
		g.OffsetSum = map[string]int64{}
		if partitionLevel {
			g.PartitionLag = map[string]map[int32]int64{}
		}

		r, ok := fetched[g.Name]
		if !ok || r.Err != nil {
			failed++

			continue
		}

		r.Fetched.Each(func(o kadm.OffsetResponse) {
			if o.Err != nil || o.At < 0 || !allowTopic(o.Topic) {
				return
			}

			end, ok := ends.Lookup(o.Topic, o.Partition)
			if !ok || end.Err != nil {
				return
			}

			lag := max(end.Offset-o.At, 0)
			g.Lag[o.Topic] += lag
			g.OffsetSum[o.Topic] += o.At

			if g.PartitionLag != nil {
				if g.PartitionLag[o.Topic] == nil {
					g.PartitionLag[o.Topic] = map[int32]int64{}
				}

				g.PartitionLag[o.Topic][o.Partition] = lag
			}
		})
	}

	if failed > 0 {
		fail("fetch group offsets", fmt.Errorf("offsets of %d groups could not be read", failed))
	}

	return groups
}

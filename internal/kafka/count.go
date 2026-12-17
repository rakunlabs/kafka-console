package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// TopicCount is how many records a topic holds, read from offsets alone:
// no record is fetched, so it is cheap enough to poll.
type TopicCount struct {
	Topic string `json:"topic"`
	// Messages is the sum of high - low watermarks over the partitions whose
	// offsets could be read. On compacted or transactional topics it counts
	// offsets, so removed records and transaction markers are included.
	Messages int64 `json:"messages"`
	// Group is the consumer group asked about, if any.
	Group string `json:"group,omitempty"`
	// Unconsumed is how many retained records the group has not committed
	// yet; a partition it never committed counts in full. Set with group.
	Unconsumed *int64           `json:"unconsumed,omitempty"`
	Partitions []PartitionCount `json:"partitions"`
}

type PartitionCount struct {
	Partition int32 `json:"partition"`
	// Low is the first retained offset, High the next offset to be written.
	Low      int64 `json:"low"`
	High     int64 `json:"high"`
	Messages int64 `json:"messages"`
	// Committed is the group's committed offset; absent when it has none.
	Committed  *int64 `json:"committed,omitempty"`
	Unconsumed *int64 `json:"unconsumed,omitempty"`
	// Error says why this partition is left out of the totals.
	Error string `json:"error,omitempty"`
}

// CountMessages counts a topic's retained records and, with group, how many
// of them the group has not consumed yet.
func (c *Client) CountMessages(ctx context.Context, topic, group string) (*TopicCount, error) {
	_, d, err := c.topicDetail(ctx, topic)
	if err != nil {
		return nil, err
	}

	if group != "" {
		// Fetching offsets of a group that does not exist answers none,
		// which would count a typo as a group that has read nothing.
		if err := c.idleGroup(ctx, group, false); err != nil {
			if errors.Is(err, kerr.GroupAuthorizationFailed) {
				return nil, fmt.Errorf("group %q; %w", group, ErrNoGroupAccess)
			}

			return nil, err
		}
	}

	var (
		starts, ends     kadm.ListedOffsets
		committed        kadm.OffsetResponses
		errS, errE, errC error
		wg               sync.WaitGroup
	)

	wg.Go(func() { starts, errS = c.admin.ListStartOffsets(ctx, topic) })
	wg.Go(func() { ends, errE = c.admin.ListEndOffsets(ctx, topic) })
	if group != "" {
		wg.Go(func() { committed, errC = c.admin.FetchOffsets(ctx, group) })
	}
	wg.Wait()

	switch {
	case errS != nil:
		return nil, fmt.Errorf("list start offsets; %w", accessErr(errS))
	case errE != nil:
		return nil, fmt.Errorf("list end offsets; %w", accessErr(errE))
	case errC != nil:
		return nil, groupErr(group, errC)
	}

	out := &TopicCount{Topic: topic, Group: group, Partitions: []PartitionCount{}}

	var unconsumed int64

	for _, p := range d.Partitions.Sorted() {
		pc := PartitionCount{Partition: p.Partition}

		s, okS := starts.Lookup(topic, p.Partition)
		e, okE := ends.Lookup(topic, p.Partition)

		switch {
		case !okS || s.Err != nil || s.Offset < 0:
			pc.Error = offsetUnknown(p.Partition, "start offset", s.Err).Error()
		case !okE || e.Err != nil || e.Offset < 0:
			pc.Error = offsetUnknown(p.Partition, "end offset", e.Err).Error()
		default:
			pc.Low, pc.High = s.Offset, e.Offset
			pc.Messages = max(pc.High-pc.Low, 0)
			out.Messages += pc.Messages

			if group != "" {
				left := pc.Messages
				if o, ok := committed.Lookup(topic, p.Partition); ok && o.Err == nil && o.At >= 0 {
					at := o.At
					pc.Committed = &at
					left = pc.High - max(at, pc.Low)
				}

				left = max(left, 0)
				pc.Unconsumed = &left
				unconsumed += left
			}
		}

		out.Partitions = append(out.Partitions, pc)
	}

	if group != "" {
		out.Unconsumed = &unconsumed
	}

	return out, nil
}

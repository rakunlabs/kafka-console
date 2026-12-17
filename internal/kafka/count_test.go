package kafka

import (
	"errors"
	"testing"
	"time"
)

func TestCountMessages(t *testing.T) {
	c := fakeCluster(t, map[string]int32{"orders-dlq": 2})
	ctx := t.Context()

	seed(t, c, "orders-dlq", 0, 7, time.Now())
	seed(t, c, "orders-dlq", 1, 3, time.Now())

	got, err := c.CountMessages(ctx, "orders-dlq", "")
	if err != nil {
		t.Fatal(err)
	}

	if got.Messages != 10 || got.Unconsumed != nil || len(got.Partitions) != 2 {
		t.Fatalf("count = %+v", got)
	}

	if p := got.Partitions[0]; p.Partition != 0 || p.Low != 0 || p.High != 7 || p.Messages != 7 {
		t.Fatalf("partition 0 = %+v", p)
	}

	// The group read 5 of partition 0 and never committed on partition 1.
	if _, err := c.CreateGroup(ctx, CreateGroupRequest{Group: "reprocessor", Topic: "orders-dlq", Offsets: []PartitionOffset{{Partition: 0, Offset: 5}}}); err != nil {
		t.Fatal(err)
	}

	got, err = c.CountMessages(ctx, "orders-dlq", "reprocessor")
	if err != nil {
		t.Fatal(err)
	}

	if got.Messages != 10 || got.Unconsumed == nil || *got.Unconsumed != 5 {
		t.Fatalf("with group = %+v", got)
	}

	p0, p1 := got.Partitions[0], got.Partitions[1]
	if p0.Committed == nil || *p0.Committed != 5 || *p0.Unconsumed != 2 {
		t.Fatalf("partition 0 = %+v", p0)
	}

	if p1.Committed != nil || *p1.Unconsumed != 3 {
		t.Fatalf("partition 1 = %+v", p1)
	}

	if _, err := c.CountMessages(ctx, "nope", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown topic: %v", err)
	}

	// A typo in the group must not count as a group that read nothing.
	if _, err := c.CountMessages(ctx, "orders-dlq", "reprocesor"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown group: %v", err)
	}
}

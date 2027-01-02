package main

// The Kafka half of features/scheduling_journey.feature: the journey READS the integration topics of the three
// contexts and writes nothing. Every message is kept with the Kafka key it travelled under and the partition
// and offset it was read at (internal/schedjourney judges them), and every scan starts at the end offsets taken
// before the scenario's first write, so a long-lived broker's history is never read.

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/claudioed/warehouse-e2e/internal/schedjourney"
	"github.com/segmentio/kafka-go"
)

// schedTopicEnds returns the next offset of every partition of topic: the mark a later scan starts from.
func schedTopicEnds(topic string) (map[int]int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	broker := kafkaBrokerList()[0]
	conn, err := kafka.DialContext(ctx, "tcp", broker)
	if err != nil {
		return nil, fmt.Errorf("dial kafka %s: %w", broker, err)
	}
	parts, err := conn.ReadPartitions(topic)
	_ = conn.Close()
	if err != nil {
		return nil, fmt.Errorf("read partitions of %s (is the topic created? scripts/02-up-infra.sh runs cmd/ensure-topics): %w", topic, err)
	}
	if len(parts) == 0 {
		return nil, fmt.Errorf("topic %s has no partition", topic)
	}
	ends := map[int]int64{}
	for _, p := range parts {
		lc, err := kafka.DialLeader(ctx, "tcp", broker, topic, p.ID)
		if err != nil {
			return nil, fmt.Errorf("dial leader of %s/%d: %w", topic, p.ID, err)
		}
		_, last, err := lc.ReadOffsets()
		_ = lc.Close()
		if err != nil {
			return nil, fmt.Errorf("read offsets of %s/%d: %w", topic, p.ID, err)
		}
		ends[p.ID] = last
	}
	return ends, nil
}

// scanSchedTopic reads every partition of topic from the offsets in from (a partition absent from it from its first
// offset) up to the end it has when the call starts, with one plain reader per partition and no consumer group:
// nothing is committed and nobody's offsets are touched. A message that is not a CloudEvent is skipped (the
// contract check is the steps' job, on the messages they name), and the result is in partition then offset order.
func scanSchedTopic(topic string, from map[int]int64) ([]schedjourney.Event, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ends, err := schedTopicEnds(topic)
	if err != nil {
		return nil, err
	}
	parts := make([]int, 0, len(ends))
	for p := range ends {
		parts = append(parts, p)
	}
	sort.Ints(parts)
	var out []schedjourney.Event
	for _, p := range parts {
		start := from[p]
		if start >= ends[p] {
			continue
		}
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers: kafkaBrokerList(), Topic: topic, Partition: p,
			MinBytes: 1, MaxBytes: 10 << 20, MaxWait: 250 * time.Millisecond,
		})
		if err := r.SetOffset(start); err != nil {
			_ = r.Close()
			return nil, err
		}
		for {
			msg, err := r.ReadMessage(ctx)
			if err != nil {
				_ = r.Close()
				return nil, fmt.Errorf("read %s/%d: %w", topic, p, err)
			}
			if e, perr := schedjourney.Parse(topic, p, msg.Offset, msg.Key, msg.Value); perr == nil {
				out = append(out, e)
			}
			if msg.Offset >= ends[p]-1 {
				break
			}
		}
		_ = r.Close()
	}
	return out, nil
}

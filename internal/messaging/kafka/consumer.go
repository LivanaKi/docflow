package kafka

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// Handler processes one message. Returning nil means it can be committed.
type Handler func(ctx context.Context, value []byte) error

type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(brokers []string, groupID, topic string) *Consumer {
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:  brokers,
			GroupID:  groupID, // воркери з однаковим GroupID ділять партиції між собою
			Topic:    topic,
			MinBytes: 1,
			MaxBytes: 10e6,
		}),
	}
}

// Run reads messages until ctx is cancelled. Offsets are committed only after
// the handler finishes, so delivery is at-least-once.
func (c *Consumer) Run(ctx context.Context, h Handler) error {
	for {
		m, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}

			return fmt.Errorf("fetch message: %w", err)
		}

		c.handle(ctx, m, h)
		if ctx.Err() != nil {
			return nil
		}

		err = c.reader.CommitMessages(ctx, m)
		if err != nil {
			return fmt.Errorf("commit offset: %w", err)
		}
	}
}

// handle calls h with retries and exponential backoff. After the last attempt
// the message is logged and skipped, so one bad message cannot block the partition.
func (c *Consumer) handle(ctx context.Context, m kafka.Message, h Handler) {
	const maxAttempts = 3
	backoff := 200 * time.Millisecond

	for attempt := 1; ; attempt++ {
		err := h(ctx, m.Value)
		if err == nil {
			return
		}
		if attempt == maxAttempts || ctx.Err() != nil {
			log.Printf("giving up on message: partition=%d offset=%d err=%v", m.Partition, m.Offset, err)
			return
		}
		log.Printf("handler failed (attempt %d), retrying: %v", attempt, err)

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

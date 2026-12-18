package outbox

import (
	"context"
	"log"
	"time"

	"github.com/LivanaKi/docflow/internal/domain"
)

type Publisher interface {
	Publish(ctx context.Context, messages []domain.OutboxMessage) error
}

// Store is what Relay needs from storage.
type Store interface {
	PublishOutbox(ctx context.Context, limit int,
		publish func(context.Context, []domain.OutboxMessage) error) (int, error)
}

type Relay struct {
	store     Store
	publisher Publisher
	interval  time.Duration
	batchSize int
}

func NewRelay(
	store Store,
	publisher Publisher,
	interval time.Duration,
	batchSize int,
) *Relay {
	return &Relay{
		store:     store,
		publisher: publisher,
		interval:  interval,
		batchSize: batchSize,
	}
}

func (r *Relay) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil

		case <-ticker.C:
			_, err := r.store.PublishOutbox(
				ctx,
				r.batchSize,
				r.publisher.Publish,
			)
			if err != nil {
				log.Printf("outbox relay error: %v", err)
			}
		}
	}
}

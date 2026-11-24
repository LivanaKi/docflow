package outbox

import (
	"context"
	"log"
	"time"

	"github.com/LivanaKi/docflow/internal/domain"
	"github.com/LivanaKi/docflow/internal/storage/postgres"
)

type Publisher interface {
	Publish(ctx context.Context, messages []domain.OutboxMessage) error
}

type Relay struct {
	repository *postgres.Repository
	publisher  Publisher
	interval   time.Duration
	batchSize  int
}

func NewRelay(
	repository *postgres.Repository,
	publisher Publisher,
	interval time.Duration,
	batchSize int,
) *Relay {
	return &Relay{
		repository: repository,
		publisher:  publisher,
		interval:   interval,
		batchSize:  batchSize,
	}
}

func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			_, err := r.repository.PublishOutbox(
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

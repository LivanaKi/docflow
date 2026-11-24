//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/LivanaKi/docflow/internal/domain"
)

// newTestRepo starts a real PostgreSQL in Docker and returns a repository
// connected to it. The container is removed when the test finishes.
func newTestRepo(t *testing.T) *Repository {
	t.Helper()
	ctx := context.Background()

	ctr, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("docflow"),
		tcpostgres.WithUsername("docflow"),
		tcpostgres.WithPassword("docflow"),
		testcontainers.WithWaitStrategy(
			// Postgres пише цей рядок двічі: при init і при справжньому старті
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })

	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return New(pool)
}

// newConversion creates a valid pending conversion for tests.
func newConversion(t *testing.T, id, key string) domain.Conversion {
	t.Helper()
	// Truncate: Postgres зберігає час з точністю до мікросекунд, а Go — до наносекунд.
	// Без обрізання час, прочитаний з бази, не збігся б з оригіналом.
	now := time.Now().UTC().Truncate(time.Microsecond)

	c, err := domain.NewConversion(id, key, "https://example.com/a.docx", "pdf", now)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// newMessage creates an outbox message for the given conversion id.
func newMessage(id string) domain.OutboxMessage {
	return domain.OutboxMessage{
		Topic:   domain.TopicConversionRequested,
		Key:     id,
		Payload: []byte(`{"conversion_id":"` + id + `"}`),
	}
}

// publishNothing is a publish function that accepts messages and does nothing.
func publishNothing(context.Context, []domain.OutboxMessage) error { return nil }

func TestRepository_Integration(t *testing.T) {
	repo := newTestRepo(t)
	ctx := context.Background()

	// ПРИКЛАД (готовий): створення ідемпотентне і пише одну подію
	t.Run("create is idempotent and writes one outbox event", func(t *testing.T) {
		first, err := repo.CreateWithEvent(ctx, newConversion(t, "id-1", "key-1"), newMessage("id-1"))
		if err != nil {
			t.Fatal(err)
		}

		// Той самий ключ, але інший id — так буває, коли клієнт повторює запит
		second, err := repo.CreateWithEvent(ctx, newConversion(t, "id-2", "key-1"), newMessage("id-2"))
		if err != nil {
			t.Fatal(err)
		}
		if second.ID != first.ID {
			t.Fatalf("expected existing conversion %s, got %s", first.ID, second.ID)
		}

		// publish як "шпигун": запам'ятовує, що йому передали
		var published []domain.OutboxMessage
		n, err := repo.PublishOutbox(ctx, 10, func(_ context.Context, msgs []domain.OutboxMessage) error {
			published = msgs
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 || len(published) != 1 {
			t.Fatalf("expected 1 published message, got %d", n)
		}
		if published[0].Key != "id-1" {
			t.Errorf("published key = %q, want %q", published[0].Key, "id-1")
		}
	})

	t.Run("published messages are not sent again", func(t *testing.T) {
		var published []domain.OutboxMessage
		n, err := repo.PublishOutbox(ctx, 10, func(_ context.Context, msgs []domain.OutboxMessage) error {
			published = msgs
			return publishNothing(ctx, published)
		})
		if err != nil {
			t.Fatal(err)
		}
		if n != 0 || len(published) != 0 {
			t.Fatalf("expected 1 published message, got %d", n)
		}
	})

	t.Run("failed publish keeps messages in outbox", func(t *testing.T) {
		_, err := repo.CreateWithEvent(ctx, newConversion(t, "id-3", "key-3"), newMessage("id-1"))
		if err != nil {
			t.Fatal(err)
		}

		var published []domain.OutboxMessage
		n, err := repo.PublishOutbox(ctx, 10, func(_ context.Context, msgs []domain.OutboxMessage) error {
			published = msgs
			return errors.New("kafka is down")
		})
		if err == nil {
			t.Fatal(err)
		}

		n, err = repo.PublishOutbox(ctx, 10, func(_ context.Context, msgs []domain.OutboxMessage) error {
			published = msgs
			return publishNothing(ctx, published)
		})
		if n != 1 || len(published) != 1 {
			t.Fatalf("expected 1 published message, got %d", n)
		}
	})

	t.Run("get returns stored conversion", func(t *testing.T) {
		n, err := repo.Get(ctx, "id-1")
		if err != nil {
			t.Fatal(err)
		}

		if n.Status != domain.StatusPending {
			t.Fatalf("expected pending status, got %s", n.Status)
		}

		if n.TargetFormat != "pdf" {
			t.Fatalf("expected pdf format, got %s", n.TargetFormat)
		}
	})

	t.Run("get unknown id returns ErrNotFound", func(t *testing.T) {
		_, err := repo.Get(ctx, "missing")
		if !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})

	t.Run("update status uses optimistic check", func(t *testing.T) {
		c, err := repo.Get(ctx, "id-1")
		if err != nil {
			t.Fatal(err)
		}

		err = c.Start(time.Now().UTC())
		if err != nil {
			t.Fatal(err)
		}

		err = repo.UpdateStatus(ctx, c, domain.StatusPending)
		if err != nil {
			t.Fatal(err)
		}
		err = repo.UpdateStatus(ctx, c, domain.StatusPending)
		if !errors.Is(err, domain.ErrInvalidTransition) {
			t.Fatalf("expected ErrInvalidTransition, got %v", err)
		}

		stored, err := repo.Get(ctx, "id-1")
		if err != nil {
			t.Fatal(err)
		}

		if stored.Status != domain.StatusProcessing {
			t.Fatalf("status in db = %s, want %s", stored.Status, domain.StatusProcessing)
		}
	})
}

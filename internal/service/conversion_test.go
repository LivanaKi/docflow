package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/LivanaKi/docflow/internal/domain"
)

// memRepo is an in-memory Repository for tests: the same behaviour as Postgres,
// but data lives in maps.
type memRepo struct {
	mu     sync.Mutex
	byID   map[string]domain.Conversion
	byKey  map[string]string // idempotency_key → id
	outbox []domain.OutboxMessage
}

func newMemRepo() *memRepo {
	return &memRepo{byID: map[string]domain.Conversion{}, byKey: map[string]string{}}
}

func (r *memRepo) CreateWithEvent(_ context.Context, c domain.Conversion, msg domain.OutboxMessage) (domain.Conversion, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if id, ok := r.byKey[c.IdempotencyKey]; ok {
		return r.byID[id], nil // як ON CONFLICT DO NOTHING
	}
	r.byID[c.ID] = c
	r.byKey[c.IdempotencyKey] = c.ID
	r.outbox = append(r.outbox, msg)
	return c, nil
}

func (r *memRepo) UpdateStatus(_ context.Context, c domain.Conversion, from domain.Status) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.byID[c.ID]
	if !ok {
		return domain.ErrNotFound
	}
	if cur.Status != from {
		return domain.ErrInvalidTransition // як WHERE status = $from → 0 рядків
	}
	r.byID[c.ID] = c
	return nil
}

func (r *memRepo) Get(_ context.Context, id string) (domain.Conversion, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.byID[id]
	if !ok {
		return domain.Conversion{}, domain.ErrNotFound
	}
	return c, nil
}

// Перевірка під час компіляції: memRepo реалізує Repository.
var _ Repository = (*memRepo)(nil)

// newTestService створює сервіс з передбачуваними часом та ID.
func newTestService(repo Repository) *Conversions {
	n := 0
	return &Conversions{
		repo:  repo,
		now:   func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) },
		newID: func() string { n++; return fmt.Sprintf("id-%d", n) },
	}
}

func TestCreate(t *testing.T) {
	ctx := context.Background()

	t.Run("creates conversion and outbox event", func(t *testing.T) {
		repo := newMemRepo()
		svc := newTestService(repo)

		c, err := svc.Create(ctx, "https://example.com/a.docx", "pdf", "key-1")
		if err != nil {
			t.Fatal(err)
		}

		if c.ID != "id-1" || c.Status != domain.StatusPending {
			t.Fatalf("invalid conversion created")
		}

		if len(repo.outbox) != 1 {
			t.Fatalf("invalid outbox size: %d", len(repo.outbox))
		}

		if repo.outbox[0].Topic != domain.TopicConversionRequested {
			t.Fatalf("topic = %q, want %q", repo.outbox[0].Topic, domain.TopicConversionRequested)
		}
		if repo.outbox[0].Key != c.ID {
			t.Fatalf("key = %q, want %q", repo.outbox[0].Key, c.ID)
		}
	})

	t.Run("same key and same input returns existing conversion", func(t *testing.T) {
		repo := newMemRepo()
		svc := newTestService(repo)

		n, err := svc.Create(ctx, "https://example.com/a.docx", "pdf", "key-1")
		if err != nil {
			t.Fatal(err)
		}

		c, err := svc.Create(ctx, "https://example.com/a.docx", "pdf", "key-1")
		if err != nil {
			t.Fatal(err)
		}

		if n.ID != c.ID || len(repo.outbox) != 1 {
			t.Fatalf("invalid outbox size: %d", len(repo.outbox))
		}
	})

	t.Run("same key with different input is a conflict", func(t *testing.T) {
		repo := newMemRepo()
		svc := newTestService(repo)

		_, err := svc.Create(ctx, "https://example.com/a.docx", "pdf", "key-1")
		if err != nil {
			t.Fatal(err)
		}

		_, err = svc.Create(ctx, "https://example.com/a.docx", "docx", "key-1")
		if !errors.Is(err, domain.ErrIdempotencyConflict) {
			t.Fatal("expected ErrIdempotencyConflict")
		}
	})

	t.Run("same key with differently cased format is not a conflict", func(t *testing.T) {
		repo := newMemRepo()
		svc := newTestService(repo)

		first, err := svc.Create(ctx, "https://example.com/a.docx", "pdf", "key-1")
		if err != nil {
			t.Fatal(err)
		}

		second, err := svc.Create(ctx, "https://example.com/a.docx", "PDF", "key-1")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if second.ID != first.ID {
			t.Fatalf("expected the same conversion %s, got %s", first.ID, second.ID)
		}
	})

	t.Run("empty idempotency key is invalid", func(t *testing.T) {
		repo := newMemRepo()
		svc := newTestService(repo)

		_, err := svc.Create(ctx, "https://example.com/a.docx", "pdf", " ")
		if !errors.Is(err, domain.ErrInvalidInput) {
			t.Fatal(err)
		}
		if len(repo.outbox) != 0 {
			t.Fatalf("nothing must be saved, got %d outbox messages", len(repo.outbox))
		}
	})

	t.Run("invalid url is rejected before saving", func(t *testing.T) {
		repo := newMemRepo()
		svc := newTestService(repo)

		_, err := svc.Create(ctx, "not-a-url", "pdf", "key-1")
		if !errors.Is(err, domain.ErrInvalidInput) {
			t.Fatal(err)
		}
		if len(repo.outbox) != 0 {
			t.Fatalf("nothing must be saved, got %d outbox messages", len(repo.outbox))
		}
	})
}

func TestGet(t *testing.T) {
	ctx := context.Background()

	t.Run("the existing task returns", func(t *testing.T) {
		repo := newMemRepo()
		svc := newTestService(repo)

		n, err := svc.Create(ctx, "https://example.com/a.docx", "pdf", "key-1")
		if err != nil {
			t.Fatal(err)
		}

		s, err := svc.Get(ctx, n.ID)
		if err != nil {
			t.Fatal(err)
		}

		if s.ID != n.ID || len(repo.outbox) != 1 {
			t.Fatalf("invalid outbox size: %d", len(repo.outbox))
		}
	})

	t.Run("unknown ID", func(t *testing.T) {
		repo := newMemRepo()
		svc := newTestService(repo)

		_, err := svc.Create(ctx, "https://example.com/a.docx", "pdf", "key-1")
		if err != nil {
			t.Fatal(err)
		}

		_, err = svc.Get(ctx, "not-a-id")
		if !errors.Is(err, domain.ErrNotFound) {
			t.Fatal(err)
		}
	})

	t.Run("empty id", func(t *testing.T) {
		repo := newMemRepo()
		svc := newTestService(repo)

		_, err := svc.Create(ctx, "https://example.com/a.docx", "pdf", "key-1")
		if err != nil {
			t.Fatal(err)
		}

		_, err = svc.Get(ctx, " ")
		if !errors.Is(err, domain.ErrInvalidInput) {
			t.Fatal(err)
		}
	})
}

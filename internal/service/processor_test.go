package service

import (
	"context"
	"errors"
	"testing"

	"github.com/LivanaKi/docflow/internal/domain"
)

// stubConverter returns a fixed result and counts calls.
type stubConverter struct {
	result string
	err    error
	calls  int
}

func (s *stubConverter) Convert(context.Context, string, string) (string, error) {
	s.calls++
	return s.result, s.err
}

var _ ProcessorRepository = (*memRepo)(nil)

// seed creates a pending conversion in repo and returns its id.
func seed(t *testing.T, repo *memRepo) string {
	t.Helper()
	c, err := newTestService(repo).Create(context.Background(), "https://example.com/a.docx", "pdf", "key-1")
	if err != nil {
		t.Fatal(err)
	}
	return c.ID
}

func TestProcess(t *testing.T) {
	ctx := context.Background()

	t.Run("successful conversion completes the job", func(t *testing.T) {
		repo := newMemRepo()
		id := seed(t, repo)
		conv := &stubConverter{result: "https://storage/result.pdf"}
		p := NewProcessor(repo, conv)

		if err := p.Process(ctx, domain.ConversionRequested{ConversionID: id}); err != nil {
			t.Fatal(err)
		}

		got, _ := repo.Get(ctx, id)
		if got.Status != domain.StatusCompleted {
			t.Fatalf("status = %s, want %s", got.Status, domain.StatusCompleted)
		}
		if got.ResultURL != "https://storage/result.pdf" {
			t.Fatalf("result = %s, want %s", got.ResultURL, "https://storage/result.pdf")
		}
		if conv.calls != 1 {
			t.Fatalf("calls = %d, want %d", conv.calls, 1)
		}
	})

	t.Run("converter error marks the job as failed", func(t *testing.T) {
		conv := &stubConverter{err: errors.New("corrupted file")}
		repo := newMemRepo()
		id := seed(t, repo)
		p := NewProcessor(repo, conv)

		if err := p.Process(ctx, domain.ConversionRequested{ConversionID: id}); err != nil {
			t.Fatal(err)
		}

		got, err := repo.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != domain.StatusFailed {
			t.Fatalf("status = %s, want %s", got.Status, domain.StatusFailed)
		}
		if got.Error != "corrupted file" {
			t.Fatalf("error = %q, want %q", got.Error, "corrupted file")
		}
	})

	t.Run("duplicate event for a completed job is skipped", func(t *testing.T) {
		repo := newMemRepo()
		id := seed(t, repo)
		conv := &stubConverter{result: "https://storage/result.pdf"}
		p := NewProcessor(repo, conv)
		ev := domain.ConversionRequested{ConversionID: id}

		if err := p.Process(ctx, ev); err != nil {
			t.Fatal(err)
		}

		if err := p.Process(ctx, ev); err != nil {
			t.Fatalf("duplicate must be skipped without error, got %v", err)
		}

		if conv.calls != 1 {
			t.Fatalf("converter calls = %d, want 1", conv.calls)
		}
	})

	t.Run("event for unknown conversion is skipped", func(t *testing.T) {
		// Arrange: порожній репозиторій, без seed
		repo := newMemRepo()
		conv := &stubConverter{}
		p := NewProcessor(repo, conv)
		ev := domain.ConversionRequested{ConversionID: "missing"}

		if err := p.Process(ctx, ev); err != nil {
			t.Fatal(err)
		}

		if conv.calls != 0 {
			t.Fatalf("converter calls = %d, want 0", conv.calls)
		}
	})
}

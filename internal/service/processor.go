package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/LivanaKi/docflow/internal/domain"
)

// ProcessorRepository is what Processor needs from storage.
type ProcessorRepository interface {
	Get(ctx context.Context, id string) (domain.Conversion, error)
	UpdateStatus(ctx context.Context, c domain.Conversion, from domain.Status) error
}

type Converter interface {
	Convert(ctx context.Context, sourceURL, targetFormat string) (resultURL string, err error)
}

// Processor runs conversions for events received from Kafka.
type Processor struct {
	repo ProcessorRepository
	conv Converter
	now  func() time.Time
}

func NewProcessor(repo ProcessorRepository, conv Converter) *Processor {
	return &Processor{repo: repo, conv: conv, now: time.Now}
}

// Process is idempotent: the same event can arrive several times or reach
// two workers at once. Returning nil means "the message may be committed".
func (p *Processor) Process(ctx context.Context, ev domain.ConversionRequested) error {
	c, err := p.repo.Get(ctx, ev.ConversionID)
	if errors.Is(err, domain.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get conversion: %w", err)
	}

	if c.Status != domain.StatusPending {
		return nil
	}

	err = c.Start(p.now().UTC())
	if err != nil {
		return fmt.Errorf("start conversion: %w", err)
	}

	err = p.repo.UpdateStatus(ctx, c, domain.StatusPending)
	if errors.Is(err, domain.ErrInvalidTransition) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("mark processing: %w", err)
	}

	resultURL, convErr := p.conv.Convert(ctx, c.SourceURL, c.TargetFormat)
	if ctx.Err() != nil {
		return ctx.Err()
	}

	if convErr != nil {
		err = c.Fail(convErr.Error(), p.now().UTC())
		if err != nil {
			return fmt.Errorf("fail conversion: %w", err)
		}
	} else {
		err = c.Complete(resultURL, p.now().UTC())
		if err != nil {
			return fmt.Errorf("complete conversion: %w", err)
		}
	}

	err = p.repo.UpdateStatus(ctx, c, domain.StatusProcessing)
	if err != nil {
		return fmt.Errorf("save result: %w", err)
	}

	return nil
}

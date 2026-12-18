// Package converter contains document converters.
package converter

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"
)

// Fake pretends to convert a document: it waits and returns a fake result URL.
// It respects ctx: if the worker is shutting down, conversion stops immediately.
type Fake struct {
	Delay time.Duration
}

func (f Fake) Convert(ctx context.Context, sourceURL, targetFormat string) (string, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(f.Delay):
	}

	sum := sha256.Sum256([]byte(sourceURL))
	return fmt.Sprintf("https://storage.example.com/converted/%x.%s", sum[:8], targetFormat), nil
}

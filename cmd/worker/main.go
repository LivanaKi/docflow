package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/LivanaKi/docflow/internal/converter"
	"github.com/LivanaKi/docflow/internal/domain"
	kafkamsg "github.com/LivanaKi/docflow/internal/messaging/kafka"
	"github.com/LivanaKi/docflow/internal/service"
	"github.com/LivanaKi/docflow/internal/storage/postgres"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	brokerAddress := os.Getenv("KAFKA_BROKER")
	if brokerAddress == "" {
		brokerAddress = "localhost:9092"
	}

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	repository := postgres.New(pool)
	processor := service.NewProcessor(repository, converter.Fake{Delay: 2 * time.Second})

	consumer := kafkamsg.NewConsumer([]string{brokerAddress}, "docflow-worker", domain.TopicConversionRequested)
	defer consumer.Close()

	log.Println("Worker started")

	return consumer.Run(ctx, func(ctx context.Context, value []byte) error {
		var ev domain.ConversionRequested
		if err := json.Unmarshal(value, &ev); err != nil {
			// Зламаний JSON не виправиться від повторів: логуємо і пропускаємо.
			log.Printf("skip malformed message: %v", err)
			return nil
		}

		log.Printf("processing conversion %s", ev.ConversionID)
		return processor.Process(ctx, ev)
	})
}

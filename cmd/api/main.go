package main

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	kafkapublisher "github.com/LivanaKi/docflow/internal/messaging/kafka"
	"github.com/LivanaKi/docflow/internal/messaging/outbox"
	"github.com/LivanaKi/docflow/internal/service"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/reflection"

	docflowv1 "github.com/LivanaKi/docflow/gen/docflow/v1"
	"github.com/LivanaKi/docflow/internal/storage/postgres"
	appgrpc "github.com/LivanaKi/docflow/internal/transport/grpc"

	"google.golang.org/grpc"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		return err
	}

	log.Println("Connected to PostgreSQL")

	if err := postgres.Migrate(ctx, pool); err != nil {
		return err
	}

	log.Println("Database migration completed")

	repository := postgres.New(pool)

	brokerAddress := os.Getenv("KAFKA_BROKER")
	if brokerAddress == "" {
		brokerAddress = "localhost:9092"
	}

	publisher := kafkapublisher.NewPublisher([]string{brokerAddress})
	defer publisher.Close()

	relay := outbox.NewRelay(
		repository,
		publisher,
		2*time.Second,
		100,
	)

	go relay.Run(ctx)

	log.Println("Outbox relay started")

	conversions := service.NewConversions(repository)
	conversionServer := appgrpc.NewConversionServer(conversions)

	server := grpc.NewServer()

	docflowv1.RegisterConversionServiceServer(
		server,
		conversionServer,
	)

	reflection.Register(server)

	address := os.Getenv("GRPC_ADDR")
	if address == "" {
		address = ":50051"
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()

	log.Printf("gRPC server listening on %s", address)

	serveErr := make(chan error, 1)

	go func() {
		serveErr <- server.Serve(listener)
	}()

	select {
	case <-ctx.Done():
		log.Println("Shutting down gRPC server...")
		server.GracefulStop()
		return nil

	case err := <-serveErr:
		if errors.Is(err, grpc.ErrServerStopped) {
			return nil
		}
		return err
	}
}

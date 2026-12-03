package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/apache/cassandra-gocql-driver/v2"

	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/repository/cassandra"
	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/service"
	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/transport/kafka"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	if err := run(ctx, logger); err != nil {
		logger.Error("consumer stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	broker := os.Getenv("KAFKA_BROKER")
	cassandraHost := os.Getenv("CASSANDRA_HOST")
	if broker == "" || cassandraHost == "" {
		return errors.New("KAFKA_BROKER and CASSANDRA_HOST are required")
	}

	cluster := gocql.NewCluster(cassandraHost)
	cluster.Consistency = gocql.One
	session, err := cluster.CreateSession()
	if err != nil {
		return fmt.Errorf("connect to Cassandra: %w", err)
	}
	defer session.Close()

	handler := service.NewInventoryService(
		cassandra.NewInventoryRepository(session),
		cassandra.NewOrderRepository(session),
		cassandra.NewProcessedEventRepository(session),
	)
	logger.Info("consumer process started")
	return kafka.Consume(ctx, broker, logger, handler.Handle)
}

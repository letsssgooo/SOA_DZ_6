package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/service"
)

const (
	operationAttempts = 3
	operationTimeout  = 5 * time.Second
	retryDelay        = 500 * time.Millisecond
)

func Consume(ctx context.Context, broker string, logger *slog.Logger, handle func(context.Context, service.WarehouseEvent) error) error {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumeTopics("warehouse-events"),
		kgo.ConsumerGroup("warehouse-state-consumer"),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.BlockRebalanceOnPoll(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(operationTimeout),
		kgo.AllowIdempotentProduceCancellation(),
	)
	if err != nil {
		return fmt.Errorf("create Kafka consumer: %w", err)
	}
	defer client.CloseAllowingRebalance()

	for {
		fetches := client.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			return nil
		}
		if err := fetches.Err(); err != nil {
			return fmt.Errorf("read Kafka messages: %w", err)
		}

		for records := fetches.RecordIter(); !records.Done(); {
			record := records.Next()
			if err := processRecord(ctx, client, logger, record, handle); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("process Kafka message at partition %d offset %d: %w", record.Partition, record.Offset, err)
			}
			if err := client.CommitRecords(ctx, record); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("commit Kafka message at partition %d offset %d: %w", record.Partition, record.Offset, err)
			}
		}
		client.AllowRebalance()
	}
}

func processRecord(ctx context.Context, client *kgo.Client, logger *slog.Logger, record *kgo.Record, handle func(context.Context, service.WarehouseEvent) error) error {
	var event service.WarehouseEvent
	if err := json.Unmarshal(record.Value, &event); err != nil {
		return publishDeadLetter(ctx, client, logger, record, errorCodeDecode, err)
	}

	err := retryOperation(ctx, func(attemptCtx context.Context) error {
		return handle(attemptCtx, event)
	})
	if err != nil {
		var rejection *service.EventRejection
		if errors.As(err, &rejection) {
			return publishDeadLetter(ctx, client, logger, record, rejection.Code, rejection)
		}
		return fmt.Errorf("handle warehouse event: %w", err)
	}
	logger.InfoContext(ctx, "warehouse event processed",
		"event_id", event.EventID,
		"event_type", event.EventType,
		"offset", record.Offset,
		"partition", record.Partition,
	)
	return nil
}

func retryOperation(ctx context.Context, run func(context.Context) error) error {
	var err error
	for attempt := 0; attempt < operationAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryDelay):
			}
		}

		attemptCtx, cancel := context.WithTimeout(ctx, operationTimeout)
		err = run(attemptCtx)
		cancel()

		var rejection *service.EventRejection
		if err == nil || errors.As(err, &rejection) {
			return err
		}
	}
	return fmt.Errorf("after %d attempts: %w", operationAttempts, err)
}

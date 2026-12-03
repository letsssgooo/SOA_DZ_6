package kafka

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	deadLetterTopic = "warehouse-events-dlq"
	errorCodeDecode = "DECODE_ERROR"
	base64Encoding  = "base64"
)

type deadLetterMetadata struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
}

type deadLetter struct {
	OriginalEvent         any                `json:"original_event"`
	OriginalEventEncoding string             `json:"original_event_encoding,omitempty"`
	ErrorReason           string             `json:"error_reason"`
	ErrorCode             string             `json:"error_code"`
	FailedAt              time.Time          `json:"failed_at"`
	Metadata              deadLetterMetadata `json:"kafka_metadata"`
}

func publishDeadLetter(ctx context.Context, client *kgo.Client, logger *slog.Logger, record *kgo.Record, code string, cause error) error {
	payload, err := encodeDeadLetter(record, code, cause)
	if err != nil {
		return fmt.Errorf("encode dead letter: %w", err)
	}
	err = retryOperation(ctx, func(attemptCtx context.Context) error {
		return client.ProduceSync(attemptCtx, &kgo.Record{Topic: deadLetterTopic, Value: payload}).FirstErr()
	})
	if err != nil {
		return fmt.Errorf("publish to %s: %w", deadLetterTopic, err)
	}
	logger.WarnContext(ctx, "warehouse event sent to dead letter queue",
		"error_code", code,
		"offset", record.Offset,
		"partition", record.Partition,
	)
	return nil
}

func encodeDeadLetter(record *kgo.Record, code string, cause error) ([]byte, error) {
	entry := deadLetter{
		OriginalEvent: json.RawMessage(record.Value),
		ErrorReason:   cause.Error(),
		ErrorCode:     code,
		FailedAt:      time.Now().UTC(),
		Metadata:      deadLetterMetadata{Partition: record.Partition, Offset: record.Offset},
	}
	if !json.Valid(record.Value) {
		entry.OriginalEvent = base64.StdEncoding.EncodeToString(record.Value)
		entry.OriginalEventEncoding = base64Encoding
	}
	return json.Marshal(entry)
}

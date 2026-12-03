package cassandra

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/apache/cassandra-gocql-driver/v2"

	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/service"
)

type ProcessedEventRepository struct {
	session *gocql.Session
}

func NewProcessedEventRepository(session *gocql.Session) *ProcessedEventRepository {
	return &ProcessedEventRepository{session: session}
}

func (r *ProcessedEventRepository) Find(ctx context.Context, eventID string) (service.ProcessedEvent, bool, error) {
	const readEvent = `SELECT status, changes FROM warehouse.processed_events WHERE event_id = ?`
	var entry service.ProcessedEvent
	var changes string
	err := r.session.Query(readEvent, eventID).ScanContext(ctx, &entry.Status, &changes)
	if errors.Is(err, gocql.ErrNotFound) {
		return service.ProcessedEvent{}, false, nil
	}
	if err != nil {
		return service.ProcessedEvent{}, false, fmt.Errorf("read event %q: %w", eventID, err)
	}
	if entry.Status == service.EventStatusPending {
		if err := json.Unmarshal([]byte(changes), &entry.Changes); err != nil {
			return service.ProcessedEvent{}, false, fmt.Errorf("decode changes for event %q: %w", eventID, err)
		}
	}
	return entry, true, nil
}

func (r *ProcessedEventRepository) SavePending(ctx context.Context, eventID string, changes service.EventChanges) (service.ProcessedEvent, error) {
	const insertEvent = `INSERT INTO warehouse.processed_events (event_id, status, changes)
		VALUES (?, ?, ?) IF NOT EXISTS`
	encoded, err := json.Marshal(changes)
	if err != nil {
		return service.ProcessedEvent{}, fmt.Errorf("encode changes for event %q: %w", eventID, err)
	}

	applied, err := r.session.Query(insertEvent, eventID, service.EventStatusPending, string(encoded)).
		MapScanCASContext(ctx, make(map[string]any))
	if err != nil {
		return service.ProcessedEvent{}, fmt.Errorf("save pending event %q: %w", eventID, err)
	}
	if applied {
		return service.ProcessedEvent{Status: service.EventStatusPending, Changes: changes}, nil
	}

	entry, found, err := r.Find(ctx, eventID)
	if err != nil {
		return service.ProcessedEvent{}, err
	}
	if !found {
		return service.ProcessedEvent{}, fmt.Errorf("event %q disappeared after conditional insert", eventID)
	}
	return entry, nil
}

func (r *ProcessedEventRepository) MarkProcessed(ctx context.Context, eventID string) error {
	const updateEvent = `UPDATE warehouse.processed_events SET status = ?
		WHERE event_id = ? IF status = ?`

	current := make(map[string]any)
	applied, err := r.session.Query(updateEvent, service.EventStatusProcessed, eventID, service.EventStatusPending).
		MapScanCASContext(ctx, current)
	if err != nil {
		return fmt.Errorf("mark event %q as processed: %w", eventID, err)
	}
	if !applied && current["status"] != service.EventStatusProcessed {
		return fmt.Errorf("event %q cannot be marked as processed", eventID)
	}
	return nil
}

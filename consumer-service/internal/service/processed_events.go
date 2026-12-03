package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const (
	EventStatusPending   = "PENDING"
	EventStatusProcessed = "PROCESSED"
)

type EventChanges struct {
	Stock          []StockBalance `json:"stock"`
	ProductTotals  []ProductTotal `json:"product_totals,omitempty"`
	Order          *Order         `json:"order,omitempty"`
	EventTimestamp time.Time      `json:"event_timestamp,omitzero"`
	WriteTimestamp int64          `json:"write_timestamp"`
	SkipReason     string         `json:"skip_reason,omitempty"`
}

type ProcessedEvent struct {
	Status  string
	Changes EventChanges
}

type ProcessedEventRepository interface {
	Find(ctx context.Context, eventID string) (ProcessedEvent, bool, error)
	SavePending(ctx context.Context, eventID string, changes EventChanges) (ProcessedEvent, error)
	MarkProcessed(ctx context.Context, eventID string) error
}

func (s *InventoryService) Handle(ctx context.Context, event WarehouseEvent) error {
	if event.EventID == "" {
		return &EventRejection{Code: EventErrorValidation, err: errors.New("event_id is required")}
	}

	entry, found, err := s.events.Find(ctx, event.EventID)
	if err != nil {
		return err
	}
	if !found {
		changes, err := s.planEvent(ctx, event)
		if err != nil {
			return err
		}
		if changes.SkipReason == "" {
			changes.WriteTimestamp = time.Now().UnixMicro()
		}
		entry, err = s.events.SavePending(ctx, event.EventID, changes)
		if err != nil {
			return err
		}
	}

	switch entry.Status {
	case EventStatusProcessed:
		return nil
	case EventStatusPending:
		if entry.Changes.SkipReason == "" {
			if err := s.inventory.ApplyChanges(ctx, entry.Changes); err != nil {
				return err
			}
		}
		if err := s.events.MarkProcessed(ctx, event.EventID); err != nil {
			return err
		}
		if entry.Changes.SkipReason != "" {
			slog.InfoContext(ctx, "warehouse event skipped",
				"event_id", event.EventID,
				"event_type", event.EventType,
				"reason", entry.Changes.SkipReason,
			)
		}
		return nil
	default:
		return fmt.Errorf("event %q has an unknown status %q", event.EventID, entry.Status)
	}
}

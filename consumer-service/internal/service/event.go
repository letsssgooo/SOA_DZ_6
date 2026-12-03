package service

import (
	"errors"
	"fmt"
	"time"
)

const (
	EventTypeProductReceived  = "PRODUCT_RECEIVED"
	EventTypeProductShipped   = "PRODUCT_SHIPPED"
	EventTypeProductMoved     = "PRODUCT_MOVED"
	EventTypeProductReserved  = "PRODUCT_RESERVED"
	EventTypeProductReleased  = "PRODUCT_RELEASED"
	EventTypeInventoryCounted = "INVENTORY_COUNTED"
	EventTypeOrderCreated     = "ORDER_CREATED"
	EventTypeOrderCompleted   = "ORDER_COMPLETED"
)

type WarehouseEvent struct {
	EventID         string      `json:"event_id"`
	EventType       string      `json:"event_type"`
	Timestamp       time.Time   `json:"timestamp"`
	ProductID       string      `json:"product_id"`
	ZoneID          string      `json:"zone_id"`
	Quantity        int32       `json:"quantity"`
	FromZoneID      string      `json:"from_zone_id,omitempty"`
	ToZoneID        string      `json:"to_zone_id,omitempty"`
	CountedQuantity *int32      `json:"counted_quantity,omitempty"`
	OrderID         string      `json:"order_id,omitempty"`
	Items           []OrderItem `json:"items,omitempty"`
}

type OrderItem struct {
	ProductID string `json:"product_id" cql:"product_id"`
	ZoneID    string `json:"zone_id" cql:"zone_id"`
	Quantity  int32  `json:"quantity" cql:"quantity"`
}

func (event WarehouseEvent) validate() error {
	if event.Timestamp.IsZero() {
		return errors.New("timestamp is required")
	}

	switch event.EventType {
	case EventTypeProductReceived, EventTypeProductShipped, EventTypeProductReserved, EventTypeProductReleased:
		if event.ProductID == "" || event.ZoneID == "" {
			return errors.New("product_id and zone_id are required")
		}
		if event.Quantity <= 0 {
			return fmt.Errorf("quantity must be positive, got %d", event.Quantity)
		}
	case EventTypeProductMoved:
		if event.ProductID == "" || event.FromZoneID == "" || event.ToZoneID == "" {
			return errors.New("product_id, from_zone_id and to_zone_id are required")
		}
		if event.FromZoneID == event.ToZoneID {
			return errors.New("from_zone_id and to_zone_id must be different")
		}
		if event.Quantity <= 0 {
			return fmt.Errorf("quantity must be positive, got %d", event.Quantity)
		}
	case EventTypeInventoryCounted:
		if event.ProductID == "" || event.ZoneID == "" {
			return errors.New("product_id and zone_id are required")
		}
		if event.CountedQuantity == nil || *event.CountedQuantity < 0 {
			return errors.New("counted_quantity is required and must be non-negative")
		}
	case EventTypeOrderCreated:
		if event.OrderID == "" || len(event.Items) == 0 {
			return errors.New("order_id and at least one order item are required")
		}
		for i, item := range event.Items {
			if item.ProductID == "" || item.ZoneID == "" || item.Quantity <= 0 {
				return fmt.Errorf("item %d requires product_id, zone_id and a positive quantity", i+1)
			}
		}
	case EventTypeOrderCompleted:
		if event.OrderID == "" {
			return errors.New("order_id is required")
		}
	default:
		return fmt.Errorf("unsupported event type %q", event.EventType)
	}
	return nil
}

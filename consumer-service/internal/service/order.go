package service

import (
	"context"
	"fmt"
	"time"
)

const (
	OrderStatusCreated   = "CREATED"
	OrderStatusCompleted = "COMPLETED"
)

type Order struct {
	ID          string      `json:"order_id"`
	Status      string      `json:"status"`
	Items       []OrderItem `json:"items"`
	LastEventAt time.Time   `json:"-"`
}

type OrderRepository interface {
	Find(ctx context.Context, orderID string) (Order, bool, error)
}

func (s *InventoryService) planOrderChange(ctx context.Context, event WarehouseEvent, eventTime time.Time) (EventChanges, error) {
	order, exists, err := s.orders.Find(ctx, event.OrderID)
	if err != nil {
		return EventChanges{}, err
	}

	if exists && !eventTime.After(order.LastEventAt) {
		return EventChanges{SkipReason: fmt.Sprintf("event timestamp is not newer than the last event for order %q", event.OrderID)}, nil
	}
	creating := event.EventType == EventTypeOrderCreated
	if !creating && !exists {
		return EventChanges{SkipReason: fmt.Sprintf("order %q has not been created", event.OrderID)}, nil
	}

	items := order.Items
	if creating {
		items = event.Items
	}
	stockChanges := orderStockChanges(items, creating)
	balancesByProduct, skipReason, err := s.checkStockChanges(ctx, eventTime, stockChanges)
	if err != nil || skipReason != "" {
		return EventChanges{SkipReason: skipReason}, err
	}

	switch {
	case creating && exists:
		return EventChanges{}, rejectBusiness("order %q already exists", event.OrderID)
	case creating:
		order = Order{ID: event.OrderID, Status: OrderStatusCreated, Items: items}
	case order.Status != OrderStatusCreated:
		return EventChanges{}, rejectBusiness("order %q cannot be completed in status %q", event.OrderID, order.Status)
	default:
		order.Status = OrderStatusCompleted
	}

	changes, err := calculateStockChanges(eventTime, balancesByProduct, stockChanges)
	if err != nil {
		return EventChanges{}, err
	}
	changes.Order = &order
	return changes, nil
}

func orderStockChanges(items []OrderItem, reserve bool) []stockChange {
	indexes := make(map[stockLocation]int, len(items))
	changes := make([]stockChange, 0, len(items))
	for _, item := range items {
		location := stockLocation{productID: item.ProductID, zoneID: item.ZoneID}
		index, exists := indexes[location]
		if !exists {
			index = len(changes)
			indexes[location] = index
			changes = append(changes, stockChange{location: location})
		}

		quantity := int64(item.Quantity)
		if reserve {
			changes[index].availableDelta -= quantity
			changes[index].reservedDelta += quantity
		} else {
			changes[index].reservedDelta -= quantity
		}
	}
	return changes
}

package service

import (
	"context"
	"fmt"
	"math"
	"time"
)

type InventoryRepository interface {
	ProductBalances(ctx context.Context, productID string) (map[string]StockBalance, error)
	ApplyChanges(ctx context.Context, changes EventChanges) error
}

type InventoryService struct {
	inventory InventoryRepository
	orders    OrderRepository
	events    ProcessedEventRepository
}

func NewInventoryService(inventory InventoryRepository, orders OrderRepository, events ProcessedEventRepository) *InventoryService {
	return &InventoryService{inventory: inventory, orders: orders, events: events}
}

type stockLocation struct {
	productID string
	zoneID    string
}

type stockChange struct {
	location        stockLocation
	availableDelta  int64
	reservedDelta   int64
	countedQuantity *int32
}

type StockBalance struct {
	ProductID   string    `json:"product_id"`
	ZoneID      string    `json:"zone_id"`
	Available   int64     `json:"available"`
	Reserved    int64     `json:"reserved"`
	LastEventAt time.Time `json:"-"`
}

type ProductTotal struct {
	ProductID string `json:"product_id"`
	Available int64  `json:"available"`
	Reserved  int64  `json:"reserved"`
}

func (s *InventoryService) planEvent(ctx context.Context, event WarehouseEvent) (EventChanges, error) {
	if err := event.validate(); err != nil {
		return EventChanges{}, &EventRejection{Code: EventErrorValidation, err: err}
	}

	location := stockLocation{productID: event.ProductID, zoneID: event.ZoneID}
	quantity := int64(event.Quantity)
	eventTime := event.Timestamp.UTC().Truncate(time.Millisecond)
	switch event.EventType {
	case EventTypeProductReceived:
		return s.planStockChanges(ctx, eventTime, stockChange{location: location, availableDelta: quantity})
	case EventTypeProductShipped:
		return s.planStockChanges(ctx, eventTime, stockChange{location: location, availableDelta: -quantity})
	case EventTypeProductReserved:
		return s.planStockChanges(ctx, eventTime, stockChange{location: location, availableDelta: -quantity, reservedDelta: quantity})
	case EventTypeProductReleased:
		return s.planStockChanges(ctx, eventTime, stockChange{location: location, availableDelta: quantity, reservedDelta: -quantity})
	case EventTypeProductMoved:
		return s.planStockChanges(ctx, eventTime,
			stockChange{location: stockLocation{productID: event.ProductID, zoneID: event.FromZoneID}, availableDelta: -quantity},
			stockChange{location: stockLocation{productID: event.ProductID, zoneID: event.ToZoneID}, availableDelta: quantity},
		)
	case EventTypeInventoryCounted:
		return s.planStockChanges(ctx, eventTime, stockChange{location: location, countedQuantity: event.CountedQuantity})
	case EventTypeOrderCreated, EventTypeOrderCompleted:
		return s.planOrderChange(ctx, event, eventTime)
	default:
		return EventChanges{}, &EventRejection{Code: EventErrorValidation, err: fmt.Errorf("unsupported event type %q", event.EventType)}
	}
}

func (s *InventoryService) planStockChanges(ctx context.Context, eventTime time.Time, changes ...stockChange) (EventChanges, error) {
	balancesByProduct, skipReason, err := s.checkStockChanges(ctx, eventTime, changes)
	if err != nil || skipReason != "" {
		return EventChanges{SkipReason: skipReason}, err
	}
	return calculateStockChanges(eventTime, balancesByProduct, changes)
}

func (s *InventoryService) checkStockChanges(ctx context.Context, eventTime time.Time, changes []stockChange) (map[string]map[string]StockBalance, string, error) {
	balancesByProduct := make(map[string]map[string]StockBalance)
	for _, change := range changes {
		location := change.location
		productBalances, loaded := balancesByProduct[location.productID]
		if !loaded {
			var err error
			productBalances, err = s.inventory.ProductBalances(ctx, location.productID)
			if err != nil {
				return nil, "", err
			}
			balancesByProduct[location.productID] = productBalances
		}

		current, exists := productBalances[location.zoneID]
		if exists && !eventTime.After(current.LastEventAt) {
			reason := fmt.Sprintf("event timestamp is not newer than the last event for product %q in zone %q", location.productID, location.zoneID)
			return nil, reason, nil
		}
		if !exists && (change.availableDelta < 0 || change.reservedDelta < 0) {
			reason := fmt.Sprintf("stock for product %q in zone %q has not been created", location.productID, location.zoneID)
			return nil, reason, nil
		}
	}
	return balancesByProduct, "", nil
}

func calculateStockChanges(eventTime time.Time, balancesByProduct map[string]map[string]StockBalance, changes []stockChange) (EventChanges, error) {
	balances := make([]StockBalance, 0, len(changes))
	for _, change := range changes {
		location := change.location
		productBalances := balancesByProduct[location.productID]
		current := productBalances[location.zoneID]
		nextAvailable := current.Available + change.availableDelta
		if change.countedQuantity != nil {
			nextAvailable = int64(*change.countedQuantity)
		}
		nextReserved := current.Reserved + change.reservedDelta
		switch {
		case nextAvailable < 0:
			return EventChanges{}, rejectBusiness("insufficient available stock for product %q in zone %q", location.productID, location.zoneID)
		case nextReserved < 0:
			return EventChanges{}, rejectBusiness("insufficient reserved stock for product %q in zone %q", location.productID, location.zoneID)
		case nextAvailable > math.MaxInt32 || nextReserved > math.MaxInt32:
			return EventChanges{}, rejectBusiness("stock exceeds Cassandra int range for product %q in zone %q", location.productID, location.zoneID)
		}
		next := StockBalance{
			ProductID: location.productID,
			ZoneID:    location.zoneID,
			Available: nextAvailable,
			Reserved:  nextReserved,
		}
		productBalances[location.zoneID] = next
		balances = append(balances, next)
	}

	totals := make([]ProductTotal, 0, len(balancesByProduct))
	for productID, productBalances := range balancesByProduct {
		total := ProductTotal{ProductID: productID}
		for _, balance := range productBalances {
			total.Available += balance.Available
			total.Reserved += balance.Reserved
		}
		totals = append(totals, total)
	}
	return EventChanges{Stock: balances, ProductTotals: totals, EventTimestamp: eventTime}, nil
}

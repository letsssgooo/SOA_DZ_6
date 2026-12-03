package service

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

type inventoryPlanningRepository struct {
	balances map[string]StockBalance
}

func (r *inventoryPlanningRepository) ProductBalances(context.Context, string) (map[string]StockBalance, error) {
	return r.balances, nil
}

func (*inventoryPlanningRepository) ApplyChanges(context.Context, EventChanges) error {
	return errors.New("unexpected write while planning stock changes")
}

func TestPlanMovementTotalsIncludeUnchangedZones(t *testing.T) {
	const productID = "SKU-003"
	lastEventTime := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	repository := &inventoryPlanningRepository{balances: map[string]StockBalance{
		"ZONE-A": {ProductID: productID, ZoneID: "ZONE-A", Available: 70, Reserved: 5, LastEventAt: lastEventTime},
		"ZONE-C": {ProductID: productID, ZoneID: "ZONE-C", Available: 30, Reserved: 10, LastEventAt: lastEventTime},
	}}
	handler := NewInventoryService(repository, nil, nil)
	plan, err := handler.planEvent(t.Context(), WarehouseEvent{
		EventID:    "movement-1",
		EventType:  EventTypeProductMoved,
		Timestamp:  lastEventTime.Add(time.Second + time.Microsecond).In(time.FixedZone("UTC+3", 3*60*60)),
		ProductID:  productID,
		FromZoneID: "ZONE-A",
		ToZoneID:   "ZONE-B",
		Quantity:   20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := lastEventTime.Add(time.Second); plan.EventTimestamp != want {
		t.Errorf("event timestamp = %s, want %s", plan.EventTimestamp, want)
	}
	wantStock := []StockBalance{
		{ProductID: productID, ZoneID: "ZONE-A", Available: 50, Reserved: 5},
		{ProductID: productID, ZoneID: "ZONE-B", Available: 20},
	}
	if !slices.Equal(plan.Stock, wantStock) {
		t.Errorf("stock changes = %+v, want %+v", plan.Stock, wantStock)
	}
	wantTotals := []ProductTotal{{ProductID: productID, Available: 100, Reserved: 15}}
	if !slices.Equal(plan.ProductTotals, wantTotals) {
		t.Errorf("product totals = %+v, want %+v", plan.ProductTotals, wantTotals)
	}
}

package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2"

	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/repository/cassandra"
	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/service"
)

func TestProductReceivedIncreasesAvailableQuantity(t *testing.T) {
	session := testCassandra(t)
	eventID, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	productID := eventID.String()
	const zoneID = "ZONE-A"
	repository := cassandra.NewInventoryRepository(session)
	handler := service.NewInventoryService(repository, cassandra.NewOrderRepository(session), cassandra.NewProcessedEventRepository(session))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	t.Cleanup(func() {
		for _, query := range []*gocql.Query{
			session.Query("DELETE FROM warehouse.inventory_by_product_zone WHERE product_id = ? AND zone_id = ?", productID, zoneID),
			session.Query("DELETE FROM warehouse.inventory_by_zone WHERE zone_id = ? AND product_id = ?", zoneID, productID),
			session.Query("DELETE FROM warehouse.inventory_by_product WHERE product_id = ?", productID),
		} {
			if err := query.Exec(); err != nil {
				t.Errorf("remove test inventory: %v", err)
			}
		}
	})

	eventTime := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	for _, step := range []struct {
		quantity int32
		delay    time.Duration
		want     int32
	}{
		{100, 0, 100},
		{25, time.Minute, 125},
		{50, time.Second, 125},
		{5, time.Minute + time.Microsecond, 125},
	} {
		event := service.WarehouseEvent{
			EventID:   fmt.Sprintf("%s-%d", eventID, step.quantity),
			EventType: service.EventTypeProductReceived,
			Timestamp: eventTime.Add(step.delay),
			ProductID: productID,
			ZoneID:    zoneID,
			Quantity:  step.quantity,
		}
		t.Cleanup(func() {
			if err := session.Query(`DELETE FROM warehouse.processed_events WHERE event_id = ?`, event.EventID).Exec(); err != nil {
				t.Errorf("remove test event: %v", err)
			}
		})
		if err := handler.Handle(ctx, event); err != nil {
			t.Fatal(err)
		}

		available, reserved, err := repository.Quantities(ctx, productID, zoneID)
		if err != nil || available != step.want || reserved != 0 {
			t.Fatalf("inventory after receiving %d = %d/%d, want %d/0, error=%v", step.quantity, available, reserved, step.want, err)
		}
		err = session.Query(`SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_zone
			WHERE zone_id = ? AND product_id = ?`, zoneID, productID).ScanContext(ctx, &available, &reserved)
		if err != nil || available != step.want || reserved != 0 {
			t.Fatalf("zone projection after receiving %d = %d/%d, want %d/0, error=%v", step.quantity, available, reserved, step.want, err)
		}
		var totalAvailable, totalReserved int64
		err = session.Query(`SELECT total_available, total_reserved FROM warehouse.inventory_by_product
			WHERE product_id = ?`, productID).ScanContext(ctx, &totalAvailable, &totalReserved)
		if err != nil || totalAvailable != int64(step.want) || totalReserved != 0 {
			t.Fatalf("totals after receiving %d = %d/%d, want %d/0, error=%v", step.quantity, totalAvailable, totalReserved, step.want, err)
		}
	}
}

package integration

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2"

	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/repository/cassandra"
	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/service"
)

var errBeforeMarkProcessed = errors.New("interrupted before marking event as processed")
var errBeforeBatch = errors.New("interrupted before sending batch")

type interruptedEventRepository struct {
	*cassandra.ProcessedEventRepository
}

func (interruptedEventRepository) MarkProcessed(context.Context, string) error {
	return errBeforeMarkProcessed
}

type interruptedInventoryRepository struct {
	*cassandra.InventoryRepository
}

func (interruptedInventoryRepository) ApplyChanges(context.Context, service.EventChanges) error {
	return errBeforeBatch
}

func TestPendingOrderReplayPreservesBalancesAndItems(t *testing.T) {
	session := testCassandra(t)
	inventory := cassandra.NewInventoryRepository(session)
	orders := cassandra.NewOrderRepository(session)
	events := cassandra.NewProcessedEventRepository(session)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	id, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	productID := id.String()
	orderID := "order-" + productID
	eventID := "event-" + productID
	t.Cleanup(func() {
		for _, query := range []*gocql.Query{
			session.Query("DELETE FROM warehouse.processed_events WHERE event_id = ?", eventID),
			session.Query("DELETE FROM warehouse.orders_by_id WHERE order_id = ?", orderID),
			session.Query("DELETE FROM warehouse.inventory_by_product_zone WHERE product_id = ?", productID),
			session.Query("DELETE FROM warehouse.inventory_by_product WHERE product_id = ?", productID),
			session.Query("DELETE FROM warehouse.inventory_by_zone WHERE zone_id = ? AND product_id = ?", "ZONE-A", productID),
			session.Query("DELETE FROM warehouse.inventory_by_zone WHERE zone_id = ? AND product_id = ?", "ZONE-B", productID),
		} {
			if err := query.Exec(); err != nil {
				t.Error(err)
			}
		}
	})

	items := []service.OrderItem{
		{ProductID: productID, ZoneID: "ZONE-A", Quantity: 10},
		{ProductID: productID, ZoneID: "ZONE-B", Quantity: 5},
	}
	handler := service.NewInventoryService(inventory, orders, events)
	receiptTime := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	for _, item := range items {
		receipt := service.WarehouseEvent{
			EventID:   "receipt-" + productID + "-" + item.ZoneID,
			EventType: service.EventTypeProductReceived,
			Timestamp: receiptTime,
			ProductID: productID,
			ZoneID:    item.ZoneID,
			Quantity:  20,
		}
		t.Cleanup(func() {
			if err := session.Query("DELETE FROM warehouse.processed_events WHERE event_id = ?", receipt.EventID).Exec(); err != nil {
				t.Error(err)
			}
		})
		if err := handler.Handle(ctx, receipt); err != nil {
			t.Fatal(err)
		}
	}

	event := service.WarehouseEvent{
		EventID: eventID, EventType: service.EventTypeOrderCreated, Timestamp: receiptTime.Add(time.Minute),
		OrderID: orderID, Items: items,
	}
	beforeBatch := service.NewInventoryService(interruptedInventoryRepository{inventory}, orders, events)
	if err := beforeBatch.Handle(ctx, event); !errors.Is(err, errBeforeBatch) {
		t.Fatalf("processing error before batch = %v", err)
	}
	entry, found, err := events.Find(ctx, eventID)
	if err != nil || !found || entry.Status != service.EventStatusPending {
		t.Fatalf("journal status after interruption = %q, found=%v, error=%v", entry.Status, found, err)
	}
	totals := []service.ProductTotal{{ProductID: productID, Available: 25, Reserved: 15}}
	if !slices.Equal(entry.Changes.ProductTotals, totals) {
		t.Fatalf("pending product totals = %+v, want %+v", entry.Changes.ProductTotals, totals)
	}
	if !entry.Changes.EventTimestamp.Equal(event.Timestamp) {
		t.Fatalf("pending event timestamp = %s, want %s", entry.Changes.EventTimestamp, event.Timestamp)
	}
	afterBatch := service.NewInventoryService(inventory, orders, interruptedEventRepository{events})
	if err := afterBatch.Handle(ctx, event); !errors.Is(err, errBeforeMarkProcessed) {
		t.Fatalf("processing error after batch = %v", err)
	}

	restarted := service.NewInventoryService(inventory, orders, events)
	if err := restarted.Handle(ctx, event); err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		available, reserved, err := inventory.Quantities(ctx, productID, item.ZoneID)
		if err != nil || available != 20-item.Quantity || reserved != item.Quantity {
			t.Fatalf("zone %s: available=%d reserved=%d error=%v", item.ZoneID, available, reserved, err)
		}
		var projectedAvailable, projectedReserved int32
		err = session.Query(`SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_zone
			WHERE zone_id = ? AND product_id = ?`, item.ZoneID, productID).
			ScanContext(ctx, &projectedAvailable, &projectedReserved)
		if err != nil || projectedAvailable != available || projectedReserved != reserved {
			t.Fatalf("zone %s projection: available=%d reserved=%d error=%v", item.ZoneID, projectedAvailable, projectedReserved, err)
		}
	}
	var available, reserved int64
	err = session.Query(`SELECT total_available, total_reserved FROM warehouse.inventory_by_product
		WHERE product_id = ?`, productID).ScanContext(ctx, &available, &reserved)
	if err != nil || available != totals[0].Available || reserved != totals[0].Reserved {
		t.Fatalf("product totals: available=%d reserved=%d error=%v", available, reserved, err)
	}
	order, found, err := orders.Find(ctx, orderID)
	if err != nil || !found || order.Status != service.OrderStatusCreated ||
		!slices.Equal(order.Items, items) || !order.LastEventAt.Equal(event.Timestamp) {
		t.Fatalf("saved order = %+v, found=%v, error=%v", order, found, err)
	}
	entry, found, err = events.Find(ctx, eventID)
	if err != nil || !found || entry.Status != service.EventStatusProcessed {
		t.Fatalf("journal status after replay = %q, found=%v, error=%v", entry.Status, found, err)
	}
}

func testCassandra(t *testing.T) *gocql.Session {
	t.Helper()
	host := os.Getenv("CASSANDRA_TEST_HOST")
	if host == "" {
		t.Skip("set CASSANDRA_TEST_HOST to run against Cassandra")
	}

	cluster := gocql.NewCluster(host)
	cluster.Consistency = gocql.One
	session, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)
	return session
}

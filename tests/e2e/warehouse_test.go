//go:build e2e

package e2e

import (
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/apache/cassandra-gocql-driver/v2"
)

func TestWarehouse(t *testing.T) {
	s := newSuite(t)
	scenarios := []struct {
		name string
		run  func(*testing.T)
	}{
		{"01_consumer", s.consumer},
		{"02_data_model", s.dataModel},
		{"03_events", s.events},
		{"04_idempotency", s.idempotency},
		{"05_related_tables", s.relatedTables},
		{"06_out_of_order", s.outOfOrder},
		{"07_dlq", s.deadLetters},
	}
	for _, scenario := range scenarios {
		if !t.Run(scenario.name, scenario.run) {
			return
		}
	}
}

func (s *suite) consumer(t *testing.T) {
	const product = "P1-SKU"
	first := stockEvent("p1-first", received, product, zoneA, 10, 0)
	record := s.apply(t, first)
	s.checkZone(t, product, zoneA, balance{10, 0})

	t.Log("Publish the second event while the consumer is stopped.")
	s.runCompose(t, "stop", "consumer")
	second := stockEvent("p1-retry", received, product, zoneA, 15, 1)
	retryRecord := s.sendEvent(t, second)
	s.checkUncommitted(t, retryRecord)
	s.checkZone(t, product, zoneA, balance{10, 0})

	t.Log("The restarted consumer resumes with the uncommitted event.")
	s.runCompose(t, "start", "consumer")
	s.waitCommit(t, retryRecord)
	s.checkJournal(t, second.ID, statusProcessed)
	s.checkZone(t, product, zoneA, balance{25, 0})
	logs := s.runCompose(t, "logs", "--no-color", "--no-log-prefix", "consumer")

	var firstLogs, secondLogs int
	for _, line := range strings.Split(logs, "\n") {
		var entry struct {
			Message   string `json:"msg"`
			EventID   string `json:"event_id"`
			EventType string `json:"event_type"`
			Offset    int64  `json:"offset"`
			Partition int32  `json:"partition"`
		}
		if json.Unmarshal([]byte(line), &entry) != nil || entry.Message != "warehouse event processed" {
			continue
		}
		switch entry.EventID {
		case first.ID:
			firstLogs++
			if entry.EventType != first.Type || entry.Offset != record.Offset || entry.Partition != record.Partition {
				t.Fatalf("incorrect log metadata: %+v", entry)
			}
		case second.ID:
			secondLogs++
			if entry.EventType != second.Type || entry.Offset != retryRecord.Offset || entry.Partition != retryRecord.Partition {
				t.Fatalf("incorrect log metadata: %+v", entry)
			}
		}
	}
	if firstLogs != 1 || secondLogs != 1 {
		t.Fatalf("expected one processing log for each event, got %d and %d:\n%s", firstLogs, secondLogs, logs)
	}
}

func (s *suite) dataModel(t *testing.T) {
	const product, other = "P2-SKU-1", "P2-SKU-2"
	const firstZone, secondZone = "P2-ZONE-A", "P2-ZONE-B"
	s.apply(t, stockEvent("p2-first", received, product, firstZone, 70, 0))
	s.apply(t, stockEvent("p2-second", received, product, secondZone, 20, 1))
	s.apply(t, stockEvent("p2-other", received, other, firstZone, 12, 0))

	s.checkZone(t, product, firstZone, balance{70, 0})
	s.checkTotal(t, product, balance{90, 0})
	s.checkPartition(t, `SELECT zone_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id = ?`,
		product, map[string]balance{firstZone: {70, 0}, secondZone: {20, 0}})
	s.checkPartition(t, `SELECT product_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_zone WHERE zone_id = ?`,
		firstZone, map[string]balance{product: {70, 0}, other: {12, 0}})
}

func (s *suite) checkPartition(t *testing.T, query, partition string, want map[string]balance) {
	t.Helper()
	rows := s.cassandra.Query(query, partition).IterContext(t.Context())
	got := make(map[string]balance)
	var key string
	var current balance
	for rows.Scan(&key, &current.available, &current.reserved) {
		got[key] = current
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(got, want) {
		t.Fatalf("partition %s = %+v, want %+v", partition, got, want)
	}
}

func (s *suite) events(t *testing.T) {
	const product, order = "P3-SKU", "P3-ORDER"
	s.apply(t, stockEvent("p3-receipt", received, product, zoneA, 100, 0))
	s.checkZone(t, product, zoneA, balance{100, 0})
	s.apply(t, stockEvent("p3-reserve", reserved, product, zoneA, 30, 1))
	s.checkZone(t, product, zoneA, balance{70, 30})
	s.apply(t, stockEvent("p3-release", released, product, zoneA, 10, 2))
	s.checkZone(t, product, zoneA, balance{80, 20})
	s.apply(t, event{ID: "p3-move", Type: moved, Timestamp: eventTime(3), Product: product, From: zoneA, To: zoneB, Quantity: 20})
	s.checkZone(t, product, zoneA, balance{60, 20})
	s.checkZone(t, product, zoneB, balance{20, 0})
	s.apply(t, stockEvent("p3-shipment", shipped, product, zoneA, 10, 4))
	s.checkZone(t, product, zoneA, balance{50, 20})
	count := 18
	s.apply(t, event{ID: "p3-count", Type: counted, Timestamp: eventTime(5), Product: product, Zone: zoneB, Count: &count})
	s.checkZone(t, product, zoneB, balance{18, 0})

	items := []orderItem{{Product: product, Zone: zoneA, Quantity: 15}, {Product: product, Zone: zoneB, Quantity: 5}}
	s.apply(t, event{ID: "p3-create", Type: orderCreated, Timestamp: eventTime(6), Order: order, Items: items})
	s.checkOrder(t, order, "CREATED", items)
	s.checkZone(t, product, zoneA, balance{35, 35})
	s.checkZone(t, product, zoneB, balance{13, 5})
	s.checkTotal(t, product, balance{48, 40})
	s.apply(t, event{ID: "p3-complete", Type: orderCompleted, Timestamp: eventTime(7), Order: order})
	s.checkOrder(t, order, "COMPLETED", items)
	s.checkZone(t, product, zoneA, balance{35, 20})
	s.checkZone(t, product, zoneB, balance{13, 0})
	s.checkTotal(t, product, balance{48, 20})
}

func (s *suite) idempotency(t *testing.T) {
	const product = "P4-SKU"
	original := stockEvent("p4-original", received, product, zoneA, 50, 0)
	s.apply(t, original)
	s.apply(t, original)
	s.checkZone(t, product, zoneA, balance{50, 0})
	s.apply(t, stockEvent("p4-next", received, product, zoneA, 25, 1))

	original.Timestamp = eventTime(2)
	s.apply(t, original)
	s.checkZone(t, product, zoneA, balance{75, 0})
	s.checkTotal(t, product, balance{75, 0})
}

func (s *suite) relatedTables(t *testing.T) {
	const product = "P5-SKU"
	s.apply(t, stockEvent("p5-receipt", received, product, zoneA, 100, 0))
	s.checkZone(t, product, zoneA, balance{100, 0})
	s.checkTotal(t, product, balance{100, 0})
	t.Log("Cassandra rejects the batch because a projection column has been renamed temporarily.")
	const renameColumn = `ALTER TABLE warehouse.inventory_by_zone RENAME product_id TO e2e_product_id`
	const restoreColumn = `ALTER TABLE warehouse.inventory_by_zone RENAME e2e_product_id TO product_id`
	if err := s.cassandra.Query(renameColumn).ExecContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	renamed := true
	t.Cleanup(func() {
		if renamed {
			if err := s.cassandra.Query(restoreColumn).Exec(); err != nil {
				t.Error(err)
			}
		}
	})
	movement := event{ID: "p5-move", Type: moved, Timestamp: eventTime(1), Product: product, From: zoneA, To: zoneB, Quantity: 20}
	record := s.sendEvent(t, movement)
	s.waitConsumerExit(t)
	s.checkUncommitted(t, record)
	s.checkJournal(t, movement.ID, statusPending)
	if err := s.cassandra.Query(restoreColumn).ExecContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	renamed = false
	s.checkZone(t, product, zoneA, balance{100, 0})
	s.checkTotal(t, product, balance{100, 0})
	var available int
	err := s.cassandra.Query(`SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id = ? AND zone_id = ?`, product, zoneB).
		ScanContext(t.Context(), &available)
	if !errors.Is(err, gocql.ErrNotFound) {
		t.Fatalf("destination zone was written after the rejected batch: available = %d, error = %v", available, err)
	}

	s.runCompose(t, "start", "consumer")
	s.waitCommit(t, record)
	s.checkJournal(t, movement.ID, statusProcessed)
	s.checkZone(t, product, zoneA, balance{80, 0})
	s.checkZone(t, product, zoneB, balance{20, 0})
	s.checkTotal(t, product, balance{100, 0})
}

func (s *suite) outOfOrder(t *testing.T) {
	const product, order = "P6-SKU", "P6-ORDER"
	s.apply(t, stockEvent("p6-receipt", received, product, zoneA, 100, 0))
	s.apply(t, stockEvent("p6-shipment", shipped, product, zoneA, 20, 5))
	s.apply(t, stockEvent("p6-late-receipt", received, product, zoneA, 50, 2))
	s.checkZone(t, product, zoneA, balance{80, 0})
	s.checkTotal(t, product, balance{80, 0})

	s.runCompose(t, "restart", "consumer")
	s.apply(t, stockEvent("p6-equal-time", received, product, zoneA, 50, 5))
	s.apply(t, stockEvent("p6-receipt-b", received, product, zoneB, 10, 3))
	s.apply(t, event{ID: "p6-late-move", Type: moved, Timestamp: eventTime(4), Product: product, From: zoneB, To: zoneA, Quantity: 12})
	s.checkZone(t, product, zoneA, balance{80, 0})
	s.checkZone(t, product, zoneB, balance{10, 0})
	s.checkTotal(t, product, balance{90, 0})

	items := []orderItem{{Product: product, Zone: zoneA, Quantity: 5}}
	s.apply(t, event{ID: "p6-early-completion", Type: orderCompleted, Timestamp: eventTime(8), Order: order})
	s.apply(t, event{ID: "p6-create", Type: orderCreated, Timestamp: eventTime(7), Order: order, Items: items})
	s.checkOrder(t, order, "CREATED", items)
	s.apply(t, event{ID: "p6-complete", Type: orderCompleted, Timestamp: eventTime(9), Order: order})
	s.apply(t, event{ID: "p6-late-create", Type: orderCreated, Timestamp: eventTime(6), Order: order, Items: items})
	s.checkOrder(t, order, "COMPLETED", items)
	s.checkZone(t, product, zoneA, balance{75, 0})
	s.checkTotal(t, product, balance{85, 0})
}

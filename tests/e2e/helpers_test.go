//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	sourceTopic     = "warehouse-events"
	deadLetterTopic = "warehouse-events-dlq"
	consumerGroup   = "warehouse-state-consumer"
	zoneA           = "ZONE-A"
	zoneB           = "ZONE-B"
	received        = "PRODUCT_RECEIVED"
	shipped         = "PRODUCT_SHIPPED"
	moved           = "PRODUCT_MOVED"
	reserved        = "PRODUCT_RESERVED"
	released        = "PRODUCT_RELEASED"
	counted         = "INVENTORY_COUNTED"
	orderCreated    = "ORDER_CREATED"
	orderCompleted  = "ORDER_COMPLETED"
	statusPending   = "PENDING"
	statusProcessed = "PROCESSED"
)

type suite struct {
	project   string
	broker    string
	producer  *kgo.Client
	cassandra *gocql.Session
}

func newSuite(t *testing.T) *suite {
	t.Helper()
	project, broker, database := os.Getenv("E2E_COMPOSE_PROJECT"), os.Getenv("E2E_KAFKA_ADDR"), os.Getenv("E2E_CASSANDRA_ADDR")
	if !strings.HasPrefix(project, "soa-dz-6-e2e-") || broker == "" || database == "" {
		t.Fatal("run the end-to-end tests with make test-e2e")
	}

	producer, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	cluster := gocql.NewCluster(database)
	cluster.Consistency = gocql.One
	cluster.DisableInitialHostLookup = true
	session, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("connect to Cassandra at %s: %v", database, err)
	}
	t.Cleanup(session.Close)
	return &suite{project: project, broker: broker, producer: producer, cassandra: session}
}

type event struct {
	ID        string      `json:"event_id"`
	Type      string      `json:"event_type"`
	Timestamp time.Time   `json:"timestamp"`
	Product   string      `json:"product_id,omitempty"`
	Zone      string      `json:"zone_id,omitempty"`
	Quantity  int         `json:"quantity,omitempty"`
	From      string      `json:"from_zone_id,omitempty"`
	To        string      `json:"to_zone_id,omitempty"`
	Count     *int        `json:"counted_quantity,omitempty"`
	Order     string      `json:"order_id,omitempty"`
	Items     []orderItem `json:"items,omitempty"`
}

type orderItem struct {
	Product  string `json:"product_id" cql:"product_id"`
	Zone     string `json:"zone_id" cql:"zone_id"`
	Quantity int32  `json:"quantity" cql:"quantity"`
}

func eventTime(minute int) time.Time {
	return time.Date(2026, 4, 1, 12, minute, 0, 0, time.UTC)
}

func stockEvent(id, kind, product, zone string, quantity, minute int) event {
	return event{ID: id, Type: kind, Product: product, Zone: zone, Quantity: quantity, Timestamp: eventTime(minute)}
}

func (s *suite) send(t *testing.T, payload []byte) *kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	record, err := s.producer.ProduceSync(ctx, &kgo.Record{Topic: sourceTopic, Value: payload}).First()
	if err != nil {
		t.Fatalf("publish source event: %v", err)
	}
	return record
}

func (s *suite) sendEvent(t *testing.T, message event) *kgo.Record {
	t.Helper()
	payload, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	return s.send(t, payload)
}

func (s *suite) apply(t *testing.T, message event) *kgo.Record {
	t.Helper()
	record := s.sendEvent(t, message)
	s.waitCommit(t, record)
	s.checkJournal(t, message.ID, statusProcessed)
	return record
}

func (s *suite) committedOffset(ctx context.Context, partition int32) (int64, error) {
	request := kmsg.NewPtrOffsetFetchRequest()
	request.Group = consumerGroup
	request.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: sourceTopic, Partitions: []int32{partition}}}
	response, err := request.RequestWith(ctx, s.producer)
	if err != nil {
		return -1, err
	}
	if err := kerr.ErrorForCode(response.ErrorCode); err != nil {
		return -1, err
	}
	for _, topic := range response.Topics {
		for _, offset := range topic.Partitions {
			if offset.Partition == partition {
				return offset.Offset, kerr.ErrorForCode(offset.ErrorCode)
			}
		}
	}
	return -1, nil
}

func (s *suite) waitCommit(t *testing.T, record *kgo.Record) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	for {
		offset, err := s.committedOffset(ctx, record.Partition)
		if err == nil && offset == record.Offset+1 {
			return
		}
		if offset > record.Offset+1 {
			t.Fatalf("committed offset %d passed expected offset %d", offset, record.Offset+1)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("committed offset = %d, want %d, error = %v", offset, record.Offset+1, err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (s *suite) checkUncommitted(t *testing.T, record *kgo.Record) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	offset, err := s.committedOffset(ctx, record.Partition)
	if err != nil || offset != record.Offset {
		t.Fatalf("offset while event is uncommitted = %d, want %d, error = %v", offset, record.Offset, err)
	}
}

func (s *suite) checkJournal(t *testing.T, eventID, wantStatus string) {
	t.Helper()
	var status string
	err := s.cassandra.Query(`SELECT status FROM warehouse.processed_events WHERE event_id = ?`, eventID).
		ScanContext(t.Context(), &status)
	if err != nil || status != wantStatus {
		t.Fatalf("journal status for %s = %q, want %q, error = %v", eventID, status, wantStatus, err)
	}
}

type balance struct {
	available int64
	reserved  int64
}

func (s *suite) checkBalance(t *testing.T, query string, want balance, key ...any) {
	t.Helper()
	var got balance
	err := s.cassandra.Query(query, key...).ScanContext(t.Context(), &got.available, &got.reserved)
	if err != nil || got != want {
		t.Fatalf("%s %v returned %+v, want %+v, error = %v", query, key, got, want, err)
	}
}

func (s *suite) checkZone(t *testing.T, product, zone string, want balance) {
	t.Helper()
	s.checkBalance(t, `SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id = ? AND zone_id = ?`, want, product, zone)
	s.checkBalance(t, `SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_zone WHERE zone_id = ? AND product_id = ?`, want, zone, product)
}

func (s *suite) checkTotal(t *testing.T, product string, want balance) {
	t.Helper()
	s.checkBalance(t, `SELECT total_available, total_reserved FROM warehouse.inventory_by_product WHERE product_id = ?`, want, product)
}

func (s *suite) checkOrder(t *testing.T, order, wantStatus string, wantItems []orderItem) {
	t.Helper()
	var status string
	var items []orderItem
	err := s.cassandra.Query(`SELECT status, items_snapshot FROM warehouse.orders_by_id WHERE order_id = ?`, order).
		ScanContext(t.Context(), &status, &items)
	if err != nil || status != wantStatus || !slices.Equal(items, wantItems) {
		t.Fatalf("order %s = %s %+v, want %s %+v, error = %v", order, status, items, wantStatus, wantItems, err)
	}
}

func (s *suite) compose(ctx context.Context, args ...string) (string, error) {
	args = append([]string{"compose", "-p", s.project, "-f", "docker-compose.yml"}, args...)
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Dir = "../.."
	output, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w\n%s", strings.Join(args, " "), err, output)
	}
	return strings.TrimSpace(string(output)), nil
}

func (s *suite) runCompose(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	output, err := s.compose(ctx, args...)
	if err != nil {
		t.Fatal(err)
	}
	return output
}

func (s *suite) waitConsumerExit(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		output, err := s.compose(ctx, "ps", "--all", "--status", "exited", "--services", "consumer")
		if err != nil {
			t.Fatal(err)
		}
		if output == "consumer" {
			return s.runCompose(t, "logs", "--no-color", "--no-log-prefix", "consumer")
		}
		select {
		case <-ctx.Done():
			t.Fatal("consumer did not exit after exhausting retries")
		case <-time.After(250 * time.Millisecond):
		}
	}
}

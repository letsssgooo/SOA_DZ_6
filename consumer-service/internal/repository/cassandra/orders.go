package cassandra

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2"

	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/service"
)

type OrderRepository struct {
	session *gocql.Session
}

func NewOrderRepository(session *gocql.Session) *OrderRepository {
	return &OrderRepository{session: session}
}

func (r *OrderRepository) Find(ctx context.Context, orderID string) (service.Order, bool, error) {
	const readOrder = `SELECT status, items_snapshot, last_event_at FROM warehouse.orders_by_id WHERE order_id = ?`

	order := service.Order{ID: orderID}
	err := r.session.Query(readOrder, orderID).ScanContext(ctx, &order.Status, &order.Items, &order.LastEventAt)
	if errors.Is(err, gocql.ErrNotFound) {
		return service.Order{}, false, nil
	}
	if err != nil {
		return service.Order{}, false, fmt.Errorf("read order %q: %w", orderID, err)
	}
	return order, true, nil
}

func addOrderChange(batch *gocql.Batch, order service.Order, eventTime time.Time) error {
	const insertOrder = `INSERT INTO warehouse.orders_by_id (order_id, status, items_snapshot, last_event_at)
		VALUES (?, ?, ?, ?)`
	const updateOrder = `UPDATE warehouse.orders_by_id SET status = ?, last_event_at = ?
		WHERE order_id = ?`

	switch order.Status {
	case service.OrderStatusCreated:
		batch.Query(insertOrder, order.ID, order.Status, order.Items, eventTime)
	case service.OrderStatusCompleted:
		batch.Query(updateOrder, order.Status, eventTime, order.ID)
	default:
		return fmt.Errorf("cannot save order %q in status %q", order.ID, order.Status)
	}
	return nil
}

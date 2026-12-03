package cassandra

import (
	"context"
	"errors"
	"fmt"

	"github.com/apache/cassandra-gocql-driver/v2"

	"github.com/letsssgooo/SOA_DZ_6/consumer-service/internal/service"
)

type InventoryRepository struct {
	session *gocql.Session
}

const (
	writeProductZoneQuantities = `UPDATE warehouse.inventory_by_product_zone
		SET available_quantity = ?, reserved_quantity = ?, last_event_at = ?
		WHERE product_id = ? AND zone_id = ?`
	writeZoneQuantities = `UPDATE warehouse.inventory_by_zone
		SET available_quantity = ?, reserved_quantity = ?
		WHERE zone_id = ? AND product_id = ?`
	writeProductTotal = `UPDATE warehouse.inventory_by_product
		SET total_available = ?, total_reserved = ? WHERE product_id = ?`
)

func NewInventoryRepository(session *gocql.Session) *InventoryRepository {
	return &InventoryRepository{session: session}
}

func (r *InventoryRepository) Quantities(ctx context.Context, productID, zoneID string) (available, reserved int32, err error) {
	const readQuantities = `SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone
		WHERE product_id = ? AND zone_id = ?`
	err = r.session.Query(readQuantities, productID, zoneID).ScanContext(ctx, &available, &reserved)
	if errors.Is(err, gocql.ErrNotFound) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, fmt.Errorf("read inventory quantities: %w", err)
	}
	return available, reserved, nil
}

func (r *InventoryRepository) ProductBalances(ctx context.Context, productID string) (map[string]service.StockBalance, error) {
	const readProductBalances = `SELECT zone_id, available_quantity, reserved_quantity, last_event_at
		FROM warehouse.inventory_by_product_zone WHERE product_id = ?`
	rows := r.session.Query(readProductBalances, productID).IterContext(ctx)
	balances := make(map[string]service.StockBalance)
	for {
		balance := service.StockBalance{ProductID: productID}
		if !rows.Scan(&balance.ZoneID, &balance.Available, &balance.Reserved, &balance.LastEventAt) {
			break
		}
		balances[balance.ZoneID] = balance
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("read inventory balances for product %q: %w", productID, err)
	}
	return balances, nil
}

func (r *InventoryRepository) ApplyChanges(ctx context.Context, changes service.EventChanges) error {
	batch := r.session.NewBatch(gocql.LoggedBatch).WithTimestamp(changes.WriteTimestamp)
	for _, balance := range changes.Stock {
		batch.Query(writeProductZoneQuantities, balance.Available, balance.Reserved, changes.EventTimestamp, balance.ProductID, balance.ZoneID)
		batch.Query(writeZoneQuantities, balance.Available, balance.Reserved, balance.ZoneID, balance.ProductID)
	}
	for _, total := range changes.ProductTotals {
		batch.Query(writeProductTotal, total.Available, total.Reserved, total.ProductID)
	}
	if changes.Order != nil {
		if err := addOrderChange(batch, *changes.Order, changes.EventTimestamp); err != nil {
			return err
		}
	}
	if err := batch.ExecContext(ctx); err != nil {
		return fmt.Errorf("apply warehouse changes: %w", err)
	}
	return nil
}

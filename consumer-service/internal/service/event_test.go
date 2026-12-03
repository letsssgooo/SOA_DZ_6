package service

import (
	"encoding/json"
	"testing"
)

func TestWarehouseEventValidation(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		wantErr bool
	}{
		{"existing receipt", `{"event_id":"1","event_type":"PRODUCT_RECEIVED","timestamp":"2026-04-01T12:00:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}`, false},
		{"zero count", `{"event_id":"2","event_type":"INVENTORY_COUNTED","timestamp":"2026-04-01T12:00:00Z","product_id":"SKU-001","zone_id":"ZONE-A","counted_quantity":0}`, false},
		{"missing count", `{"event_id":"3","event_type":"INVENTORY_COUNTED","timestamp":"2026-04-01T12:00:00Z","product_id":"SKU-001","zone_id":"ZONE-A"}`, true},
		{"negative count", `{"event_id":"4","event_type":"INVENTORY_COUNTED","timestamp":"2026-04-01T12:00:00Z","product_id":"SKU-001","zone_id":"ZONE-A","counted_quantity":-1}`, true},
		{"move between zones", `{"event_id":"5","event_type":"PRODUCT_MOVED","timestamp":"2026-04-01T12:00:00Z","product_id":"SKU-001","from_zone_id":"ZONE-A","to_zone_id":"ZONE-B","quantity":3}`, false},
		{"order created", `{"event_id":"7","event_type":"ORDER_CREATED","timestamp":"2026-04-01T12:00:00Z","order_id":"ORD-1","items":[{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":2}]}`, false},
		{"order completed", `{"event_id":"9","event_type":"ORDER_COMPLETED","timestamp":"2026-04-01T12:00:00Z","order_id":"ORD-1"}`, false},
		{"invalid timestamp", `{"event_id":"11","event_type":"ORDER_COMPLETED","timestamp":"12:00:00","order_id":"ORD-1"}`, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var event WarehouseEvent
			err := json.Unmarshal([]byte(tt.payload), &event)
			if err == nil {
				err = event.validate()
			}
			if (err != nil) != tt.wantErr {
				t.Fatalf("validation error = %v, want error: %v", err, tt.wantErr)
			}
		})
	}
}

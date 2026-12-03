package kafka

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestEncodeDeadLetterPreservesOriginalRecord(t *testing.T) {
	tests := []struct {
		name         string
		input        string
		wantEvent    string
		wantEncoding string
	}{
		{
			name:      "JSON with extra fields",
			input:     `{"event_id":"invalid-1","quantity":-5,"extra":{"source":"wms"}}`,
			wantEvent: `{"event_id":"invalid-1","quantity":-5,"extra":{"source":"wms"}}`,
		},
		{
			name:         "malformed JSON",
			input:        `{"event_id":"invalid-2",`,
			wantEvent:    `"` + base64.StdEncoding.EncodeToString([]byte(`{"event_id":"invalid-2",`)) + `"`,
			wantEncoding: base64Encoding,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			record := &kgo.Record{Value: []byte(tt.input), Partition: 2, Offset: 12345}
			cause := errors.New("invalid input")
			payload, err := encodeDeadLetter(record, errorCodeDecode, cause)
			if err != nil {
				t.Fatal(err)
			}
			var entry struct {
				OriginalEvent         json.RawMessage    `json:"original_event"`
				OriginalEventEncoding string             `json:"original_event_encoding"`
				ErrorReason           string             `json:"error_reason"`
				ErrorCode             string             `json:"error_code"`
				FailedAt              time.Time          `json:"failed_at"`
				Metadata              deadLetterMetadata `json:"kafka_metadata"`
			}
			if err := json.Unmarshal(payload, &entry); err != nil {
				t.Fatal(err)
			}
			if string(entry.OriginalEvent) != tt.wantEvent || entry.OriginalEventEncoding != tt.wantEncoding {
				t.Errorf("original event = %s (%s), want %s (%s)",
					entry.OriginalEvent, entry.OriginalEventEncoding, tt.wantEvent, tt.wantEncoding)
			}
			if entry.Metadata.Partition != record.Partition || entry.Metadata.Offset != record.Offset ||
				entry.ErrorReason != cause.Error() || entry.ErrorCode != errorCodeDecode || entry.FailedAt.IsZero() {
				t.Errorf("incorrect dead letter metadata: %+v", entry)
			}
		})
	}
}

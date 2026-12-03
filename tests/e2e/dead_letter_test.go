//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type deadLetter struct {
	Original json.RawMessage `json:"original_event"`
	Encoding string          `json:"original_event_encoding"`
	Reason   string          `json:"error_reason"`
	Code     string          `json:"error_code"`
	FailedAt time.Time       `json:"failed_at"`
	Metadata struct {
		Partition int32 `json:"partition"`
		Offset    int64 `json:"offset"`
	} `json:"kafka_metadata"`
}

func (s *suite) deadLetters(t *testing.T) {
	const product = "P7-SKU"
	const invalidJSON = `{"event_id":"p7-invalid","event_type":"PRODUCT_SHIPPED","timestamp":"2026-04-01T12:00:00Z","product_id":"P7-SKU","zone_id":"ZONE-A","quantity":-5,"extra":{"source":"wms"}}`
	reader, err := kgo.NewClient(kgo.SeedBrokers(s.broker),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			deadLetterTopic: {0: kgo.NewOffset().AtStart()},
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reader.Close)

	invalid := s.send(t, []byte(invalidJSON))
	s.waitCommit(t, invalid)
	entry := readDeadLetter(t, reader, invalid, "VALIDATION_ERROR")
	checkOriginalJSON(t, entry, invalid)
	if !strings.Contains(entry.Reason, "-5") {
		t.Errorf("unexpected validation reason: %s", entry.Reason)
	}
	s.apply(t, stockEvent("p7-valid", received, product, zoneA, 100, 1))
	s.checkZone(t, product, zoneA, balance{100, 0})

	malformed := s.send(t, []byte(`{"event_id":"p7-malformed",`))
	s.waitCommit(t, malformed)
	entry = readDeadLetter(t, reader, malformed, "DECODE_ERROR")
	var encoded string
	if err := json.Unmarshal(entry.Original, &encoded); err != nil {
		t.Fatal(err)
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || entry.Encoding != "base64" || !bytes.Equal(decoded, malformed.Value) {
		t.Fatalf("malformed original = %q with encoding %q, want %q, error = %v", decoded, entry.Encoding, malformed.Value, err)
	}

	business := s.sendEvent(t, stockEvent("p7-business", shipped, product, zoneA, 101, 2))
	s.waitCommit(t, business)
	checkOriginalJSON(t, readDeadLetter(t, reader, business, "BUSINESS_ERROR"), business)
	s.checkZone(t, product, zoneA, balance{100, 0})

	t.Log("Kafka rejects DLQ writes while the topic limit is temporarily lower than the message size.")
	s.setDLQMessageLimit(t, "512")
	fragments := strings.SplitN(invalidJSON, `"extra":`, 2)
	var noise [2048]byte
	if _, err := rand.Read(noise[:]); err != nil {
		t.Fatal(err)
	}
	payload := fragments[0] + `"large":"` + base64.StdEncoding.EncodeToString(noise[:]) + `"}`
	unpublished := s.send(t, []byte(payload))
	logs := s.waitConsumerExit(t)
	if !strings.Contains(logs, "publish to warehouse-events-dlq: after 3 attempts") {
		t.Fatalf("consumer did not log the DLQ failure:\n%s", logs)
	}
	s.checkUncommitted(t, unpublished)

	s.setDLQMessageLimit(t, "")
	s.runCompose(t, "start", "consumer")
	s.waitCommit(t, unpublished)
	checkOriginalJSON(t, readDeadLetter(t, reader, unpublished, "VALIDATION_ERROR"), unpublished)
	s.apply(t, stockEvent("p7-after-recovery", received, product, zoneA, 25, 3))
	s.checkTotal(t, product, balance{125, 0})
}

func readDeadLetter(t *testing.T, client *kgo.Client, original *kgo.Record, wantCode string) deadLetter {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	fetches := client.PollRecords(ctx, 1)
	if err := fetches.Err(); err != nil {
		t.Fatalf("read DLQ: %v", err)
	}
	records := fetches.RecordIter()
	if records.Done() {
		t.Fatal("DLQ returned no record")
	}
	var entry deadLetter
	if err := json.Unmarshal(records.Next().Value, &entry); err != nil {
		t.Fatal(err)
	}
	if entry.Code != wantCode || entry.Reason == "" || entry.FailedAt.IsZero() || entry.FailedAt.Location() != time.UTC ||
		entry.Metadata.Partition != original.Partition || entry.Metadata.Offset != original.Offset {
		t.Fatalf("invalid DLQ metadata: %+v, want %s for %d/%d",
			entry, wantCode, original.Partition, original.Offset)
	}
	return entry
}

func checkOriginalJSON(t *testing.T, entry deadLetter, source *kgo.Record) {
	t.Helper()
	var compact bytes.Buffer
	if err := json.Compact(&compact, source.Value); err != nil {
		t.Fatal(err)
	}
	if entry.Encoding != "" || !bytes.Equal(entry.Original, compact.Bytes()) {
		t.Fatalf("DLQ did not preserve the original JSON at offset %d", source.Offset)
	}
}

func (s *suite) setDLQMessageLimit(t *testing.T, limit string) {
	t.Helper()
	config := kmsg.IncrementalAlterConfigsRequestResourceConfig{Name: "max.message.bytes", Op: kmsg.IncrementalAlterConfigOpDelete}
	if limit != "" {
		config.Op = kmsg.IncrementalAlterConfigOpSet
		config.Value = &limit
	}
	request := kmsg.NewPtrIncrementalAlterConfigsRequest()
	request.Resources = []kmsg.IncrementalAlterConfigsRequestResource{{
		ResourceType: kmsg.ConfigResourceTypeTopic,
		ResourceName: deadLetterTopic,
		Configs:      []kmsg.IncrementalAlterConfigsRequestResourceConfig{config},
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	response, err := request.RequestWith(ctx, s.producer)
	if err != nil {
		t.Fatalf("change DLQ topic limit: %v", err)
	}
	if len(response.Resources) != 1 {
		t.Fatalf("unexpected Kafka config response: %+v", response)
	}
	if err := kerr.ErrorForCode(response.Resources[0].ErrorCode); err != nil {
		t.Fatalf("change DLQ topic limit: %v", err)
	}
}

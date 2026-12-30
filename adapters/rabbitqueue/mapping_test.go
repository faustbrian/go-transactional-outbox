package outboxrabbitqueue_test

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	queue "github.com/faustbrian/go-rabbitmq-queues"
	bridge "github.com/faustbrian/go-transactional-outbox/adapters/rabbitqueue"
	outbox "github.com/faustbrian/go-transactional-outbox/v2"
	"github.com/faustbrian/go-transactional-outbox/v2/relay"
)

func confirmed() (queue.PublishResult, error) {
	return queue.PublishResult{State: queue.PublishConfirmed}, nil
}

func TestPublicationIsStableAcrossClaims(t *testing.T) {
	t.Parallel()
	event := fixture()
	var got []queue.Publication
	pub, err := bridge.New(func(_ context.Context, p queue.Publication) (queue.PublishResult, error) {
		got = append(got, p)
		return confirmed()
	}, config())
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{1, 12} {
		event.Attempts = n
		event.AvailableAt = event.CreatedAt.Add(time.Duration(n) * time.Minute)
		if err := pub.Publish(t.Context(), event); err != nil {
			t.Fatal(err)
		}
	}
	event.Payload[1] = 0
	event.Metadata["traceparent"] = "other"
	want := queue.Publication{
		Exchange: "events", ExchangeKind: queue.ExchangeTopic, RoutingKey: "parcel.ready.eu",
		DeliveryMode: queue.DeliveryPersistent, Mandatory: true,
		Message: queue.Message{
			MessageID: "event-042", Body: []byte{0x00, 0xff, 0x04, 0x22}, CorrelationID: "request-a",
			ContentType: "application/octet-stream", Type: "parcel.ready", AppID: "fulfilment",
			Timestamp: time.Date(2026, 12, 21, 14, 14, 1, 0, time.UTC),
			Headers:   []queue.Header{queue.Int64Header("schema-version", 3), queue.StringHeader("ordering-key", "parcel-025"), queue.StringHeader("idempotency-key", "effect-008"), queue.StringHeader("traceparent", "trace-67")},
		},
	}
	if len(got) != 2 || !reflect.DeepEqual(got[0], want) || !reflect.DeepEqual(got[1], want) {
		t.Fatalf("published records differ from the original: %+v", got)
	}
}

func TestBoundedAdmission(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*outbox.Envelope, *bridge.Config)
		want   error
	}{
		{"exact", func(_ *outbox.Envelope, c *bridge.Config) {
			c.Limits.MaxPayloadBytes = 4
			c.Limits.MaxHeaderEntries = 4
		}, nil},
		{"one over", func(_ *outbox.Envelope, c *bridge.Config) { c.Limits.MaxPayloadBytes = 3 }, queue.ErrPayloadTooLarge},
		{"generated headers", func(_ *outbox.Envelope, c *bridge.Config) { c.Limits.MaxHeaderEntries = 3 }, queue.ErrHeadersTooLarge},
		{"bounded headers", func(_ *outbox.Envelope, c *bridge.Config) { c.Limits.MaxHeaderBytes = 37 }, queue.ErrHeadersTooLarge},
		{"event identity", func(e *outbox.Envelope, _ *bridge.Config) { e.ID = "" }, outbox.ErrIDRequired},
		{"schema", func(e *outbox.Envelope, _ *bridge.Config) { e.PayloadVersion = 0 }, outbox.ErrPayloadVersionRequired},
		{"before epoch", func(e *outbox.Envelope, _ *bridge.Config) { e.CreatedAt = time.Unix(-1, 500) }, queue.ErrInvalidPublication},
		{"damaged attempt", func(e *outbox.Envelope, _ *bridge.Config) { e.Attempts = -1 }, bridge.ErrInvalidEnvelope},
		{"wrong topic", func(e *outbox.Envelope, _ *bridge.Config) { e.Topic = "parcel.returned" }, bridge.ErrInvalidEnvelope},
		{"generated collision", func(e *outbox.Envelope, _ *bridge.Config) { e.Metadata["schema-version"] = "0" }, queue.ErrDuplicateHeader},
		{"missing optional collision", func(e *outbox.Envelope, _ *bridge.Config) {
			e.OrderingKey = ""
			e.Metadata["ordering-key"] = "fabricated"
		}, bridge.ErrInvalidEnvelope},
		{"broker reserved", func(e *outbox.Envelope, _ *bridge.Config) { e.Metadata["x-death"] = "forged" }, queue.ErrReservedHeader},
		{"invalid trace", func(e *outbox.Envelope, _ *bridge.Config) { e.Metadata["correlation-id"] = "bad\nvalue" }, queue.ErrInvalidPublication},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event, cfg := fixture(), config()
			tc.change(&event, &cfg)
			var calls int
			pub, err := bridge.New(func(_ context.Context, p queue.Publication) (queue.PublishResult, error) {
				calls++
				if err := p.Validate(cfg.Limits); err != nil {
					t.Fatal(err)
				}
				return confirmed()
			}, cfg)
			if err != nil {
				t.Fatal(err)
			}
			err = pub.Publish(t.Context(), event)
			if tc.want == nil {
				if err != nil || calls != 1 {
					t.Fatalf("expected one publication, got %d: %v", calls, err)
				}
				return
			}
			var failure *bridge.PublishError
			if calls != 0 || !errors.Is(err, tc.want) || !errors.As(err, &failure) || failure.State != queue.PublishNotSent || bridge.ClassifyError(err) != relay.ErrorPermanent {
				t.Fatalf("calls=%d, error=%#v, want unsent %v", calls, err, tc.want)
			}
		})
	}
}

func TestPreparedPublicationBelongsToApplication(t *testing.T) {
	t.Parallel()
	var got queue.Publication
	send := func(ctx context.Context, p queue.Publication) (queue.PublishResult, error) {
		got = p
		return confirmed()
	}
	body := []byte("original")
	part := []byte("piece")
	priority := uint16(4)
	ttl := time.Minute
	pub := queue.Publication{Exchange: "events", ExchangeKind: queue.ExchangeTopic, RoutingKey: "history.v1", Mandatory: true, DeliveryMode: queue.DeliveryPersistent,
		Message: queue.Message{MessageID: "evt-099", Body: body, AppID: "app", Type: "changed", Priority: &priority, Expiration: &ttl, Headers: []queue.Header{queue.BytesHeader("part", part)}},
	}
	if err := bridge.Publish(t.Context(), send, pub, queue.DefaultLimits()); err != nil {
		t.Fatal(err)
	}
	pub.Message.Headers[0].Bytes[0] = '?'
	body[0] = '?'
	priority = 3
	ttl = time.Second
	if !bytes.Equal(got.Message.Body, []byte("original")) || got.Message.MessageID != "evt-099" || got.RoutingKey != "history.v1" || !slices.Equal(got.Message.Headers[0].Bytes, part) || *got.Message.Priority != 4 || *got.Message.Expiration != time.Minute {
		t.Fatal("original publication aliases the producer's result")
	}
}

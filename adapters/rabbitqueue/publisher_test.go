package outboxrabbitqueue_test

import (
	"context"
	"errors"
	"testing"
	"time"

	queue "github.com/faustbrian/go-rabbitmq-queues"
	bridge "github.com/faustbrian/go-transactional-outbox/adapters/rabbitqueue"
	outbox "github.com/faustbrian/go-transactional-outbox/v2"
	"github.com/faustbrian/go-transactional-outbox/v2/relay"
)

func fixture() outbox.Envelope {
	now := time.Date(2026, 12, 21, 14, 14, 1, 5678, time.UTC)
	return outbox.Envelope{
		ID: "event-042", Topic: "parcel.ready", Payload: []byte{0x00, 0xff, 0x04, 0x22},
		PayloadVersion: 3, Metadata: map[string]string{"correlation-id": "request-a", "traceparent": "trace-67"},
		OrderingKey: "parcel-025", IdempotencyKey: "effect-008", CreatedAt: now, AvailableAt: now,
	}
}

func config() bridge.Config {
	return bridge.Config{Topic: "parcel.ready", Exchange: "events", ExchangeKind: queue.ExchangeTopic, RoutingKey: "parcel.ready.eu", ContentType: "application/octet-stream", AppID: "fulfilment", Limits: queue.DefaultLimits()}
}

func TestOnlyConfirmedPublicationSucceeds(t *testing.T) {
	var _ relay.Publisher = (*bridge.Publisher)(nil)
	for _, tc := range []struct {
		name   string
		result queue.PublishResult
		err    error
		want   queue.PublishState
		class  relay.ErrorClass
	}{
		{"confirmed", queue.PublishResult{State: queue.PublishConfirmed}, nil, queue.PublishConfirmed, relay.ErrorTransient},
		{"ambiguous", queue.PublishResult{State: queue.PublishAmbiguous}, context.DeadlineExceeded, queue.PublishAmbiguous, relay.ErrorTransient},
		{"returned", queue.PublishResult{State: queue.PublishReturned, Return: &queue.Return{}}, nil, queue.PublishReturned, relay.ErrorPermanent},
		{"rejected", queue.PublishResult{State: queue.PublishRejected}, nil, queue.PublishRejected, relay.ErrorTransient},
		{"not sent", queue.PublishResult{State: queue.PublishNotSent}, queue.ErrProducerUnavailable, queue.PublishNotSent, relay.ErrorTransient},
		{"bad confirmation", queue.PublishResult{State: queue.PublishConfirmed}, errors.New("contradictory status"), queue.PublishAmbiguous, relay.ErrorTransient},
		{"missing return", queue.PublishResult{State: queue.PublishReturned}, nil, queue.PublishAmbiguous, relay.ErrorTransient},
		{"undefined", queue.PublishResult{}, nil, queue.PublishAmbiguous, relay.ErrorTransient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			pub, err := bridge.New(func(context.Context, queue.Publication) (queue.PublishResult, error) {
				calls++
				return tc.result, tc.err
			}, config())
			if err != nil {
				t.Fatal(err)
			}
			event := fixture()
			err = pub.Publish(t.Context(), event)
			if calls != 1 {
				t.Fatalf("send count = %d, want one", calls)
			}
			if tc.want == queue.PublishConfirmed {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var failure *bridge.PublishError
			if !errors.As(err, &failure) || failure.State != tc.want || failure.MessageID != event.ID || bridge.ClassifyError(err) != tc.class {
				t.Fatalf("outcome = %#v, want %s and class %v", err, tc.want, tc.class)
			}
			if tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("lost cause: %v", err)
			}
		})
	}
}

package outboxrabbitqueue_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	queue "github.com/faustbrian/go-rabbitmq-queues"
	bridge "github.com/faustbrian/go-transactional-outbox/adapters/rabbitqueue"
	"github.com/faustbrian/go-transactional-outbox/v2/relay"
)

func TestPreparedPublicationBeforeAdmission(t *testing.T) {
	t.Parallel()
	pub := queue.Publication{
		Exchange: "events", ExchangeKind: queue.ExchangeTopic, RoutingKey: "orders.new",
		Mandatory: true, DeliveryMode: queue.DeliveryPersistent,
		Message: queue.Message{MessageID: "evt-control", Body: []byte("original")},
	}
	called := false
	handler := func(context.Context, queue.Publication) (queue.PublishResult, error) {
		called = true
		return confirmed()
	}
	if err := bridge.Publish(t.Context(), nil, pub, queue.DefaultLimits()); !errors.Is(err, bridge.ErrInvalidConfig) {
		t.Fatalf("missing producer: %v", err)
	}
	if err := bridge.Publish(t.Context(), handler, pub, queue.Limits{}); !errors.Is(err, queue.ErrInvalidBounds) {
		t.Fatalf("missing bounds: %v", err)
	}
	if called {
		t.Fatal("invalid configuration reached producer")
	}
}

func TestNotSentWithoutACauseCannotSettle(t *testing.T) {
	t.Parallel()
	pub, err := bridge.New(func(context.Context, queue.Publication) (queue.PublishResult, error) {
		return queue.PublishResult{State: queue.PublishNotSent}, nil
	}, config())
	if err != nil {
		t.Fatal(err)
	}
	err = pub.Publish(t.Context(), fixture())
	var detail *bridge.PublishError
	if !errors.As(err, &detail) || detail.State != queue.PublishNotSent || !errors.Is(err, queue.ErrProducerUnavailable) {
		t.Fatalf("unsubstantiated failure claimed success: %#v", err)
	}
}

func TestContradictoryReplyIsAmbiguous(t *testing.T) {
	t.Parallel()
	for _, state := range []queue.PublishState{queue.PublishConfirmed, queue.PublishNotSent, queue.PublishRejected} {
		t.Run(string(state), func(t *testing.T) {
			seen := fixture()
			cause := errors.New("untrusted response detail")
			pub, err := bridge.New(func(context.Context, queue.Publication) (queue.PublishResult, error) {
				return queue.PublishResult{State: state, Return: &queue.Return{Reason: "private reply"}}, cause
			}, config())
			if err != nil {
				t.Fatal(err)
			}
			err = pub.Publish(t.Context(), seen)
			var detail *bridge.PublishError
			if !errors.Is(err, bridge.ErrInvalidOutcome) || !errors.Is(err, queue.ErrPublishAmbiguous) || !errors.As(err, &detail) || detail.State != queue.PublishAmbiguous || !errors.Is(err, cause) || detail.MessageID != seen.ID || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "untrusted") {
				t.Errorf("accepted contradictory %v: %#v", state, err)
			}
		})
	}
}

func TestMinimalAndMaximumPersistedAttempts(t *testing.T) {
	t.Parallel()
	e := fixture()
	e.OrderingKey = ""
	e.IdempotencyKey = ""
	e.Metadata = nil
	e.Attempts = 10_000
	pub, err := bridge.New(func(_ context.Context, q queue.Publication) (queue.PublishResult, error) {
		if len(q.Message.Headers) != 1 || q.Message.Headers[0].Key != "schema-version" || q.Message.CorrelationID != "" {
			t.Error("optional properties generated without data")
		}
		return confirmed()
	}, config())
	if err != nil {
		t.Fatal(err)
	}
	if err = pub.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
}

func FuzzPublisherNativeQueue(f *testing.F) {
	f.Add("x", "custom", []byte{0x00, 0x04, 0xff}, uint16(4), int64(1))
	f.Add("schema-version", "conflict", []byte{1}, uint16(1), int64(1720000000))
	f.Add("x-death", "diagnostic", []byte("payload"), uint16(2), int64(1740000000))
	f.Fuzz(func(t *testing.T, key, value string, body []byte, version uint16, seconds int64) {
		if len(key) > 270 || len(value) > 770 || len(body) > 1024 {
			return
		}
		e := fixture()
		e.Metadata = map[string]string{key: value}
		e.Payload = body
		e.PayloadVersion = version
		e.CreatedAt = time.Unix(seconds, 4)
		cfg := config()
		var count int
		publisher, err := bridge.New(func(_ context.Context, work queue.Publication) (queue.PublishResult, error) {
			count++
			if err := work.Validate(cfg.Limits); err != nil {
				t.Fatal(err)
			}
			if work.Message.MessageID != e.ID || string(work.Message.Body) != string(e.Payload) || !work.Mandatory || work.DeliveryMode != queue.DeliveryPersistent {
				t.Fatal("mapping changed payload or weakened routing")
			}
			return confirmed()
		}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		err = publisher.Publish(t.Context(), e)
		if err == nil {
			if count != 1 || version == 0 || key == "schema-version" || key == "ordering-key" || key == "idempotency-key" {
				t.Fatal("invalid admission")
			}
		} else if count != 0 || bridge.ClassifyError(fmt.Errorf("publish: %w", err)) != relay.ErrorPermanent {
			t.Fatalf("invalid work reached producer: %d %#v", count, err)
		}
	})
}

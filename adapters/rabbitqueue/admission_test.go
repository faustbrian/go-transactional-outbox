package outboxrabbitqueue_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	queue "github.com/faustbrian/go-rabbitmq-queues"
	bridge "github.com/faustbrian/go-transactional-outbox/adapters/rabbitqueue"
	"github.com/faustbrian/go-transactional-outbox/v2/relay"
)

func TestProducerAdmissionAndCancellation(t *testing.T) {
	t.Parallel()
	var calls int
	cause := errors.New("lost connection")
	send := func(ctx context.Context, p queue.Publication) (queue.PublishResult, error) {
		calls++
		if p.Message.MessageID == "bad-state" {
			return queue.PublishResult{State: queue.PublishReturned, Return: &queue.Return{}}, cause
		}
		return queue.PublishResult{State: queue.PublishAmbiguous}, errors.Join(context.Canceled, cause)
	}
	if p, err := bridge.New(nil, config()); p != nil || !errors.Is(err, bridge.ErrInvalidConfig) {
		t.Fatalf("missing producer: %v", err)
	}
	for _, change := range []func(*bridge.Config){
		func(c *bridge.Config) { c.Topic = "" },
		func(c *bridge.Config) { c.ContentType = "" },
		func(c *bridge.Config) { c.ExchangeKind = queue.ExchangeFanout },
		func(c *bridge.Config) { c.Limits.MaxHeaderEntries = -1 },
	} {
		c := config()
		change(&c)
		p, err := bridge.New(send, c)
		if p != nil || !errors.Is(err, bridge.ErrInvalidConfig) {
			t.Fatalf("invalid configuration accepted, err=%v", err)
		}
	}
	cfg := config()
	cfg.Exchange = ""
	cfg.ExchangeKind = queue.ExchangeDirect
	cfg.RoutingKey = "known.queue"
	cfg.Limits = queue.Limits{}
	pub, err := bridge.New(send, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var zero *bridge.Publisher
	uninitialized := new(bridge.Publisher)
	for _, p := range []*bridge.Publisher{zero, uninitialized} {
		if err := p.Publish(t.Context(), fixture()); !errors.Is(err, bridge.ErrInvalidConfig) {
			t.Fatalf("missing configuration: %v", err)
		}
	}
	stop, cancel := context.WithCancel(t.Context())
	cancel()
	if err := pub.Publish(stop, fixture()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
	if calls != 0 {
		t.Fatal("pre-admission failure reached producer")
	}
	proof := fixture()
	err = pub.Publish(t.Context(), proof)
	var detail *bridge.PublishError
	if !errors.As(err, &detail) || detail.State != queue.PublishAmbiguous || !errors.Is(err, context.Canceled) || !errors.Is(err, cause) || calls != 1 {
		t.Fatalf("lost prior transmission: %#v calls=%d", err, calls)
	}
	proof.ID = "bad-state"
	err = pub.Publish(t.Context(), proof)
	if !errors.As(err, &detail) || detail.State != queue.PublishReturned || !errors.Is(err, cause) || !errors.Is(err, queue.ErrPublishReturned) || bridge.ClassifyError(fmt.Errorf("handler: %w", err)) != relay.ErrorPermanent || calls != 2 {
		t.Fatalf("lost durable return: %#v calls=%d", err, calls)
	}
}

func TestApplicationPublicationRequiresDurabilityAndRouting(t *testing.T) {
	t.Parallel()
	base := queue.Publication{
		Exchange: "tracking", ExchangeKind: queue.ExchangeTopic, RoutingKey: "updates.created",
		DeliveryMode: queue.DeliveryPersistent, Mandatory: true, Message: queue.Message{MessageID: "evt-fixed", Body: []byte("original")},
	}
	var calls int
	send := func(context.Context, queue.Publication) (queue.PublishResult, error) { calls++; return confirmed() }
	for _, change := range []func(*queue.Publication){
		func(p *queue.Publication) { p.Mandatory = false },
		func(p *queue.Publication) { p.DeliveryMode = queue.DeliveryTransient },
		func(p *queue.Publication) { p.Message.MessageID = "" },
		func(p *queue.Publication) { p.Message.Headers = []queue.Header{queue.StringHeader("x-death", "value")} },
	} {
		work := base
		change(&work)
		err := bridge.Publish(t.Context(), send, work, queue.DefaultLimits())
		if !errors.Is(err, bridge.ErrInvalidEnvelope) || bridge.ClassifyError(err) != relay.ErrorPermanent {
			t.Fatalf("unexpected local result: %#v", err)
		}
	}
	if calls != 0 {
		t.Fatalf("invalid work reached producer %d times", calls)
	}
}

func TestParallelPublishersDoNotShareBodiesOrHeaders(t *testing.T) {
	t.Parallel()
	sent := make(chan queue.Publication, 2)
	release := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pub, err := bridge.New(func(ctx context.Context, p queue.Publication) (queue.PublishResult, error) {
		sent <- p
		select {
		case <-release:
			return confirmed()
		case <-ctx.Done():
			return queue.PublishResult{State: queue.PublishAmbiguous}, ctx.Err()
		}
	}, config())
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for _, id := range []string{"left", "right"} {
		go func() {
			event := fixture()
			event.ID = id
			event.Payload = []byte(id)
			event.Metadata = map[string]string{"trace": id}
			results <- pub.Publish(ctx, event)
		}()
	}
	a, b := <-sent, <-sent
	close(release)
	if err := errors.Join(<-results, <-results); err != nil {
		t.Fatal(err)
	}
	if a.Message.MessageID == b.Message.MessageID {
		t.Fatal("lost distinct IDs")
	}
	for _, got := range []queue.Message{a.Message, b.Message} {
		if got.MessageID != string(got.Body) || !slices.ContainsFunc(got.Headers, func(h queue.Header) bool { return h.Key == "trace" && h.String == got.MessageID }) {
			t.Fatal("mixed records")
		}
	}
}

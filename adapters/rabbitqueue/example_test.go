package outboxrabbitqueue_test

import (
	"context"
	"fmt"
	"time"

	queue "github.com/faustbrian/go-rabbitmq-queues"
	"github.com/faustbrian/go-transactional-outbox/adapters/rabbitqueue"
	outbox "github.com/faustbrian/go-transactional-outbox/v2"
)

func ExamplePublisher() {
	// In an application use producer.Publish on a live queue.Producer.
	send := func(_ context.Context, p queue.Publication) (queue.PublishResult, error) {
		fmt.Println(p.Message.MessageID, p.RoutingKey, string(p.Message.Body))
		return queue.PublishResult{State: queue.PublishConfirmed}, nil
	}
	publisher, err := outboxrabbitqueue.New(send, outboxrabbitqueue.Config{
		Topic: "parcel.ready", Exchange: "events", ExchangeKind: queue.ExchangeTopic,
		RoutingKey: "parcel.ready.eu", ContentType: "application/json", AppID: "fulfilment",
		Limits: queue.DefaultLimits(),
	})
	if err != nil {
		panic(err)
	}
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	err = publisher.Publish(context.Background(), outbox.Envelope{
		ID: "event-042", Topic: "parcel.ready", PayloadVersion: 1,
		CreatedAt: now, AvailableAt: now, Payload: []byte(`{"parcel":"042"}`),
	})
	if err != nil {
		panic(err)
	}
	// Output: event-042 parcel.ready.eu {"parcel":"042"}
}

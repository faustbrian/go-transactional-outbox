//go:build integration

package outboxrabbitqueue_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	queue "github.com/faustbrian/go-rabbitmq-queues"
	bridge "github.com/faustbrian/go-transactional-outbox/adapters/rabbitqueue"
	"github.com/faustbrian/go-transactional-outbox/v2/postgres"
	"github.com/faustbrian/go-transactional-outbox/v2/relay"
	amqp "github.com/rabbitmq/amqp091-go"
)

func broker(t *testing.T) (*amqp.Channel, *queue.Producer) {
	t.Helper()
	get := func(key string) string {
		value := os.Getenv("RABBITQUEUE_TEST_" + key)
		if value == "" {
			t.Fatal("start the isolated rabbitqueue testenv fixture first")
		}
		return value
	}
	port, err := strconv.ParseUint(get("PORT"), 10, 16)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := os.ReadFile(get("CA"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(authority) {
		t.Fatal("invalid fixture CA")
	}
	user, password := get("USER"), get("PASSWORD")
	client, err := amqp.DialConfig("amqps://"+net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port)))+"/", amqp.Config{
		SASL:            []amqp.Authentication{&amqp.PlainAuth{Username: user, Password: password}},
		TLSClientConfig: &tls.Config{ServerName: "localhost", RootCAs: roots, MinVersion: tls.VersionTLS13},
		Dial:            amqp.DefaultDial(10 * time.Second),
	})
	if err != nil {
		t.Fatalf("open fixture consumer: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	channel, err := client.Channel()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	producer, err := queue.OpenProducer(ctx, queue.ConnectionConfig{
		Endpoints:   []queue.Endpoint{{Host: "127.0.0.1", Port: uint16(port)}},
		VirtualHost: "/", Credentials: queue.CredentialProviderFunc(func(context.Context) (queue.Credentials, error) {
			return queue.Credentials{Username: user, Password: []byte(password)}, nil
		}),
		TLS:         queue.TLSConfig{ServerName: "localhost", RootCAs: [][]byte{authority}},
		DialTimeout: 8 * time.Second, Heartbeat: 8 * time.Second,
		Recovery: queue.RecoveryPolicy{MaxAttempts: 3, InitialDelay: 100 * time.Millisecond, MaxDelay: time.Second},
	}, queue.ProducerConfig{Limits: queue.DefaultLimits(), MaxOutstanding: 4, PublishTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("open native producer: %v", err)
	}
	t.Cleanup(func() {
		closed, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if err := producer.Close(closed); err != nil {
			t.Error(err)
		}
	})
	return channel, producer
}

// crashStore models only the gap after the broker accepts and before the
// delivered bit is durable. It provides no evidence about SQL lease fencing.
type crashStore struct {
	relay.Store
	attempts int
	settled  bool
}

var interrupted = errors.New("completion write interrupted")

func (s *crashStore) Claim(_ context.Context, request postgres.ClaimRequest) ([]postgres.Claim, error) {
	if s.settled {
		return nil, nil
	}
	s.attempts++
	event := fixture()
	event.Attempts = s.attempts
	return []postgres.Claim{{Envelope: event, Owner: request.Owner, LeaseToken: "claim-" + strconv.Itoa(s.attempts), LeasedUntil: time.Now().Add(request.LeaseDuration)}}, nil
}

func (s *crashStore) MarkDelivered(context.Context, postgres.LeaseRef) error {
	if s.attempts == 1 {
		return interrupted
	}
	s.settled = true
	return nil
}

func TestQueueConfirmationAndLostSettlement(t *testing.T) {
	ch, producer := broker(t)
	for _, kind := range []string{"classic", "quorum"} {
		t.Run(kind, func(t *testing.T) {
			cfg := config()
			cfg.Exchange = "events." + kind
			if err := ch.ExchangeDeclare(cfg.Exchange, "topic", true, false, false, false, nil); err != nil {
				t.Fatal(err)
			}
			q, err := ch.QueueDeclare("events-"+kind, true, false, false, false, amqp.Table{"x-queue-type": kind})
			if err != nil {
				t.Fatal(err)
			}
			if err := ch.QueueBind(q.Name, cfg.RoutingKey, cfg.Exchange, false, nil); err != nil {
				t.Fatal(err)
			}
			mustSeeReturn(t, producer, cfg)
			pub, err := bridge.New(producer.Publish, cfg)
			if err != nil {
				t.Fatal(err)
			}
			store := &crashStore{}
			for attempt := 1; attempt <= 2; attempt++ {
				run, err := relay.New(store, pub, relay.Config{Owner: "relay-" + strconv.Itoa(attempt), BatchSize: 1, Workers: 1, ClassifyError: bridge.ClassifyError})
				if err != nil {
					t.Fatal(err)
				}
				result, err := run.RunOnce(t.Context())
				if attempt == 1 {
					if !errors.Is(err, interrupted) || store.settled || result.Delivered != 0 {
						t.Fatalf("lost completion: %+v %v", result, err)
					}
				} else if err != nil || result.Delivered != 1 || !store.settled {
					t.Fatalf("reclaim: %+v %v", result, err)
				}
			}
			for range 2 {
				d, ok, err := ch.Get(q.Name, false)
				if err != nil || !ok {
					t.Fatalf("expected reconcilable publication, got delivery=%t: %v", ok, err)
				}
				checkDelivery(t, d, cfg)
				if err := d.Ack(false); err != nil {
					t.Fatal(err)
				}
			}
			if _, ok, err := ch.Get(q.Name, true); err != nil || ok {
				t.Fatalf("unexpected third publication: %v", err)
			}
		})
	}
}

func mustSeeReturn(t *testing.T, producer *queue.Producer, cfg bridge.Config) {
	t.Helper()
	cfg.RoutingKey = "missing.binding"
	pub, err := bridge.New(producer.Publish, cfg)
	if err != nil {
		t.Fatal(err)
	}
	err = pub.Publish(t.Context(), fixture())
	var outcome *bridge.PublishError
	if !errors.Is(err, queue.ErrPublishReturned) || !errors.As(err, &outcome) || outcome.State != queue.PublishReturned {
		t.Fatalf("unroutable publication returned %v", err)
	}
}

func checkDelivery(t *testing.T, d amqp.Delivery, cfg bridge.Config) {
	t.Helper()
	event := fixture()
	if d.MessageId != event.ID || !reflect.DeepEqual(d.Body, event.Payload) || d.ContentType != cfg.ContentType || d.Type != event.Topic || d.CorrelationId != "request-a" || d.AppId != cfg.AppID || d.RoutingKey != cfg.RoutingKey || d.Exchange != cfg.Exchange || d.DeliveryMode != amqp.Persistent || !d.Timestamp.Equal(event.CreatedAt.Truncate(time.Second)) {
		t.Fatal("routed publication changed delivery properties")
	}
	want := amqp.Table{"schema-version": int64(3), "ordering-key": "parcel-025", "idempotency-key": "effect-008", "traceparent": "trace-67"}
	for key, val := range want {
		if d.Headers[key] != val {
			t.Errorf("incorrect header %q", key)
		}
	}
}

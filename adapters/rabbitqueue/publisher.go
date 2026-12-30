// Package outboxrabbitqueue publishes outbox events as persistent, mandatory
// RabbitMQ Queue messages. It does not own connections, topology or settlement.
package outboxrabbitqueue

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"time"

	queue "github.com/faustbrian/go-rabbitmq-queues"
	outbox "github.com/faustbrian/go-transactional-outbox/v2"
	"github.com/faustbrian/go-transactional-outbox/v2/relay"
)

var (
	// ErrInvalidConfig identifies a missing producer or an unusable fixed route.
	ErrInvalidConfig = errors.New("outbox/rabbitqueue: invalid publisher configuration")
	// ErrInvalidEnvelope means local validation prevented a send.
	ErrInvalidEnvelope = errors.New("outbox/rabbitqueue: invalid publication")
	// ErrInvalidOutcome marks missing or contradictory transport evidence.
	ErrInvalidOutcome = errors.New("outbox/rabbitqueue: inconsistent publication outcome")
)

// PublishFunc is the synchronous, confirm-aware method of a borrowed Queue
// producer. It must honor the context and support concurrent calls. The caller
// keeps the receiver alive until all calls have finished.
type PublishFunc func(context.Context, queue.Publication) (queue.PublishResult, error)

// Config binds one logical outbox topic to an existing broker route. Nothing
// declares an exchange or binding. Use an explicit direct kind for the default
// exchange. Zero Limits selects queue.DefaultLimits.
type Config struct {
	// Topic is the only outbox topic admitted by this publisher.
	Topic string
	// Exchange, ExchangeKind and RoutingKey are passed verbatim to the producer.
	Exchange     string
	ExchangeKind queue.ExchangeKind
	RoutingKey   string
	// ContentType describes the opaque bytes. No encoding is inferred.
	ContentType string
	// AppID is an optional application identity on the wire.
	AppID string
	// Limits bounds the complete AMQP publication, including generated headers.
	Limits queue.Limits
}

// Publisher is immutable after construction. It makes at most one producer
// call per Publish and never closes the borrowed producer.
type Publisher struct {
	send   PublishFunc
	config Config
}

// New binds a producer method to a fixed target. Supply a live receiver, e.g.
// producer.Publish. The caller controls producer timeouts and shutdown.
func New(send PublishFunc, config Config) (*Publisher, error) {
	if send == nil || config.Topic == "" || config.ContentType == "" {
		return nil, ErrInvalidConfig
	}
	if config.Limits == (queue.Limits{}) {
		config.Limits = queue.DefaultLimits()
	}
	publisher := &Publisher{send: send, config: config}
	probe := publisher.publication(outbox.Envelope{ID: "1", Topic: config.Topic, PayloadVersion: 1})
	if err := probe.Validate(config.Limits); err != nil {
		return nil, errors.Join(ErrInvalidConfig, err)
	}
	return publisher, nil
}

// Publish maps a persisted event without re-encoding its payload. The caller
// must not mutate the input during this call. Reclaims retain the original ID
// and body regardless of attempt count or when the lease was acquired.
func (publisher *Publisher) Publish(ctx context.Context, event outbox.Envelope) error {
	if publisher == nil || publisher.send == nil {
		return notSent(event.ID, ErrInvalidConfig)
	}
	if event.Topic != publisher.config.Topic || event.Attempts < 0 {
		return notSent(event.ID, ErrInvalidEnvelope)
	}
	event.Attempts = 0 // Validate the immutable insert fields, not mutable relay bookkeeping.
	if err := event.ValidateForInsert(outbox.DefaultLimits()); err != nil {
		return notSent(event.ID, errors.Join(ErrInvalidEnvelope, err))
	}
	for key := range event.Metadata {
		switch key {
		case "schema-version", "ordering-key", "idempotency-key":
			return notSent(event.ID, errors.Join(ErrInvalidEnvelope, queue.ErrDuplicateHeader))
		}
	}
	publication := publisher.publication(event)
	return Publish(ctx, publisher.send, publication, publisher.config.Limits)
}

func (publisher *Publisher) publication(event outbox.Envelope) queue.Publication {
	cfg := publisher.config
	headers := []queue.Header{queue.Int64Header("schema-version", int64(event.PayloadVersion))}
	if event.OrderingKey != "" {
		headers = append(headers, queue.StringHeader("ordering-key", event.OrderingKey))
	}
	if event.IdempotencyKey != "" {
		headers = append(headers, queue.StringHeader("idempotency-key", event.IdempotencyKey))
	}
	keys := make([]string, 0, len(event.Metadata))
	for key := range event.Metadata {
		if key != "correlation-id" {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	for _, key := range keys {
		headers = append(headers, queue.StringHeader(key, event.Metadata[key]))
	}
	return queue.Publication{
		Exchange: cfg.Exchange, ExchangeKind: cfg.ExchangeKind, RoutingKey: cfg.RoutingKey,
		Mandatory: true, DeliveryMode: queue.DeliveryPersistent,
		Message: queue.Message{
			Body: event.Payload, MessageID: event.ID, CorrelationID: event.Metadata["correlation-id"],
			ContentType: cfg.ContentType, Type: event.Topic, AppID: cfg.AppID,
			Timestamp: event.CreatedAt.UTC().Truncate(time.Second), Headers: headers,
		},
	}
}

// Publish validates an already mapped publication and waits for the native
// producer's outcome. Use this entry point for application-specific envelopes
// and routes. The caller owns validation of its schema and event identity.
func Publish(ctx context.Context, send PublishFunc, publication queue.Publication, limits queue.Limits) error {
	id := publication.Message.MessageID
	if ctx == nil || send == nil {
		return notSent(id, ErrInvalidConfig)
	}
	if err := ctx.Err(); err != nil {
		return notSent(id, err)
	}
	if !publication.Mandatory || publication.DeliveryMode != queue.DeliveryPersistent {
		return notSent(id, ErrInvalidEnvelope)
	}
	if err := publication.Validate(limits); err != nil {
		return notSent(id, errors.Join(ErrInvalidEnvelope, err))
	}
	message := &publication.Message
	message.Body = bytes.Clone(message.Body)
	message.Headers = slices.Clone(message.Headers)
	for i := range message.Headers {
		message.Headers[i].Bytes = bytes.Clone(message.Headers[i].Bytes)
	}
	if message.Priority != nil {
		value := *message.Priority
		message.Priority = &value
	}
	if message.Expiration != nil {
		duration := *message.Expiration
		message.Expiration = &duration
	}
	result, err := send(ctx, publication)
	return outcome(id, result, err)
}

// PublishError distinguishes an unsent record from a broker return, rejection
// or uncertain acceptance. MessageID is the stable application identity, not
// a delivery receipt. Unwrap retains the native or caller-supplied cause.
type PublishError struct {
	// State is the observed outcome, ambiguous if the observation is inconsistent.
	State queue.PublishState
	// MessageID identifies the original event, including after a lost confirm.
	MessageID string
	cause     error
}

func (failure *PublishError) Error() string { return "outbox/rabbitqueue: publication failed" }
func (failure *PublishError) Unwrap() error { return failure.cause }

func notSent(id string, cause error) error {
	return &PublishError{MessageID: id, State: queue.PublishNotSent, cause: cause}
}

func outcome(id string, result queue.PublishResult, err error) error {
	if !result.Valid() || result.State == queue.PublishConfirmed && err != nil {
		return &PublishError{MessageID: id, State: queue.PublishAmbiguous, cause: errors.Join(ErrInvalidOutcome, queue.ErrPublishAmbiguous, err)}
	}
	var reason error
	switch result.State {
	case queue.PublishConfirmed:
		return nil
	case queue.PublishNotSent:
		if err == nil {
			err = queue.ErrProducerUnavailable
		}
	case queue.PublishReturned:
		reason = queue.ErrPublishReturned
	case queue.PublishRejected:
		reason = queue.ErrPublishRejected
	case queue.PublishAmbiguous:
		reason = queue.ErrPublishAmbiguous
	}
	if reason != nil && !errors.Is(err, reason) {
		err = errors.Join(reason, err)
	}
	return &PublishError{MessageID: id, State: result.State, cause: err}
}

// ClassifyError marks invalid records and unroutable returns as permanent.
// Other failures are transient. Ambiguous publication can duplicate delivery;
// callers requiring reconciliation must inspect PublishError before settlement.
func ClassifyError(err error) relay.ErrorClass {
	var failure *PublishError
	if errors.As(err, &failure) && failure != nil {
		if failure.State == queue.PublishReturned || failure.State == queue.PublishNotSent && errors.Is(err, ErrInvalidEnvelope) {
			return relay.ErrorPermanent
		}
	}
	return relay.ErrorTransient
}

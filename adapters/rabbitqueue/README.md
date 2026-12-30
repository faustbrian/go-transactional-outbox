# Outbox publisher for RabbitMQ Queues

Use this module for native AMQP 0-9-1 Queue confirms. The [job adapter](../queue/README.md)
encodes worker jobs. [RabbitMQ Streams](../rabbitstream/README.md) uses a separate
protocol. Neither format is used here.

## Publish an event

Install `github.com/faustbrian/go-transactional-outbox/adapters/rabbitqueue@v1.0.0` with Go 1.27 or newer.
Construct the producer with the released [native Queue client](https://github.com/faustbrian/go-rabbitmq-queues).
The application owns the producer, its TLS credentials and its shutdown.
Pass the method of a live producer to `New`:

```go
publisher, err := outboxrabbitqueue.New(producer.Publish, outboxrabbitqueue.Config{
    Topic: "parcel.ready", Exchange: "events", ExchangeKind: queue.ExchangeTopic,
    RoutingKey: "parcel.ready.eu", ContentType: "application/json", AppID: "fulfilment",
    Limits: queue.DefaultLimits(),
})
```

The example imports `github.com/faustbrian/go-rabbitmq-queues` as `queue`. Application startup
must provision and verify the binding first. A publisher accepts one exact topic
and never declares topology. An ordering key is not a routing fallback.
The producer enforces its own bounds and outstanding-confirm budget. Match the
configured limits to it. Calls share the producer and honor its context, timeout
and recovery policy. Stop the relay before closing the producer.

## Wire contract

The adapter sends persistent, mandatory messages. It maps ID to MessageID,
topic to Type, the original opaque payload to Body, and the UTC creation time
to the AMQP timestamp with fractional seconds discarded. The signed 64-bit header
`schema-version` carries PayloadVersion. Nonempty ordering and idempotency
keys become string headers `ordering-key` and `idempotency-key`. These three
names are reserved even when optional fields are absent. The metadata entry
`correlation-id` becomes CorrelationID. All other metadata becomes string
headers in key order. Only put information intended for recipients in metadata.

The insert validator checks retained fields with the default outbox limits.
Claim attempts and lease times do not supply a new ID, a TTL or a delay.
The adapter validates the complete publication against the native limits
before handing it off. A second attempt can duplicate the same message.

Use `outboxrabbitqueue.Publish(ctx, producer.Publish, publication, limits)`
for an application-specific contract. Build and validate the event body, route,
properties and headers first, including its stable MessageID. This entry point
does not add headers, re-encode the body or invent a new ID. It requires the
same mandatory and persistent settings. Supply explicit nonzero limits.

## Handling failures

Only a valid confirmed result with no error means success. A confirmation does
not prove a downstream effect. Observe the state with
`errors.As(err, &failure)` where `failure` is a `*outboxrabbitqueue.PublishError`.
Do not log untrusted broker details or wrapped transport text.

| State | What the caller knows | Default ClassifyError decision |
| --- | --- | --- |
| Not sent | No transmission. Fix invalid inputs before retrying. | Permanent for invalid messages, otherwise transient |
| Rejected | Negative broker confirmation. | Transient |
| Returned | The mandatory publication was not routed. | Permanent |
| Ambiguous | The publication may have reached the broker. Reconcile by MessageID. | Transient |

Invalid or contradictory native outcomes count as ambiguous. Cancellation
before admission does not send anything. No call loops or retries internally.
The relay's binary classification cannot express a hold on an unsettled claim.
Do not use the default relay policy where the application must stop instead
of scheduling retry or dead-lettering. Require transactional deduplication
at each consumer: the process can die between confirmation and settlement.

## Verify the broker boundary

From a repository checkout and with Docker available:

```sh
(
  set -eu
  scratch=$(mktemp -d)
  trap 'rm -rf "$scratch"' EXIT
  export GOWORK=off GOCACHE="$scratch/build" GOMODCACHE="$scratch/modules" GOTMPDIR="$scratch"
  (cd tools && go build -o "$scratch/testenv" ./testenv)
  (cd adapters/rabbitqueue && "$scratch/testenv" -services=rabbitqueue -- go test -tags=integration -count=1 .)
)
```

The fixture starts a disposable loopback TLS broker. Tests inspect classic
and quorum deliveries independently, verify mandatory returns and simulate a
lost delivery write in a relay store after a confirmed send. The two deliveries
carry identical IDs and bytes. This is not a test of database fencing, cluster
failover or exactly-once processing.

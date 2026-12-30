# Changelog

## Unreleased

## 1.0.0 - 2026-12-30

### Added

- Publish outbox envelopes and prebuilt AMQP 0-9-1 publications through
  go-rabbitmq-queues. Only a confirmed publication without a return or error
  counts as accepted. Retries keep the original message ID and body.

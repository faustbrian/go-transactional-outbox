package outboxqueue

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/faustbrian/go-queue/v2/job"
)

// PublishJob publishes an existing worker payload without the JSON Task
// wrapper. Supply a stable Metadata.OriginalID for replay and the job policy
// expected by the consumer. Only the application's codec owns the body.
//
// Inputs must remain stable during the call. The queue receives owned bytes,
// metadata and options. Concurrent calls require a concurrent-safe
// queue. Cancellation before admission rejects the job; once Queue starts,
// PublishJob waits for its result. Use OutcomeOf on failure. As with Publish,
// acceptance is not execution or durable outbox settlement.
func (publisher *Publisher) PublishJob(ctx context.Context, payload []byte, options job.AllowOption) error {
	if err := checkContext(ctx); err != nil {
		return err
	}
	if len(payload) >= job.DefaultMaxMessageBytes ||
		len(payload) > publisher.limits.MaxContentBytes || len(payload) > publisher.limits.MaxTaskBytes {
		return publicationFailure(
			AcceptanceRejected,
			DispositionPermanent,
			fmt.Errorf("%w: %w", ErrTaskTooLarge, job.ErrMessageTooLarge),
		)
	}
	if err := validateJobMetadata(options.Metadata, publisher.limits); err != nil {
		return publicationFailure(AcceptanceRejected, DispositionPermanent, err)
	}

	queued := job.NewMessage(message(payload), options)
	if err := queued.Validate(); err != nil {
		return publicationFailure(AcceptanceRejected, DispositionPermanent, err)
	}

	// NewMessage owns its metadata, but the queue also receives the optional
	// policy pointers. Preserve omissions rather than supplying new defaults.
	options.Metadata = queued.Metadata
	options.RetryCount = copyOption(options.RetryCount)
	options.RetryDelay = copyOption(options.RetryDelay)
	options.RetryFactor = copyOption(options.RetryFactor)
	options.RetryMin = copyOption(options.RetryMin)
	options.RetryMax = copyOption(options.RetryMax)
	options.Jitter = copyOption(options.Jitter)
	options.Timeout = copyOption(options.Timeout)

	return publisher.submit(ctx, &queued, options)
}

func copyOption[T any](value *T) *T {
	if value == nil {
		return nil
	}

	return new(*value)
}

func validateJobMetadata(metadata *job.Metadata, limits Limits) error {
	if metadata == nil || strings.TrimSpace(metadata.OriginalID) == "" {
		return ErrInvalidEnvelope
	}
	if err := metadata.Validate(); err != nil {
		return err
	}
	for _, value := range []string{
		metadata.OriginalID, metadata.PayloadSchemaVersion, metadata.ContentType, metadata.HandlerType,
		metadata.JobType, metadata.RetryPolicy, metadata.TraceID, metadata.TenantID, metadata.ProducerVersion,
	} {
		if len(value) > limits.MaxIdentityBytes || !utf8.ValidString(value) {
			return ErrInvalidEnvelope
		}
	}
	entries, size := 0, 0
	for _, fields := range []map[string]string{metadata.Tags, metadata.Correlation, metadata.TraceContext} {
		entries += len(fields)
		if entries > limits.MaxMetadataEntries {
			return ErrInvalidEnvelope
		}
		for key, value := range fields {
			size += len(key) + len(value)
			if size > limits.MaxMetadataBytes || len(key) > limits.MaxIdentityBytes ||
				!utf8.ValidString(key) || !utf8.ValidString(value) {
				return ErrInvalidEnvelope
			}
		}
	}

	return nil
}

func checkContext(ctx context.Context) error {
	if ctx == nil {
		return publicationFailure(AcceptanceRejected, DispositionPermanent, ErrContextRequired)
	}
	if err := ctx.Err(); err != nil {
		return publicationFailure(AcceptanceRejected, DispositionCanceled, err)
	}

	return nil
}

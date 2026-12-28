package outboxqueue_test

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	firstpartyqueue "github.com/faustbrian/go-queue/v2"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/faustbrian/go-transactional-outbox/adapters/queue/v3"
)

func TestPublishJobPreservesWorkerContract(t *testing.T) {
	t.Parallel()

	const original = "job-01"
	body := []byte("{ \"schema\": 1, \"id\": \"job-01\" }\n")
	sent := time.Unix(1_800_000_000, 123).UTC()
	for _, attempts := range []int64{0, 4, 7} {
		options := job.AllowOption{
			RetryCount: job.Int64(attempts), RetryFactor: job.Float64(2),
			RetryMin: job.Time(30 * time.Second), RetryMax: job.Time(15 * time.Minute),
			Jitter: job.Bool(true), Timeout: job.Time(2 * time.Hour),
			Metadata: &job.Metadata{
				OriginalID: original, EnqueuedAt: &sent, PayloadSchemaVersion: "1",
				ContentType: "application/json", HandlerType: "import", JobType: "load",
				RetryPolicy: "source-v1", ProducerVersion: "2.3.4", TraceID: "span",
				Tags: map[string]string{"source": "cities"},
			},
		}
		recorder := &recordingQueue{}
		publisher, err := outboxqueue.New(recorder)
		if err != nil {
			t.Fatal(err)
		}
		if err := publisher.PublishJob(t.Context(), body, options); err != nil {
			t.Fatal(err)
		}
		if recorder.calls != 1 || len(recorder.options) != 1 {
			t.Fatalf("queue calls/options = %d/%d", recorder.calls, len(recorder.options))
		}
		if !reflect.DeepEqual(recorder.options[0], options) {
			t.Fatal("queue policy changed before worker defaults")
		}
		queued := job.NewMessage(recorder.message, recorder.options...)
		got, err := job.DecodeE(queued.Bytes(), job.DefaultMaxMessageBytes)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Body, body) || !reflect.DeepEqual(got.Metadata, options.Metadata) {
			t.Fatal("worker received a different body or operational identity")
		}
		if got.RetryCount != attempts || got.RetryFactor != 2 || !got.Jitter ||
			got.RetryMin != 30*time.Second || got.RetryMax != 15*time.Minute || got.Timeout != 2*time.Hour {
			t.Fatal("worker execution policy changed")
		}
	}
}

func TestPublishJobOwnsQueueSnapshot(t *testing.T) {
	t.Parallel()

	payload := []byte{0, 0xff, 1}
	when := time.Unix(12345, 0).UTC()
	options := job.AllowOption{
		RetryCount: job.Int64(4), RetryDelay: job.Time(time.Second),
		Jitter: job.Bool(false), Timeout: job.Time(time.Minute),
		Metadata: &job.Metadata{
			OriginalID: "same", EnqueuedAt: &when, Tags: map[string]string{"n": "one"},
			Correlation: map[string]string{"ref": "cart"}, TraceContext: map[string]string{"carrier": "header"},
		},
	}
	recorder := &recordingQueue{}
	publisher, err := outboxqueue.New(recorder)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.PublishJob(t.Context(), payload, options); err != nil {
		t.Fatal(err)
	}
	payload[0] = 3
	when = time.Time{}
	*options.RetryCount = 0
	*options.RetryDelay = 0
	*options.Jitter = true
	*options.Timeout = time.Second
	options.Metadata.OriginalID = "changed"
	options.Metadata.Tags["n"] = "two"
	options.Metadata.Correlation["ref"] = "changed"
	options.Metadata.TraceContext["carrier"] = "changed"
	recorder.message.Bytes()[0] = 4
	got := job.NewMessage(recorder.message, recorder.options...)
	if !bytes.Equal(got.Body, []byte{0, 0xff, 1}) || got.RetryCount != 4 ||
		got.RetryDelay != time.Second || got.Jitter || got.Timeout != time.Minute ||
		got.Metadata.OriginalID != "same" || !got.Metadata.EnqueuedAt.Equal(time.Unix(12345, 0)) ||
		got.Metadata.Tags["n"] != "one" || got.Metadata.Correlation["ref"] != "cart" ||
		got.Metadata.TraceContext["carrier"] != "header" {
		t.Fatal("queue snapshot shares caller state")
	}
}

func TestPublishJobKeepsBackendOutcome(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		cause       error
		acceptance  outboxqueue.Acceptance
		disposition outboxqueue.Disposition
	}{
		{firstpartyqueue.ErrQueueShutdown, outboxqueue.AcceptanceRejected, outboxqueue.DispositionRetryable},
		{firstpartyqueue.ErrMaxCapacity, outboxqueue.AcceptanceRejected, outboxqueue.DispositionRetryable},
		{context.Canceled, outboxqueue.AcceptanceUnknown, outboxqueue.DispositionCanceled},
		{errors.New("backend details"), outboxqueue.AcceptanceUnknown, outboxqueue.DispositionRetryable},
	} {
		recorder := &recordingQueue{err: test.cause}
		publisher, err := outboxqueue.New(recorder)
		if err != nil {
			t.Fatal(err)
		}
		err = publisher.PublishJob(t.Context(), []byte("job"), job.AllowOption{
			Metadata: &job.Metadata{OriginalID: "stable"},
		})
		got := outboxqueue.OutcomeOf(err)
		if got.Acceptance != test.acceptance || got.Disposition != test.disposition ||
			!errors.Is(err, test.cause) || recorder.calls != 1 || strings.Contains(err.Error(), "backend details") {
			t.Fatalf("publication outcome = %+v, error = %v", got, err)
		}
	}
}

func TestPublishJobRefusesInvalidJobsBeforeAdmission(t *testing.T) {
	t.Parallel()

	impossibleTime := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	stop, cancel := context.WithCancel(t.Context())
	cancel()
	known := job.AllowOption{Metadata: &job.Metadata{OriginalID: "a"}}
	for _, test := range []struct {
		name    string
		ctx     context.Context
		payload []byte
		options job.AllowOption
		want    error
	}{
		{"nil context", nil, nil, known, outboxqueue.ErrContextRequired},
		{"stopped", stop, nil, known, context.Canceled},
		{"no identity", t.Context(), nil, job.AllowOption{}, outboxqueue.ErrInvalidEnvelope},
		{"blank ID", t.Context(), nil, job.AllowOption{
			Metadata: &job.Metadata{OriginalID: " "},
		}, outboxqueue.ErrInvalidEnvelope},
		{"empty ID", t.Context(), nil, job.AllowOption{Metadata: &job.Metadata{}}, outboxqueue.ErrInvalidEnvelope},
		{"negative attempts", t.Context(), nil, job.AllowOption{
			Metadata: known.Metadata, RetryCount: job.Int64(-1),
		}, job.ErrInvalidMessage},
		{"invalid timeout", t.Context(), nil, job.AllowOption{
			Metadata: known.Metadata, Timeout: job.Time(-time.Second),
		}, job.ErrInvalidMessage},
		{"invalid metadata", t.Context(), nil, job.AllowOption{
			Metadata: &job.Metadata{OriginalID: "a", Tags: map[string]string{"": "secret"}},
		}, job.ErrInvalidMessage},
		{"unencodable time", t.Context(), nil, job.AllowOption{
			Metadata: &job.Metadata{OriginalID: "a", EnqueuedAt: &impossibleTime},
		}, job.ErrInvalidMessage},
		{"oversized body", t.Context(), make([]byte, job.DefaultMaxMessageBytes), known, job.ErrMessageTooLarge},
		{"too large on the wire", t.Context(), make([]byte, job.DefaultMaxMessageBytes-1), known, job.ErrMessageTooLarge},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			recorder := &recordingQueue{}
			publisher, err := outboxqueue.New(recorder)
			if err != nil {
				t.Fatal(err)
			}
			err = publisher.PublishJob(test.ctx, test.payload, test.options)
			outcome := outboxqueue.OutcomeOf(err)
			if recorder.calls != 0 || !errors.Is(err, test.want) || outcome.Acceptance != outboxqueue.AcceptanceRejected {
				t.Fatalf("admission error/calls = %v/%d, want %v/0", err, recorder.calls, test.want)
			}
			if test.ctx == stop && outcome.Disposition != outboxqueue.DispositionCanceled {
				t.Fatalf("canceled disposition = %v", outcome.Disposition)
			}
			if test.ctx != stop && outcome.Disposition != outboxqueue.DispositionPermanent {
				t.Fatalf("invalid job disposition = %v", outcome.Disposition)
			}
		})
	}
}

func TestPublishJobUsesConfiguredBounds(t *testing.T) {
	t.Parallel()

	limits := outboxqueue.Limits{
		MaxTaskBytes: 4, MaxIdentityBytes: 2, MaxContentBytes: 5,
		MaxMetadataEntries: 1, MaxMetadataBytes: 3,
	}
	recorder := &recordingQueue{}
	publisher, err := outboxqueue.New(recorder, outboxqueue.WithLimits(limits))
	if err != nil {
		t.Fatal(err)
	}
	stable := &job.Metadata{OriginalID: "id", Tags: map[string]string{"ab": "c"}}
	if err := publisher.PublishJob(t.Context(), []byte("1234"), job.AllowOption{Metadata: stable}); err != nil {
		t.Fatal(err)
	}
	for _, metadata := range []*job.Metadata{
		{OriginalID: "abc"},
		{OriginalID: "id", HandlerType: "abc"},
		{OriginalID: "id", Tags: map[string]string{"abc": "v"}},
		{OriginalID: "id", Tags: map[string]string{"ab": "cd"}},
		{OriginalID: "id", Tags: map[string]string{"a": "x"}, Correlation: map[string]string{"b": "y"}},
		{OriginalID: "id", TraceContext: map[string]string{"a": "\xff"}},
	} {
		err := publisher.PublishJob(t.Context(), []byte("1234"), job.AllowOption{Metadata: metadata})
		if !errors.Is(err, outboxqueue.ErrInvalidEnvelope) || recorder.calls != 1 {
			t.Fatalf("invalid metadata error/calls = %v/%d", err, recorder.calls)
		}
	}
	err = publisher.PublishJob(t.Context(), []byte("12345"), job.AllowOption{Metadata: stable})
	if !errors.Is(err, outboxqueue.ErrTaskTooLarge) || !errors.Is(err, job.ErrMessageTooLarge) || recorder.calls != 1 {
		t.Fatalf("oversize error/calls = %v/%d", err, recorder.calls)
	}
}

func TestPublishJobRejectsOversizeContentWithinTaskLimit(t *testing.T) {
	t.Parallel()

	limits := outboxqueue.DefaultLimits()
	limits.MaxContentBytes = 3
	recorder := &recordingQueue{}
	publisher, err := outboxqueue.New(recorder, outboxqueue.WithLimits(limits))
	if err != nil {
		t.Fatal(err)
	}
	options := job.AllowOption{Metadata: &job.Metadata{OriginalID: "one"}}
	if err := publisher.PublishJob(t.Context(), []byte("123"), options); err != nil {
		t.Fatal(err)
	}
	err = publisher.PublishJob(t.Context(), []byte("1234"), options)
	if !errors.Is(err, outboxqueue.ErrTaskTooLarge) || recorder.calls != 1 {
		t.Fatalf("content over cap error/calls = %v/%d", err, recorder.calls)
	}
}

func TestPublishJobWaitsForProducerAfterCancellation(t *testing.T) {
	t.Parallel()

	queue := &blockingQueue{started: make(chan struct{}), release: make(chan struct{})}
	publisher, err := outboxqueue.New(queue)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- publisher.PublishJob(ctx, []byte("job"), job.AllowOption{Metadata: &job.Metadata{OriginalID: "one"}})
	}()
	select {
	case <-queue.started:
	case <-time.After(time.Second):
		close(queue.release)
		t.Fatal("producer not entered")
	}
	cancel()
	select {
	case err := <-done:
		close(queue.release)
		t.Fatalf("producer was still running when publication returned: %v", err)
	default:
	}
	close(queue.release)
	if err := <-done; err != nil {
		t.Fatalf("accepted publish changed after cancellation: %v", err)
	}
}

func TestPublishJobReportsUnknownAcceptanceAfterPanic(t *testing.T) {
	t.Parallel()

	publisher, err := outboxqueue.New(panicQueue{})
	if err != nil {
		t.Fatal(err)
	}
	err = publisher.PublishJob(t.Context(), []byte("job"), job.AllowOption{Metadata: &job.Metadata{OriginalID: "one"}})
	want := outboxqueue.PublishOutcome{
		Acceptance:  outboxqueue.AcceptanceUnknown,
		Disposition: outboxqueue.DispositionRetryable,
	}
	if !errors.Is(err, outboxqueue.ErrQueuePanic) || outboxqueue.OutcomeOf(err) != want {
		t.Fatalf("panic error/outcome = %v/%#v", err, outboxqueue.OutcomeOf(err))
	}
}

func FuzzPublishJob(f *testing.F) {
	f.Add([]byte("postal-job"), "job-01", "en", int64(4), int64(time.Minute))
	f.Add([]byte{0xff, 0, 0xf0}, "bin", "fi", int64(0), int64(time.Second))
	f.Add([]byte{}, "", "", int64(-1), int64(-1))
	f.Fuzz(func(t *testing.T, payload []byte, id, locale string, retries, budget int64) {
		recorder := &recordingQueue{}
		publisher, err := outboxqueue.New(recorder)
		if err != nil {
			t.Fatal(err)
		}
		options := job.AllowOption{
			RetryCount: job.Int64(retries), Timeout: job.Time(time.Duration(budget)),
			Metadata: &job.Metadata{OriginalID: id, Tags: map[string]string{"locale": locale}},
		}
		if err := publisher.PublishJob(t.Context(), payload, options); err != nil {
			if len(payload) <= 4096 && len(id) <= 32 && len(locale) <= 32 && strings.TrimSpace(id) != "" &&
				utf8.ValidString(id) && utf8.ValidString(locale) {
				native := job.NewMessage(testMessage(payload), options)
				if native.Validate() == nil {
					t.Fatalf("valid bounded worker job rejected: %v", err)
				}
			}
			if recorder.calls != 0 || outboxqueue.OutcomeOf(err).Acceptance != outboxqueue.AcceptanceRejected {
				t.Fatal("invalid job reached the producer")
			}
			return
		}
		if recorder.calls != 1 || len(recorder.options) != 1 {
			t.Fatal("accepted job must reach the producer exactly once")
		}
		m := job.NewMessage(recorder.message, recorder.options...)
		got, err := job.DecodeE(m.Bytes(), job.DefaultMaxMessageBytes)
		if err != nil || !bytes.Equal(got.Body, payload) || got.Metadata == nil ||
			got.Metadata.OriginalID != id || got.Metadata.Tags["locale"] != locale ||
			got.RetryCount != retries || got.Timeout != time.Duration(budget) {
			t.Fatal("accepted job no longer matches worker input")
		}
	})
}

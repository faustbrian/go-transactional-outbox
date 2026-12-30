package relay

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// ErrInvalidFence prevents publishing or settling a malformed, expired or
// incorrectly renewed claim. There is deliberately no best-effort release.
var ErrInvalidFence = errors.New("outbox/relay: invalid publication fence")

// LeaseRequest admits at most Limit eligible records at At. The store owns
// ordering, head locking, attempt limits and atomic generation advancement.
type LeaseRequest struct {
	Owner     string
	Limit     int
	At        time.Time
	ExpiresAt time.Time
}

// Fence identifies one durable claim. Renewal changes UpdatedAt and ExpiresAt,
// never the identity, attempt count or generation. Reclaim must advance the
// generation even when the owner label is reused.
type Fence struct {
	ID         string
	Owner      string
	Generation uint64
	Attempts   uint32
	UpdatedAt  time.Time
	ExpiresAt  time.Time
}

// LeasedStore owns atomic persistence on an existing application schema.
// C is an owned, immutable claimed record; D is an application decision (for
// example retry at a particular time, terminal failure or quarantine).
// Release locks before returning claims. Every write must compare the original
// record and its live fence, including the exact expiry, in the same transaction.
// Refuse stale or unexpected affected-row counts. Never retry a lost commit.
type LeasedStore[C, D any] interface {
	Claim(context.Context, LeaseRequest) ([]C, error)
	// Renew returns the replacement record with the requested update and expiry.
	Renew(ctx context.Context, current C, at, expiresAt time.Time) (C, error)
	// Complete persists an accepted publication, not a consumer acknowledgement.
	Complete(ctx context.Context, current C, at time.Time) error
	// SettleFailure persists only the application's explicit decision.
	SettleFailure(ctx context.Context, current C, decision D, at time.Time) error
}

// LeasedConfig describes a sequential, fail-fast publisher. All callbacks are
// synchronous and borrowed for the lifetime of the worker. They must cooperate
// with cancellation, bound their own I/O and not mutate their inputs.
type LeasedConfig[C, D any] struct {
	Owner         string
	BatchSize     int
	LeaseDuration time.Duration
	RenewBefore   time.Duration
	IdleDelay     time.Duration
	// Now supplies the persistence clock. Times are normalized to UTC microseconds.
	Now func() time.Time
	// Wait is called only after an empty batch. Nil uses a cancellable timer.
	Wait func(context.Context, time.Duration) error
	// Proof validates the application record and returns its matching lease.
	Proof func(C) (Fence, error)
	// SameRecord compares all retained facts other than lease timestamps.
	SameRecord func(before, after C) bool
	// Publish validates the wire schema and makes one attempt. A nil return means
	// definite acceptance. No lease renewal runs concurrently with the call.
	Publish func(context.Context, C) error
	// Classify receives only publication failures. Return an error to retain
	// the lease and stop, including on the last attempt. No default retry applies.
	Classify func(C, error) (D, error)
}

// LeasedResult counts committed transitions, not sends. A claim can remain
// unsettled after broker confirmation. Reconciliation may deliver it again.
type LeasedResult struct {
	Claimed         int
	Published       int
	SettledFailures int
}

// Leased drains one record at a time, with no background heartbeat or retry.
// Use one caller per worker. The caller owns store, publisher and shutdown.
type Leased[C, D any] struct {
	store  LeasedStore[C, D]
	config LeasedConfig[C, D]
}

// NewLeased builds a worker for a store with application-specific row facts
// and fenced transitions. The store must not be a typed nil. Durations use
// whole microseconds and the batch bound is 1 through 4096.
func NewLeased[C, D any](store LeasedStore[C, D], config LeasedConfig[C, D]) (*Leased[C, D], error) {
	if store == nil {
		return nil, ErrStoreRequired
	}
	if config.Publish == nil {
		return nil, ErrPublisherRequired
	}
	if strings.TrimSpace(config.Owner) == "" || config.BatchSize < 1 || config.BatchSize > 4096 ||
		config.Now == nil || config.Proof == nil || config.SameRecord == nil || config.Classify == nil ||
		config.RenewBefore <= 0 || config.RenewBefore >= config.LeaseDuration || config.IdleDelay <= 0 ||
		config.LeaseDuration%time.Microsecond != 0 || config.RenewBefore%time.Microsecond != 0 || config.IdleDelay%time.Microsecond != 0 {
		return nil, ErrInvalidConfig
	}
	if config.Wait == nil {
		config.Wait = waitContext
	}
	return &Leased[C, D]{store: store, config: config}, nil
}

// Run polls immediately after any nonempty batch. On cancellation or the
// first unresolved failure it returns the error without releasing any claim.
func (worker *Leased[C, D]) Run(ctx context.Context) error {
	for {
		result, err := worker.RunOnce(ctx)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if result.Claimed == 0 {
			if err := worker.config.Wait(ctx, worker.config.IdleDelay); err != nil {
				return fmt.Errorf("outbox/relay: wait for claims: %w", err)
			}
		}
	}
}

// RunOnce validates a whole batch before the first send. It stops at the
// first unresolved claim and reports only committed successes and failures.
// The store reclaims untouched leases after expiry. This is at-least-once
// publication, including after a lost completion acknowledgement.
func (worker *Leased[C, D]) RunOnce(ctx context.Context) (LeasedResult, error) {
	if worker == nil || worker.store == nil || ctx == nil {
		return LeasedResult{}, ErrInvalidConfig
	}
	if err := ctx.Err(); err != nil {
		return LeasedResult{}, err
	}
	at := worker.now()
	if err := ctx.Err(); err != nil {
		return LeasedResult{}, err
	}
	if at.IsZero() {
		return LeasedResult{}, ErrInvalidFence
	}
	req := LeaseRequest{Owner: worker.config.Owner, Limit: worker.config.BatchSize, At: at, ExpiresAt: at.Add(worker.config.LeaseDuration)}
	records, err := worker.store.Claim(ctx, req)
	if err != nil {
		return LeasedResult{}, fmt.Errorf("outbox/relay: claim leased batch: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return LeasedResult{}, err
	}
	proofs, err := worker.validateBatch(req, records)
	if err != nil {
		return LeasedResult{}, err
	}
	result := LeasedResult{Claimed: len(records)}
	for i, record := range records {
		accepted, err := worker.processLeased(ctx, record, proofs[i])
		if err != nil {
			return result, err
		}
		if accepted {
			result.Published++
		} else {
			result.SettledFailures++
		}
	}
	return result, nil
}

func (worker *Leased[C, D]) now() time.Time {
	return worker.config.Now().UTC().Truncate(time.Microsecond)
}

func (worker *Leased[C, D]) validateBatch(req LeaseRequest, records []C) ([]Fence, error) {
	if len(records) > req.Limit {
		return nil, ErrClaimBatchOverflow
	}
	proofs := make([]Fence, len(records))
	seen := make(map[string]struct{}, len(records))
	for i, record := range records {
		p, err := worker.config.Proof(record)
		if err != nil {
			return nil, errors.Join(ErrInvalidFence, err)
		}
		_, dup := seen[p.ID]
		if dup || p.ID == "" || p.Owner != req.Owner || p.Generation == 0 || p.Attempts == 0 || !p.UpdatedAt.Equal(req.At) || !p.ExpiresAt.Equal(req.ExpiresAt) {
			return nil, ErrInvalidFence
		}
		seen[p.ID] = struct{}{}
		proofs[i] = p
	}
	return proofs, nil
}

func (worker *Leased[C, D]) processLeased(ctx context.Context, record C, p Fence) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	now := worker.now()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !p.active(now) {
		return false, ErrInvalidFence
	}
	if p.ExpiresAt.Sub(now) <= worker.config.RenewBefore {
		refreshed, err := worker.renew(ctx, record, p, now)
		if err != nil {
			return false, err
		}
		record = refreshed
		p.UpdatedAt = now
		p.ExpiresAt = now.Add(worker.config.LeaseDuration)
		now = worker.now()
		if !p.active(now) {
			return false, ErrInvalidFence
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	err, panicked := worker.tryPublish(ctx, record)
	if panicked {
		return false, err
	}
	if stop := ctx.Err(); stop != nil {
		return false, errors.Join(stop, err)
	}
	if err != nil {
		return false, worker.settleFailure(ctx, record, p, now, err)
	}
	at := worker.now()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !p.active(at) || at.Before(now) {
		return false, ErrInvalidFence
	}
	if err := worker.store.Complete(ctx, record, at); err != nil {
		return false, fmt.Errorf("outbox/relay: commit publication: %w", err)
	}
	return true, nil
}

func (worker *Leased[C, D]) tryPublish(ctx context.Context, record C) (err error, panicked bool) {
	// A panic after transmission does not establish a safe retry. Bypass
	// classification entirely, just as on a failed completion write.
	defer func() {
		if recover() != nil {
			err, panicked = ErrPublisherPanic, true
		}
	}()
	return worker.config.Publish(ctx, record), false
}

func (p Fence) active(at time.Time) bool {
	return !at.Before(p.UpdatedAt) && at.Before(p.ExpiresAt)
}

func (worker *Leased[C, D]) renew(ctx context.Context, record C, p Fence, at time.Time) (C, error) {
	until := at.Add(worker.config.LeaseDuration)
	next, err := worker.store.Renew(ctx, record, at, until)
	if err != nil {
		return record, fmt.Errorf("outbox/relay: renew publication: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return record, err
	}
	updated, err := worker.config.Proof(next)
	if err != nil {
		return record, errors.Join(ErrInvalidFence, err)
	}
	if updated.ID != p.ID || updated.Owner != p.Owner || updated.Generation != p.Generation || updated.Attempts != p.Attempts ||
		!updated.UpdatedAt.Equal(at) || !updated.ExpiresAt.Equal(until) || !worker.config.SameRecord(record, next) {
		return record, ErrInvalidFence
	}
	return next, nil
}

func (worker *Leased[C, D]) settleFailure(ctx context.Context, record C, p Fence, started time.Time, cause error) error {
	decision, err := worker.config.Classify(record, cause)
	if err != nil {
		return errors.Join(cause, err)
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(cause, err)
	}
	at := worker.now()
	if err := ctx.Err(); err != nil {
		return errors.Join(cause, err)
	}
	if at.Before(started) || !p.active(at) {
		return errors.Join(cause, ErrInvalidFence)
	}
	if err := worker.store.SettleFailure(ctx, record, decision, at); err != nil {
		return errors.Join(cause, fmt.Errorf("outbox/relay: settle publication failure: %w", err))
	}
	return nil
}

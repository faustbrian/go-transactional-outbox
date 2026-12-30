package relay_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/faustbrian/go-transactional-outbox/v2/relay"
)

type sampleClaim struct {
	proof relay.Fence
	body  string
}

type fencedStore struct {
	afterClaim  func()
	afterCommit func()
	rows        []sampleClaim
	writes      []string
	renewal     func(sampleClaim) sampleClaim
	commitErr   error
	claimErr    error
	renewErr    error
	request     relay.LeaseRequest
}

func (s *fencedStore) Claim(_ context.Context, req relay.LeaseRequest) ([]sampleClaim, error) {
	s.request = req
	if s.afterClaim != nil {
		s.afterClaim()
	}
	return slices.Clone(s.rows), s.claimErr
}

func (s *fencedStore) Renew(_ context.Context, c sampleClaim, at, until time.Time) (sampleClaim, error) {
	if s.renewErr != nil {
		return sampleClaim{}, s.renewErr
	}
	for i, held := range s.rows {
		if held != c {
			continue
		}
		c.proof.UpdatedAt, c.proof.ExpiresAt = at, until
		s.rows[i] = c
		if s.renewal != nil {
			return s.renewal(c), nil
		}
		return c, nil
	}
	return c, errors.New("stale renewal")
}

func (s *fencedStore) Complete(_ context.Context, c sampleClaim, at time.Time) error {
	return s.record(c, "delivered", at)
}

func (s *fencedStore) SettleFailure(_ context.Context, c sampleClaim, decision string, at time.Time) error {
	return s.record(c, decision, at)
}

func (s *fencedStore) record(c sampleClaim, action string, at time.Time) error {
	for i, row := range s.rows {
		if row == c && at.Before(row.proof.ExpiresAt) {
			if s.commitErr != nil {
				return s.commitErr
			}
			s.writes = append(s.writes, action+":"+c.proof.ID)
			s.rows = slices.Delete(s.rows, i, i+1)
			if s.afterCommit != nil {
				s.afterCommit()
			}
			return nil
		}
	}
	return errors.New("stale publication")
}

func leasedFixture() (*fencedStore, relay.LeasedConfig[sampleClaim, string]) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	s := &fencedStore{}
	for _, id := range []string{"a", "b", "c"} {
		s.rows = append(s.rows, sampleClaim{proof: relay.Fence{ID: id, Owner: "worker", Generation: 7, Attempts: 12, UpdatedAt: now, ExpiresAt: now.Add(time.Minute)}, body: "body-" + id})
	}
	return s, relay.LeasedConfig[sampleClaim, string]{
		Owner: "worker", BatchSize: 4096, LeaseDuration: time.Minute, RenewBefore: time.Second,
		IdleDelay: time.Second, Now: func() time.Time { return now },
		Proof:      func(c sampleClaim) (relay.Fence, error) { return c.proof, nil },
		SameRecord: func(a, b sampleClaim) bool { return a.body == b.body },
		Publish:    func(context.Context, sampleClaim) error { return nil },
		Classify:   func(sampleClaim, error) (string, error) { return "", errors.New("hold") },
	}
}

func TestLeasedUnknownOnLastAttemptLeavesClaimAndStopsBatch(t *testing.T) {
	t.Parallel()
	s, cfg := leasedFixture()
	uncertain := errors.New("no confirmation")
	stop := errors.New("unknown acceptance")
	var sent []string
	cfg.Publish = func(_ context.Context, c sampleClaim) error {
		sent = append(sent, c.proof.ID)
		if c.proof.ID == "b" {
			return uncertain
		}
		return nil
	}
	cfg.Classify = func(c sampleClaim, err error) (string, error) {
		if c.proof.Attempts != 12 || c.proof.ID != "b" || !errors.Is(err, uncertain) {
			t.Fatal("wrong publication classified")
		}
		return "", stop
	}
	worker, err := relay.NewLeased(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	result, err := worker.RunOnce(t.Context())
	if !errors.Is(err, stop) || !errors.Is(err, uncertain) || result.Claimed != 3 || result.Published != 1 || result.SettledFailures != 0 {
		t.Fatalf("unresolved last attempt: %+v, %v", result, err)
	}
	if !slices.Equal(sent, []string{"a", "b"}) || !slices.Equal(s.writes, []string{"delivered:a"}) {
		t.Fatalf("unknown result must stop: sent=%v writes=%v", sent, s.writes)
	}
}

func TestLeasedCommitErrorCannotReenterThePublisherPolicy(t *testing.T) {
	t.Parallel()
	s, cfg := leasedFixture()
	accepted := 0
	s.commitErr = errors.New("lost database acknowledgement")
	cfg.Publish = func(context.Context, sampleClaim) error { accepted++; return nil }
	cfg.Classify = func(sampleClaim, error) (string, error) {
		t.Fatal("classified a completion failure")
		return "", nil
	}
	worker, err := relay.NewLeased(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	result, err := worker.RunOnce(t.Context())
	if !errors.Is(err, s.commitErr) || accepted != 1 || result.Published != 0 || result.SettledFailures != 0 || len(s.writes) != 0 {
		t.Fatalf("lost completion: %+v, %v, accepted=%d", result, err, accepted)
	}
}

func TestLeasedRunwayRefreshUsesOnlyCurrentFence(t *testing.T) {
	t.Parallel()
	for _, delta := range []time.Duration{-time.Microsecond, 0, time.Microsecond} {
		t.Run(delta.String(), func(t *testing.T) {
			s, cfg := leasedFixture()
			original := cfg.Now()
			for i := range s.rows {
				s.rows[i].proof.Attempts = uint32(11 + i%2)
			}
			var delivered []time.Time
			now := original
			cfg.Now = func() time.Time { return now }
			cfg.Publish = func(_ context.Context, c sampleClaim) error {
				delivered = append(delivered, c.proof.ExpiresAt)
				if c.proof.ID == "a" {
					now = original.Add(time.Minute - time.Second - delta)
				}
				if c.proof.ID == "b" {
					return errors.New("negative confirm")
				}
				return nil
			}
			cfg.Classify = func(c sampleClaim, e error) (string, error) {
				if c.proof.Attempts != 12 || !c.proof.ExpiresAt.After(now) {
					t.Fatal("stale publication classified")
				}
				return fmt.Sprintf("quarantine-%d", c.proof.Attempts), nil
			}
			worker, err := relay.NewLeased(s, cfg)
			if err != nil {
				t.Fatal(err)
			}
			got, err := worker.RunOnce(t.Context())
			if err != nil || got.Claimed != 3 || got.Published != 2 || got.SettledFailures != 1 {
				t.Fatalf("partial cycle %+v: %v", got, err)
			}
			want := original.Add(time.Minute)
			if delta <= 0 {
				want = now.Add(time.Minute)
			}
			if !slices.Equal(delivered, []time.Time{original.Add(time.Minute), want, want}) || !slices.Equal(s.writes, []string{"delivered:a", "quarantine-12:b", "delivered:c"}) {
				t.Fatalf("deadlines: %v writes: %v", delivered, s.writes)
			}
		})
	}
}

func TestLeasedRefusesInvalidTailBeforeSendingTheHead(t *testing.T) {
	t.Parallel()
	for name, mutate := range map[string]func(*fencedStore){
		"duplicate":       func(s *fencedStore) { s.rows[2].proof.ID = s.rows[0].proof.ID },
		"different owner": func(s *fencedStore) { s.rows[2].proof.Owner = "other" },
		"zero fence":      func(s *fencedStore) { s.rows[2].proof.Generation = 0 },
		"unclaimed":       func(s *fencedStore) { s.rows[2].proof.Attempts = 0 },
		"stale expiry":    func(s *fencedStore) { s.rows[2].proof.ExpiresAt = s.rows[2].proof.ExpiresAt.Add(time.Microsecond) },
		"wrong time":      func(s *fencedStore) { s.rows[2].proof.UpdatedAt = s.rows[2].proof.UpdatedAt.Add(time.Microsecond) },
	} {
		t.Run(name, func(t *testing.T) {
			s, cfg := leasedFixture()
			mutate(s)
			cfg.Publish = func(context.Context, sampleClaim) error { t.Fatal("partially ran invalid batch"); return nil }
			worker, err := relay.NewLeased(s, cfg)
			if err != nil {
				t.Fatal(err)
			}
			got, err := worker.RunOnce(t.Context())
			if !errors.Is(err, relay.ErrInvalidFence) || got != (relay.LeasedResult{}) || len(s.writes) != 0 {
				t.Fatalf("invalid batch: %+v, %v", got, err)
			}
		})
	}
}

func TestLeasedNoPublishWithChangedRenewal(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*sampleClaim){
		"id":                func(c *sampleClaim) { c.proof.ID += "other" },
		"body":              func(c *sampleClaim) { c.body = "changed" },
		"owner":             func(c *sampleClaim) { c.proof.Owner = "new" },
		"generation":        func(c *sampleClaim) { c.proof.Generation++ },
		"attempt":           func(c *sampleClaim) { c.proof.Attempts++ },
		"update":            func(c *sampleClaim) { c.proof.UpdatedAt = c.proof.UpdatedAt.Add(time.Microsecond) },
		"partial extension": func(c *sampleClaim) { c.proof.ExpiresAt = c.proof.ExpiresAt.Add(-time.Microsecond) },
	} {
		t.Run(name, func(t *testing.T) {
			s, cfg := leasedFixture()
			start := cfg.Now()
			now := start
			cfg.Now = func() time.Time { return now }
			s.renewal = func(c sampleClaim) sampleClaim { change(&c); return c }
			cfg.Publish = func(_ context.Context, c sampleClaim) error {
				if c.proof.ID != "a" {
					t.Fatal("corrupt renewal reached publisher")
				}
				now = start.Add(59 * time.Second)
				return nil
			}
			worker, err := relay.NewLeased(s, cfg)
			if err != nil {
				t.Fatal(err)
			}
			got, err := worker.RunOnce(t.Context())
			if !errors.Is(err, relay.ErrInvalidFence) || got.Published != 1 || !slices.Equal(s.writes, []string{"delivered:a"}) {
				t.Fatalf("corrupt renewal: %+v, %v", got, err)
			}
		})
	}
}

func TestLeasedLateConfirmationNeverChangesTheNextOwnersRecord(t *testing.T) {
	t.Parallel()
	for _, sendErr := range []error{nil, errors.New("returned")} {
		s, cfg := leasedFixture()
		now := cfg.Now()
		cfg.Now = func() time.Time { return now }
		cfg.Publish = func(_ context.Context, c sampleClaim) error {
			now = c.proof.ExpiresAt
			s.rows[0].proof.Generation++
			s.rows[0].proof.Owner = "successor"
			s.rows[0].proof.ExpiresAt = now.Add(time.Minute)
			return sendErr
		}
		cfg.Classify = func(sampleClaim, error) (string, error) { return "retry", nil }
		worker, err := relay.NewLeased(s, cfg)
		if err != nil {
			t.Fatal(err)
		}
		result, err := worker.RunOnce(t.Context())
		if !errors.Is(err, relay.ErrInvalidFence) || len(s.writes) != 0 || result != (relay.LeasedResult{Claimed: 3}) {
			t.Fatalf("stale publisher settled replacement generation: %+v, %v", result, err)
		}
	}
}

func TestLeasedRunWaitsOnlyForAnEmptyClaim(t *testing.T) {
	t.Parallel()
	s, cfg := leasedFixture()
	s.rows = s.rows[:1]
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var trace []string
	cfg.Publish = func(context.Context, sampleClaim) error {
		trace = append(trace, "sent")
		return nil
	}
	cfg.Wait = func(_ context.Context, delay time.Duration) error {
		if delay != cfg.IdleDelay || len(s.rows) > 0 {
			t.Fatal("slept despite a partial claim")
		}
		trace = append(trace, "idle")
		cancel()
		return ctx.Err()
	}
	worker, err := relay.NewLeased(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Run(ctx); !errors.Is(err, context.Canceled) || !slices.Equal(trace, []string{"sent", "idle"}) {
		t.Fatalf("polls %v error=%v", trace, err)
	}
}

func TestLeasedCancelBeforeSendOrAfterConfirmDoesNotRelease(t *testing.T) {
	t.Parallel()
	for _, already := range []bool{false, true} {
		s, cfg := leasedFixture()
		ctx, cancel := context.WithCancel(t.Context())
		called := false
		if already {
			cancel()
		}
		cfg.Publish = func(context.Context, sampleClaim) error { called = true; cancel(); return nil }
		worker, err := relay.NewLeased(s, cfg)
		if err != nil {
			t.Fatal(err)
		}
		result, err := worker.RunOnce(ctx)
		cancel()
		if !errors.Is(err, context.Canceled) || called == already || len(s.writes) != 0 || result.Published != 0 {
			t.Fatalf("cancellation delivery: %+v, %v", result, err)
		}
	}
}

func TestLeasedLosesContextWhileReadingTheSettlementClock(t *testing.T) {
	t.Parallel()
	for _, accepted := range []bool{false, true} {
		s, cfg := leasedFixture()
		ctx, cancel := context.WithCancel(t.Context())
		start := cfg.Now()
		attempted := false
		cfg.Publish = func(context.Context, sampleClaim) error {
			attempted = true
			if accepted {
				return nil
			}
			return errors.New("producer unavailable")
		}
		cfg.Classify = func(sampleClaim, error) (string, error) { return "retry", nil }
		cfg.Now = func() time.Time {
			if attempted {
				cancel()
			}
			return start
		}
		worker, err := relay.NewLeased(s, cfg)
		if err != nil {
			t.Fatal(err)
		}
		result, err := worker.RunOnce(ctx)
		cancel()
		if !errors.Is(err, context.Canceled) || len(s.writes) != 0 || result != (relay.LeasedResult{Claimed: 3}) {
			t.Fatalf("settled after clock cancellation: %+v, %v, writes=%v", result, err, s.writes)
		}
	}
}

func TestLeasedWindowAndPreflight(t *testing.T) {
	t.Parallel()
	wantErr := errors.New("store refused transition")
	for _, scenario := range []struct {
		name   string
		modify func(*fencedStore, *relay.LeasedConfig[sampleClaim, string])
		want   error
	}{
		{"overflow", func(_ *fencedStore, cfg *relay.LeasedConfig[sampleClaim, string]) { cfg.BatchSize = 2 }, relay.ErrClaimBatchOverflow},
		{"invalid claim", func(_ *fencedStore, cfg *relay.LeasedConfig[sampleClaim, string]) {
			cfg.Proof = func(sampleClaim) (relay.Fence, error) { return relay.Fence{}, wantErr }
		}, wantErr},
		{"unavailable", func(s *fencedStore, _ *relay.LeasedConfig[sampleClaim, string]) { s.claimErr = wantErr }, wantErr},
		{"claim clock", func(_ *fencedStore, cfg *relay.LeasedConfig[sampleClaim, string]) {
			cfg.Now = func() time.Time { return time.Time{} }
		}, relay.ErrInvalidFence},
		{"expired before I/O", func(_ *fencedStore, cfg *relay.LeasedConfig[sampleClaim, string]) {
			cfg.Now = leaseTimes(cfg.Now(), cfg.Now().Add(time.Minute))
		}, relay.ErrInvalidFence},
		{"rollback before I/O", func(_ *fencedStore, cfg *relay.LeasedConfig[sampleClaim, string]) {
			cfg.Now = leaseTimes(cfg.Now(), cfg.Now().Add(-time.Microsecond))
		}, relay.ErrInvalidFence},
		{"renewal failed", func(s *fencedStore, cfg *relay.LeasedConfig[sampleClaim, string]) {
			cfg.Now = leaseTimes(cfg.Now(), cfg.Now().Add(59*time.Second))
			s.renewErr = wantErr
		}, wantErr},
		{"replacement expired", func(_ *fencedStore, cfg *relay.LeasedConfig[sampleClaim, string]) {
			cfg.Now = leaseTimes(cfg.Now(), cfg.Now().Add(59*time.Second), cfg.Now().Add(119*time.Second))
		}, relay.ErrInvalidFence},
		{"renewal not admitted", func(_ *fencedStore, cfg *relay.LeasedConfig[sampleClaim, string]) {
			base := cfg.Now()
			cfg.Now = leaseTimes(base, base.Add(59*time.Second))
			cfg.Proof = func(c sampleClaim) (relay.Fence, error) {
				if c.proof.UpdatedAt.After(base) {
					return relay.Fence{}, wantErr
				}
				return c.proof, nil
			}
		}, wantErr},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			s, cfg := leasedFixture()
			scenario.modify(s, &cfg)
			cfg.Publish = func(context.Context, sampleClaim) error { t.Fatal("unowned record was published"); return nil }
			worker, err := relay.NewLeased(s, cfg)
			if err != nil {
				t.Fatal(err)
			}
			got, err := worker.RunOnce(t.Context())
			if !errors.Is(err, scenario.want) || got.Published != 0 || got.SettledFailures != 0 || len(s.writes) != 0 {
				t.Fatalf("bad preflight: %+v, %v", got, err)
			}
		})
	}
}

func leaseTimes(values ...time.Time) func() time.Time {
	return func() time.Time {
		at := values[0]
		if len(values) > 1 {
			values = values[1:]
		}
		return at
	}
}

func TestLeasedOwnerClockAndPolicy(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*relay.LeasedConfig[sampleClaim, string]){
		"maximum":           func(cfg *relay.LeasedConfig[sampleClaim, string]) { cfg.BatchSize = 4097 },
		"zero":              func(cfg *relay.LeasedConfig[sampleClaim, string]) { cfg.BatchSize = 0 },
		"owner":             func(cfg *relay.LeasedConfig[sampleClaim, string]) { cfg.Owner = "  " },
		"renew window":      func(cfg *relay.LeasedConfig[sampleClaim, string]) { cfg.RenewBefore = cfg.LeaseDuration },
		"fraction":          func(cfg *relay.LeasedConfig[sampleClaim, string]) { cfg.LeaseDuration += time.Nanosecond },
		"hot loop":          func(cfg *relay.LeasedConfig[sampleClaim, string]) { cfg.IdleDelay = 0 },
		"no classification": func(cfg *relay.LeasedConfig[sampleClaim, string]) { cfg.Classify = nil },
		"no facts":          func(cfg *relay.LeasedConfig[sampleClaim, string]) { cfg.SameRecord = nil },
		"no proof":          func(cfg *relay.LeasedConfig[sampleClaim, string]) { cfg.Proof = nil },
	} {
		t.Run(name, func(t *testing.T) {
			s, cfg := leasedFixture()
			change(&cfg)
			if w, err := relay.NewLeased(s, cfg); w != nil || !errors.Is(err, relay.ErrInvalidConfig) {
				t.Fatalf("invalid policy admitted: %v", err)
			}
		})
	}
	s, cfg := leasedFixture()
	if w, err := relay.NewLeased(nil, cfg); w != nil || !errors.Is(err, relay.ErrStoreRequired) {
		t.Fatalf("nil store: %v", err)
	}
	cfg.Publish = nil
	if w, err := relay.NewLeased(s, cfg); w != nil || !errors.Is(err, relay.ErrPublisherRequired) {
		t.Fatalf("no publication: %v", err)
	}
	var zero relay.Leased[sampleClaim, string]
	if _, err := zero.RunOnce(t.Context()); !errors.Is(err, relay.ErrInvalidConfig) {
		t.Fatalf("zero value: %v", err)
	}
}

func TestLeasedFailureCommitStopsBeforeSibling(t *testing.T) {
	t.Parallel()
	s, cfg := leasedFixture()
	failed := errors.New("negative confirm")
	s.commitErr = errors.New("ownership changed")
	var attempts []string
	cfg.Publish = func(_ context.Context, c sampleClaim) error {
		attempts = append(attempts, c.proof.ID)
		return failed
	}
	cfg.Classify = func(sampleClaim, error) (string, error) { return "quarantine", nil }
	worker, err := relay.NewLeased(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	err = worker.Run(t.Context())
	if !errors.Is(err, failed) || !errors.Is(err, s.commitErr) || len(s.writes) != 0 || !slices.Equal(attempts, []string{"a"}) {
		t.Fatalf("settlement retried: %v writes=%v error=%v", attempts, s.writes, err)
	}
}

func TestLeasedRetryAndTerminalResultsAreOnlyCountedAfterCommit(t *testing.T) {
	t.Parallel()
	s, cfg := leasedFixture()
	epoch := cfg.Now()
	cfg.Now = func() time.Time { return epoch.Add(923 * time.Nanosecond) }
	cfg.Publish = func(_ context.Context, c sampleClaim) error {
		if c.proof.ID == "b" {
			return nil
		}
		return errors.New("publication failed")
	}
	cfg.Classify = func(c sampleClaim, _ error) (string, error) {
		if c.proof.ID == "a" {
			return "retry", nil
		}
		return "terminal", nil
	}
	worker, err := relay.NewLeased(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	result, err := worker.RunOnce(t.Context())
	request := relay.LeaseRequest{Owner: "worker", Limit: 4096, At: epoch, ExpiresAt: epoch.Add(time.Minute)}
	if err != nil || result != (relay.LeasedResult{Claimed: 3, Published: 1, SettledFailures: 2}) || s.request != request ||
		!slices.Equal(s.writes, []string{"retry:a", "delivered:b", "terminal:c"}) || len(s.rows) > 0 {
		t.Fatalf("request=%+v result=%+v, writes=%v, error=%v", s.request, result, s.writes, err)
	}
}

func TestLeasedInterruptedAtBoundaries(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"clock", "claim", "renew", "classify", "complete", "wait"} {
		t.Run(stage, func(t *testing.T) {
			s, cfg := leasedFixture()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			at := cfg.Now()
			switch stage {
			case "clock":
				cfg.Now = func() time.Time { cancel(); return at }
			case "claim":
				s.afterClaim = cancel
			case "renew":
				cfg.Now = leaseTimes(at, at.Add(59*time.Second))
				s.renewal = func(c sampleClaim) sampleClaim { cancel(); return c }
			case "classify":
				cfg.Publish = func(context.Context, sampleClaim) error { return errors.New("publish failed") }
				cfg.Classify = func(sampleClaim, error) (string, error) { cancel(); return "retry", nil }
			case "complete":
				s.rows = s.rows[:1]
				s.afterCommit = cancel
			case "wait":
				s.rows = nil
				cfg.Wait = func(_ context.Context, _ time.Duration) error { cancel(); return nil }
			}
			worker, err := relay.NewLeased(s, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := worker.Run(ctx); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected cancellation: %v", err)
			}
			if stage == "complete" && slices.Equal(s.writes, []string{"delivered:a"}) {
				return
			}
			if len(s.writes) != 0 || stage == "complete" {
				t.Fatalf("unexpected writes: %v", s.writes)
			}
		})
	}
}

func TestLeasedLosingCancellationAtAdmission(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"proof", "admission", "renewed"} {
		t.Run(stage, func(t *testing.T) {
			s, cfg := leasedFixture()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			at := cfg.Now()
			clockCalls := 0
			cfg.Now = func() time.Time {
				clockCalls++
				if stage == "admission" && clockCalls == 2 || stage == "renewed" && clockCalls == 3 {
					cancel()
				}
				if stage == "renewed" && clockCalls > 1 {
					return at.Add(59 * time.Second)
				}
				return at
			}
			if stage == "proof" {
				cfg.Proof = func(c sampleClaim) (relay.Fence, error) { cancel(); return c.proof, nil }
			}
			cfg.Publish = func(context.Context, sampleClaim) error { t.Fatal("canceled publication"); return nil }
			worker, err := relay.NewLeased(s, cfg)
			if err != nil {
				t.Fatal(err)
			}
			got, err := worker.RunOnce(ctx)
			if !errors.Is(err, context.Canceled) || got.Published != 0 || got.SettledFailures != 0 || len(s.writes) != 0 {
				t.Fatalf("canceled admission: %+v, %v", got, err)
			}
		})
	}
}

func TestLeasedPublisherPanicHasNoKnownDisposition(t *testing.T) {
	t.Parallel()
	s, cfg := leasedFixture()
	cfg.Publish = func(context.Context, sampleClaim) error { panic("payload is private") }
	cfg.Classify = func(sampleClaim, error) (string, error) {
		t.Fatal("classified an uncertain outcome")
		return "retry", nil
	}
	worker, err := relay.NewLeased(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	got, err := worker.RunOnce(t.Context())
	if !errors.Is(err, relay.ErrPublisherPanic) || len(s.writes) != 0 || got != (relay.LeasedResult{Claimed: 3}) {
		t.Fatalf("uncontained or settled panic: %+v, %v", got, err)
	}
}

package relay_test

import (
	"context"
	"errors"

	"testing"
	"time"

	"github.com/faustbrian/go-transactional-outbox/v2/postgres"
	"github.com/faustbrian/go-transactional-outbox/v2/relay"
)

func TestRunWithPolicyRecoversAndDrains(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	unavailable := errors.New("store unavailable")
	store := &recordingStore{claimErr: unavailable, claimsByCall: [][]postgres.Claim{nil, {claim("next", 1)}, nil}}
	const pause = 2 * time.Second
	var waits []time.Duration
	worker := newRelay(t, store, &recordingPublisher{}, relay.Config{
		BatchSize: 1,
		Wait: func(_ context.Context, delay time.Duration) error {
			waits = append(waits, delay)
			if len(waits) > 1 {
				t.Fatal("unexpected second wait")
			}
			store.claimErr = nil
			return nil
		},
	})
	cycles := 0
	err := worker.RunWithPolicy(ctx, func(result relay.Result, err error) (time.Duration, error) {
		cycles++
		switch cycles {
		case 1:
			if !errors.Is(err, unavailable) || result.Claimed != 0 {
				t.Fatalf("claim failure: %+v %v", result, err)
			}
			return pause, nil
		case 2:
			if err != nil || result.Delivered != 1 {
				t.Fatalf("recovery: %+v %v", result, err)
			}
			return 0, nil
		default:
			if err != nil || result.Claimed != 0 {
				t.Fatalf("idle: %+v %v", result, err)
			}
			cancel()
			return time.Second, nil
		}
	})
	if err != nil || cycles != 3 || len(waits) != 1 || waits[0] != pause || store.claimCalls != 3 {
		t.Fatalf("run: %v, cycles=%d waits=%v claims=%d", err, cycles, waits, store.claimCalls)
	}
}

func TestRunWithPolicySeesDurableFailures(t *testing.T) {
	t.Parallel()
	stop := errors.New("stop")
	for _, scenario := range []struct {
		name          string
		attempt       int
		transitionErr error
		want          relay.Result
	}{
		{"retry", 1, nil, relay.Result{Claimed: 1, Retried: 1}},
		{"terminal", 2, nil, relay.Result{Claimed: 1, DeadLettered: 1}},
		{"not settled", 1, errors.New("lease lost"), relay.Result{Claimed: 1}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store := &recordingStore{claims: []postgres.Claim{claim("job", scenario.attempt)}, retryErr: scenario.transitionErr}
			worker := newRelay(t, store, &recordingPublisher{err: errors.New("unavailable")}, relay.Config{
				BatchSize: 1, MaxAttempts: 2,
				Wait: func(context.Context, time.Duration) error { return stop },
			})
			err := worker.RunWithPolicy(t.Context(), func(result relay.Result, cycleErr error) (time.Duration, error) {
				if result != scenario.want || !errors.Is(cycleErr, scenario.transitionErr) {
					t.Fatalf("cycle: %+v, %v", result, cycleErr)
				}
				return time.Second, nil
			})
			if !errors.Is(err, stop) || store.claimCalls != 1 {
				t.Fatalf("wait failure: %v, claims=%d", err, store.claimCalls)
			}
		})
	}
}

func TestRunWithPolicyStopsWithoutAnotherClaim(t *testing.T) {
	t.Parallel()
	stop := errors.New("stop")
	for _, scenario := range []struct {
		name  string
		delay time.Duration
		cause error
		want  error
	}{
		{"policy stops", time.Second, stop, stop},
		{"negative wait", -time.Second, nil, relay.ErrInvalidConfig},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store := &recordingStore{}
			worker := newRelay(t, store, &recordingPublisher{}, relay.Config{
				Wait: func(context.Context, time.Duration) error { t.Fatal("unexpected wait"); return stop },
			})
			err := worker.RunWithPolicy(t.Context(), func(relay.Result, error) (time.Duration, error) {
				return scenario.delay, scenario.cause
			})
			if !errors.Is(err, scenario.want) || store.claimCalls != 1 {
				t.Fatalf("stop: %v, claims=%d", err, store.claimCalls)
			}
		})
	}
}

type cancelDuringClaim struct {
	*recordingStore
	cancel context.CancelFunc
}

func (store cancelDuringClaim) Claim(ctx context.Context, _ postgres.ClaimRequest) ([]postgres.Claim, error) {
	store.cancel()
	return nil, ctx.Err()
}

func TestRunWithPolicyCanDrainCanceledClaim(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store := cancelDuringClaim{recordingStore: &recordingStore{}, cancel: cancel}
	worker := newRelay(t, store, &recordingPublisher{}, relay.Config{
		Wait: func(context.Context, time.Duration) error {
			t.Fatal("wait after cancellation")
			return context.Canceled
		},
	})
	called := false
	err := worker.RunWithPolicy(ctx, func(_ relay.Result, cycleErr error) (time.Duration, error) {
		called = true
		if !errors.Is(cycleErr, context.Canceled) {
			t.Fatalf("claim: %v", cycleErr)
		}
		return time.Second, nil
	})
	if err != nil || !called {
		t.Fatalf("drain: called=%t, err=%v", called, err)
	}
	if err = worker.RunWithPolicy(ctx, func(relay.Result, error) (time.Duration, error) {
		t.Fatal("cycle started with canceled context")
		return 0, nil
	}); err != nil {
		t.Fatalf("pre-canceled: %v", err)
	}
}

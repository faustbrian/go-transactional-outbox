package identityoutbox

import (
	"context"
	"errors"
	"testing"
	"time"

	kernel "github.com/faustbrian/go-identity/postgres"
)

func TestPhoneSignupCreationContributorRequiresNativeWork(t *testing.T) {
	c, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	for _, owner := range []*Contributor{nil, {}, c} {
		phase, ok := any(owner).(interface {
			PersistPhoneSignupCreation(context.Context, kernel.Work) error
		})
		if !ok {
			t.Fatal("native phone signup account-creation lifecycle is disconnected")
		}
		for _, ctx := range []context.Context{nil, context.Background()} {
			if err := phase.PersistPhoneSignupCreation(ctx, kernel.Work{}); err == nil {
				t.Fatal("unstaged phone signup creation accepted")
			}
		}
	}
	phase := any(c).(interface {
		PersistPhoneSignupCreation(context.Context, kernel.Work) error
	})
	for _, deadline := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		want := error(context.Canceled)
		if deadline {
			ctx, cancel = context.WithDeadline(context.Background(), time.Time{})
			cancel()
			want = context.DeadlineExceeded
		}
		if err := phase.PersistPhoneSignupCreation(ctx, kernel.Work{}); !errors.Is(err, want) {
			t.Fatal("context classification lost")
		}
	}
}

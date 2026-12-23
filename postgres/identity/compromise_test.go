package identityoutbox

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

func compromiseFixture(passkey bool) (kernel.StagedLifecycle, kernel.CredentialCompromiseReceipt) {
	r := lifecycleFixture()
	r.OperationID, r.EventType, r.SubjectType, r.SubjectID = "identity.password.mark-compromised", "password.compromised.v1", "credential", "credential-a"
	credential := identity.CredentialRef{ID: "credential-a", TenantID: r.TenantID, UserID: r.UserID, Kind: identity.CredentialPassword, Owner: "identity/password", Version: r.AfterVersion}
	if passkey {
		r.OperationID, r.EventType = "identity.passkey.mark-compromised", "passkey.compromised.v1"
		credential.Kind, credential.Owner = identity.CredentialPasskey, "passkey"
	}
	return r, kernel.CredentialCompromiseReceipt{Credential: credential, BeforeUserVersion: 11, AfterUserVersion: 12, BeforeAuthorityVersion: 7, AfterAuthorityVersion: 8, BeforeCredentialVersion: r.BeforeVersion}
}

func TestCompromiseEnvelopePreservesIndependentSuccessors(t *testing.T) {
	for _, passkey := range []bool{false, true} {
		r, receipt := compromiseFixture(passkey)
		e, err := compromiseEnvelope(r, receipt)
		if err != nil {
			t.Fatal(passkey, err)
		}
		var payload struct {
			Profile         string          `json:"profile"`
			Lifecycle       json.RawMessage `json:"lifecycle"`
			BeforeUser      string          `json:"before_user_version"`
			AfterUser       string          `json:"after_user_version"`
			BeforeAuthority string          `json:"before_authority_version"`
			AfterAuthority  string          `json:"after_authority_version"`
		}
		if json.Unmarshal(e.Payload, &payload) != nil || payload.Profile != "identity-credential-compromise-v1" || payload.BeforeUser != "11" || payload.AfterUser != "12" || payload.BeforeAuthority != "7" || payload.AfterAuthority != "8" {
			t.Fatal("independent successors lost", passkey)
		}
		original, _ := lifecycleEnvelope(r)
		if string(payload.Lifecycle) != string(original.Payload) || e.ID != original.ID || e.OrderingKey != original.OrderingKey || e.Topic != original.Topic {
			t.Fatal("original lifecycle binding changed", passkey)
		}
		for name, mutate := range map[string]func(*kernel.StagedLifecycle, *kernel.CredentialCompromiseReceipt){
			"user": func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) { c.Credential.UserID = "other" },
			"tenant": func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) {
				c.Credential.TenantID = "other"
			},
			"reference": func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) { c.Credential.ID = "other" },
			"owner": func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) {
				c.Credential.Owner = "identity/apikey"
			},
			"kind": func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) {
				c.Credential.Kind = identity.CredentialAPIKey
			},
			"credential-before": func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) { c.BeforeCredentialVersion-- },
			"credential-after":  func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) { c.Credential.Version-- },
			"user-zero":         func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) { c.BeforeUserVersion = 0 },
			"user-after":        func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) { c.AfterUserVersion-- },
			"authority-full": func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) {
				c.BeforeAuthorityVersion = ^uint64(0)
			},
			"authority-after": func(_ *kernel.StagedLifecycle, c *kernel.CredentialCompromiseReceipt) { c.AfterAuthorityVersion-- },
			"event": func(r *kernel.StagedLifecycle, _ *kernel.CredentialCompromiseReceipt) {
				r.EventType = "passkey.revoked.v1"
			},
			"operation": func(r *kernel.StagedLifecycle, _ *kernel.CredentialCompromiseReceipt) {
				r.OperationID = "identity.passkey.delete"
			},
			"subject": func(r *kernel.StagedLifecycle, _ *kernel.CredentialCompromiseReceipt) { r.SubjectType = "passkey" },
		} {
			badRecord, badReceipt := r, receipt
			mutate(&badRecord, &badReceipt)
			if _, err := compromiseEnvelope(badRecord, badReceipt); err == nil {
				t.Fatal("foreign or exhausted compromise accepted", passkey, name)
			}
		}
	}
	// A password receipt cannot satisfy a passkey compromise, or the reverse.
	r, _ := compromiseFixture(true)
	_, password := compromiseFixture(false)
	if _, err := compromiseEnvelope(r, password); err == nil {
		t.Fatal("cross-owner compromise accepted")
	}
}

func TestCompromiseContributorRequiresNativeWork(t *testing.T) {
	c, _ := NewContributor()
	for _, owner := range []*Contributor{nil, {}, c} {
		for _, ctx := range []context.Context{nil, context.Background()} {
			if err := owner.PersistCredentialCompromise(ctx, kernel.Work{}); err == nil {
				t.Fatal("missing authority accepted")
			}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.PersistCredentialCompromise(ctx, kernel.Work{}); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation lost")
	}
}

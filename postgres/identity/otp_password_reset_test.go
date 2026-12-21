package identityoutbox

import (
	"fmt"
	"reflect"
	"testing"

	kernel "github.com/faustbrian/go-identity/postgres"
)

// Freeze the shipped ordinary/phone payload, including decimal-string versions
// beyond JSON's exact integer range. The selected arm must keep its own action.
const resetEffectPayload = `{"profile":"identity-credential-replacement-v1","lifecycle":{"profile":"identity-lifecycle-v1","id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","command_id":"AQEBAQEBAQEBAQEBAQEBAQ","tenant_id":"tenant-a","user_id":"user-a","operation_id":"%s","event_type":"password.reset.v1","event_index":1,"subject_type":"credential","subject_id":"password-a","before_version":"18446744073709551614","after_version":"18446744073709551615","occurred_at":"2026-10-02T12:00:00.000123Z"},"before_user_version":"18446744073709551614","after_user_version":"18446744073709551615","before_authority_version":"7","after_authority_version":"8"}`

func TestOTPPasswordResetEnvelopePreservesOriginalActionAndSuccessors(t *testing.T) {
	r, receipt := replacementFixture()
	r.OperationID, r.EventType = "identity.otp.password-reset", "password.reset.v1"
	got, err := resetEnvelope(r, receipt)
	if err != nil {
		t.Fatal("selected native OTP reset lifecycle is disconnected", err)
	}
	if string(got.Payload) != fmt.Sprintf(resetEffectPayload, r.OperationID) {
		t.Fatal("selected action, independent successors or safe payload bytes changed")
	}
	original, err := lifecycleEnvelope(r)
	if err != nil {
		t.Fatal(err)
	}
	got.Payload, original.Payload = nil, nil
	if !reflect.DeepEqual(got, original) {
		t.Fatal("selected reset replaced its original transport/replay/ordering metadata")
	}
	if _, err := replacementEnvelope(r, receipt); err == nil {
		t.Fatal("password-change owner accepted selected OTP reset")
	}
}

func TestPasswordResetLegacyPayloadBytesRemainUnchanged(t *testing.T) {
	for _, operation := range []string{"identity.password.reset-complete", "identity.phone.password-reset-complete"} {
		t.Run(operation, func(t *testing.T) {
			r, receipt := replacementFixture()
			r.OperationID, r.EventType = operation, "password.reset.v1"
			got, err := resetEnvelope(r, receipt)
			if err != nil || string(got.Payload) != fmt.Sprintf(resetEffectPayload, operation) {
				t.Fatal("existing native reset payload bytes changed", err)
			}
		})
	}
}

func TestOTPPasswordResetEnvelopeRejectsForeignScopeAndSuccessors(t *testing.T) {
	for name, mutate := range map[string]func(*kernel.StagedLifecycle, *kernel.CredentialReplacementReceipt){
		"foreign action": func(r *kernel.StagedLifecycle, _ *kernel.CredentialReplacementReceipt) { r.OperationID += "-other" },
		"password change": func(r *kernel.StagedLifecycle, _ *kernel.CredentialReplacementReceipt) {
			r.EventType = "password.changed.v1"
		},
		"generic OTP check": func(r *kernel.StagedLifecycle, _ *kernel.CredentialReplacementReceipt) {
			r.OperationID = "identity.otp.check"
		},
		"foreign tenant":               func(r *kernel.StagedLifecycle, _ *kernel.CredentialReplacementReceipt) { r.TenantID = "foreign" },
		"foreign user":                 func(r *kernel.StagedLifecycle, _ *kernel.CredentialReplacementReceipt) { r.UserID = "foreign" },
		"foreign credential":           func(r *kernel.StagedLifecycle, _ *kernel.CredentialReplacementReceipt) { r.SubjectID = "foreign" },
		"foreign aggregate":            func(r *kernel.StagedLifecycle, _ *kernel.CredentialReplacementReceipt) { r.SubjectType = "user" },
		"skipped credential successor": func(_ *kernel.StagedLifecycle, s *kernel.CredentialReplacementReceipt) { s.Credential.Version-- },
		"skipped user successor":       func(_ *kernel.StagedLifecycle, s *kernel.CredentialReplacementReceipt) { s.AfterUserVersion-- },
		"skipped authority successor":  func(_ *kernel.StagedLifecycle, s *kernel.CredentialReplacementReceipt) { s.AfterAuthorityVersion-- },
	} {
		t.Run(name, func(t *testing.T) {
			r, receipt := replacementFixture()
			r.OperationID, r.EventType = "identity.otp.password-reset", "password.reset.v1"
			mutate(&r, &receipt)
			if _, err := resetEnvelope(r, receipt); err == nil {
				t.Fatal("selected OTP reset admitted foreign or incomplete lifecycle evidence")
			}
		})
	}
}

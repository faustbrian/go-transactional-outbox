package identityoutbox

import "testing"

func TestAdminPasswordSetEnvelopeKeepsExactOperationAndSuccessors(t *testing.T) {
	r, receipt := replacementFixture()
	r.OperationID = "identity.admin.user-password-set"
	envelope, err := replacementEnvelope(r, receipt)
	if err != nil {
		t.Fatal("administrative password transition lacks required lifecycle", err)
	}
	if len(envelope.Payload) == 0 {
		t.Fatal("credential successors omitted")
	}
	for _, operation := range []string{"identity.password.reset-complete", "identity.phone.password-reset-complete", "identity.admin.other-password-set"} {
		bad := r
		bad.OperationID = operation
		if _, err := replacementEnvelope(bad, receipt); err == nil {
			t.Fatal("foreign operation admitted")
		}
	}
	bad := r
	bad.EventType = "password.reset.v1"
	if _, err := replacementEnvelope(bad, receipt); err == nil {
		t.Fatal("administrative transition relabeled as recovery")
	}
	changed := receipt
	changed.AfterAuthorityVersion++
	if _, err := replacementEnvelope(r, changed); err == nil {
		t.Fatal("changed authority successor admitted")
	}
}

package identityoutbox

import (
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

// CanonicalSessionRevokedLifecycleSchema declares the opt-in single-session
// revocation arm of the existing same-Work writer. This declaration grants no
// session mutation authority and does not change scalar lifecycle publication.
// Canonical writes retain the original event/binding and required unique index.
func (*Contributor) CanonicalSessionRevokedLifecycleSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleSessionRevokedV1
}

func validCanonicalSessionRevokedProjection(r kernel.StagedLifecycle) bool {
	s := r.CanonicalEnvelope.Record()
	// session.RevokeOneOperation owns this exact imperative operation. Its
	// audit action identity.session.revoke is not the command operation ID;
	// family, administrator and other session mutations are separate owners.
	return r.OperationID == "identity.session.revoke-one" && r.SubjectType == "session" && r.UserID != "" &&
		r.BeforeVersion == s.SessionRevoked.BeforeVersion
}

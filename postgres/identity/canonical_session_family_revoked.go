package identityoutbox

import (
	"github.com/faustbrian/go-authorization/v3"
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

// CanonicalSessionFamilyRevokedLifecycleSchema declares the guarded native
// family arm on the existing same-Work writer. This grants no family authority
// and does not change scalar or single-session publication. The original
// canonical event binding and uniqueness owner remain required.
func (*Contributor) CanonicalSessionFamilyRevokedLifecycleSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleSessionFamilyRevokedV1
}

func validCanonicalSessionFamilyRevokedProjection(r kernel.StagedLifecycle) bool {
	s := r.CanonicalEnvelope.Record()
	// This selected family profile is the original protective replay action;
	// a human-actor family mutation is not implicitly admitted by the wire shape.
	return r.OperationID == "identity.session.revoke-family" && r.SubjectType == "session_family" && r.UserID != "" &&
		s.Actor.Kind == authorization.SubjectServiceAccount && r.BeforeVersion == s.SessionFamilyRevoked.BeforeVersion
}

package identityoutbox

import (
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

// CanonicalRiskPolicyLifecycleSchema selects the exact native policy-change arm
// of the existing same-Work canonical writer. It grants no policy authority and
// adds no separate emitter, retained binding or recovery owner.
func (*Contributor) CanonicalRiskPolicyLifecycleSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleRiskPolicyChangedV1
}

var _ kernel.CanonicalRiskPolicyLifecycleContributor = (*Contributor)(nil)

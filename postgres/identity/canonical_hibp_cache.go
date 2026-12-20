package identityoutbox

import (
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

// CanonicalHIBPCacheResetLifecycleSchema selects the exact native HIBP cache
// revision arm in the existing same-Work writer. Retained effect/event identity,
// required indexes and recovery remain the original writer's authority.
func (*Contributor) CanonicalHIBPCacheResetLifecycleSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleHIBPCacheResetV1
}

var _ kernel.CanonicalHIBPCacheResetLifecycleContributor = (*Contributor)(nil)

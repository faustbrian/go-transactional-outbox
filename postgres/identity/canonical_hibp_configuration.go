package identityoutbox

import (
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

// CanonicalHIBPConfigurationLifecycleSchema selects only the actual native
// provider-configuration arm of the existing same-Work canonical writer.
// It adds no emitter, checkpoint, independent authority or alternate transport.
func (*Contributor) CanonicalHIBPConfigurationLifecycleSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleHIBPConfigurationChangedV1
}

var _ kernel.CanonicalHIBPConfigurationLifecycleContributor = (*Contributor)(nil)

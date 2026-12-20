package identityoutbox

import (
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

// CanonicalCaptchaConfigurationLifecycleSchema declares the exact opt-in
// configuration-change arm of the same original lifecycle Work phase.
func (*Contributor) CanonicalCaptchaConfigurationLifecycleSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleCaptchaConfigurationChangedV1
}

var _ kernel.CanonicalCaptchaConfigurationLifecycleContributor = (*Contributor)(nil)

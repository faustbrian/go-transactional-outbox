package identityoutbox

import (
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

// CanonicalCaptchaSecretLifecycleSchema declares provider-credential rotation
// through the SAME original Work/outbox phase, not another emitter or writer.
func (*Contributor) CanonicalCaptchaSecretLifecycleSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleCaptchaSecretRotatedV1
}

var _ kernel.CanonicalCaptchaSecretLifecycleContributor = (*Contributor)(nil)

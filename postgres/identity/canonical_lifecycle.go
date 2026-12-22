package identityoutbox

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	outbox "github.com/faustbrian/go-transactional-outbox/v2"
)

// CanonicalLifecycleSchema declares the implemented opt-in creation arm of
// PersistLifecycle. Default legacy publication is unchanged.
func (*Contributor) CanonicalLifecycleSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleIdentityCreatedV1
}

var _ kernel.CanonicalCreationLifecycleContributor = (*Contributor)(nil)

// CanonicalCaptchaSiteLifecycleSchema declares the additional opt-in site arm
// of the same lifecycle phase. It does not replace canonical creation.
func (*Contributor) CanonicalCaptchaSiteLifecycleSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleCaptchaSiteDisabledV1
}

var _ kernel.CanonicalCaptchaSiteLifecycleContributor = (*Contributor)(nil)

// Select an exact canonical arm staged by the native owner, not caller
// metadata or a second emitter. Transport effect identity and original
// command/index/digest evidence remain the existing outbox owner's authority.
func canonicalLifecycleEnvelope(r kernel.StagedLifecycle) (outbox.Envelope, error) {
	s := r.CanonicalEnvelope.Record()
	if !validCanonicalLifecycleProjection(r) {
		return outbox.Envelope{}, invalid()
	}
	switch s.Schema {
	case identity.LifecycleIdentityCreatedV1:
		if r.OperationID != "identity.user.create" || r.BeforeVersion != 0 ||
			r.SubjectType != "user" || string(r.UserID) != string(s.AggregateID) {
			return outbox.Envelope{}, invalid()
		}
	case identity.LifecycleCaptchaSiteDisabledV1:
		if r.OperationID != identity.CaptchaSiteDisableOperation().OperationID ||
			r.BeforeVersion != s.SiteDisabled.BeforeVersion || r.SubjectType != "captcha_site" || r.UserID != "" {
			return outbox.Envelope{}, invalid()
		}
	case identity.LifecycleCaptchaConfigurationChangedV1:
		if r.OperationID != identity.CaptchaSiteConfigurationChangeOperation().OperationID ||
			r.BeforeVersion != s.ConfigurationChanged.BeforeVersion || r.SubjectType != "captcha_site" || r.UserID != "" {
			return outbox.Envelope{}, invalid()
		}
	case identity.LifecycleCaptchaSecretRotatedV1:
		if r.OperationID != identity.CaptchaSiteSecretRotateOperation().OperationID ||
			r.BeforeVersion != s.SecretRotated.BeforeVersion || r.SubjectType != "captcha_site" || r.UserID != "" {
			return outbox.Envelope{}, invalid()
		}
	case identity.LifecycleHIBPCacheResetV1:
		if r.OperationID != identity.HIBPCacheResetOperation().OperationID ||
			r.BeforeVersion != s.CacheReset.BeforeVersion || r.SubjectType != "hibp_configuration" || r.UserID != "" {
			return outbox.Envelope{}, invalid()
		}
	case identity.LifecycleHIBPConfigurationChangedV1:
		if r.OperationID != identity.HIBPConfigurationChangeOperation().OperationID ||
			r.BeforeVersion != s.HIBPConfigurationChanged.BeforeVersion || r.SubjectType != "hibp_configuration" || r.UserID != "" {
			return outbox.Envelope{}, invalid()
		}
	case identity.LifecycleRiskPolicyChangedV1:
		if r.OperationID != identity.RiskPolicyChangeOperation().OperationID ||
			r.BeforeVersion != s.RiskPolicyChanged.BeforeVersion || r.SubjectType != "risk_policy" || r.UserID != "" {
			return outbox.Envelope{}, invalid()
		}
	case identity.LifecycleSessionRevokedV1:
		if !validCanonicalSessionRevokedProjection(r) {
			return outbox.Envelope{}, invalid()
		}
	case identity.LifecycleSessionFamilyRevokedV1:
		if !validCanonicalSessionFamilyRevokedProjection(r) {
			return outbox.Envelope{}, invalid()
		}
	case identity.LifecycleRiskEpochPublishedV1, identity.LifecycleRiskEpochUnavailableV1, identity.LifecycleRiskReplayCompletedV1:
		// Risk epoch and replay events are admitted only by their dedicated borrowed transactions.
		return outbox.Envelope{}, invalid()
	default:
		return outbox.Envelope{}, invalid()
	}
	return canonicalTransportEnvelope(r)
}

func validCanonicalLifecycleProjection(r kernel.StagedLifecycle) bool {
	s := r.CanonicalEnvelope.Record()
	return r.CanonicalEnvelope.Valid() && r.EventType == string(s.Schema) && r.EventIndex == 0 &&
		r.AfterVersion == s.AggregateVersion && r.SubjectID == string(s.AggregateID) &&
		r.TenantID == s.TenantID && r.CommandID == s.CommandID && r.OccurredAt.UnixMicro() == s.OccurredAtMicroseconds &&
		r.CascadeID == "" && r.CascadeGeneration == 0
}

// Callers select and validate a closed schema before sharing transport bytes.
// This helper does not grant another arm to the generic Work phase.
func canonicalTransportEnvelope(r kernel.StagedLifecycle) (outbox.Envelope, error) {
	s := r.CanonicalEnvelope.Record()
	payload, err := r.CanonicalEnvelope.MarshalBinary()
	if err != nil {
		return outbox.Envelope{}, invalid()
	}
	ordering, _ := json.Marshal([4]string{"identity-ordering-v1", string(r.TenantID), r.SubjectType, r.SubjectID})
	key := sha256.Sum256(ordering)
	return outbox.Envelope{ID: r.ID, Topic: r.EventType, Payload: payload, PayloadVersion: 1,
		Metadata:    map[string]string{"identity.tenant_id": string(r.TenantID), "identity.command_id": string(r.CommandID)},
		OrderingKey: hex.EncodeToString(key[:]), IdempotencyKey: string(s.EventID), AvailableAt: r.OccurredAt, CreatedAt: r.OccurredAt}, nil
}

// The existing retained binding owns event-ID uniqueness even after delivery
// pruning. A collision cannot leave the native domain/audit prefix committed.
const canonicalLifecycleClaimSQL = `WITH inserted AS (
 INSERT INTO public.identity_outbox_bindings(effect_id,tenant_id,command_id,event_index,canonical_sha256,canonical_event_id)
 VALUES($1::text,$2::text,$3::bytea,$4::integer,$5::bytea,$6::text)
 ON CONFLICT DO NOTHING RETURNING effect_id
) SELECT EXISTS(SELECT 1 FROM inserted)`

const canonicalLifecycleBindingSQL = `SELECT EXISTS(SELECT 1 FROM public.identity_outbox_bindings
 WHERE effect_id=$1::text AND tenant_id=$2::text AND command_id=$3::bytea
 AND event_index=$4::integer AND canonical_sha256=$5::bytea AND canonical_event_id=$6::text)`

// CanonicalLifecycleIndexSQL is the exact structural proof this writer runs
// before persisting a canonical event: one boolean column that is true only
// when the retained event-ID index is present, unique, valid, ready and of the
// installed shape. Native owners may run it as a readiness gate so their own
// check cannot drift from the writer's. It takes no parameters, performs no
// writes and grants no authority.
const CanonicalLifecycleIndexSQL = canonicalLifecycleIndexSQL

// Fail closed if only the metadata suffix was installed or a concurrent build
// failed. A same-named invalid, nonunique, differently scoped index is not proof.
const canonicalLifecycleIndexSQL = `SELECT EXISTS(
 SELECT 1 FROM pg_catalog.pg_index x
 JOIN pg_catalog.pg_class i ON i.oid=x.indexrelid
 JOIN pg_catalog.pg_namespace n ON n.oid=i.relnamespace
 JOIN pg_catalog.pg_class t ON t.oid=x.indrelid
 JOIN pg_catalog.pg_namespace tn ON tn.oid=t.relnamespace
 JOIN pg_catalog.pg_attribute a ON a.attrelid=t.oid AND a.attname='canonical_event_id'
 WHERE n.nspname='public' AND i.relname='identity_outbox_canonical_event_id'
 AND tn.nspname='public' AND t.relname='identity_outbox_bindings'
 AND x.indisunique AND x.indisvalid AND x.indisready
 AND x.indnatts=1 AND x.indnkeyatts=1 AND x.indkey[0]=a.attnum
 AND x.indexprs IS NULL
 AND pg_catalog.pg_get_expr(x.indpred,x.indrelid)='(canonical_event_id IS NOT NULL)')`

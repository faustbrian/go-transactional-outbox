//go:build integration

package identityoutbox_test

import (
	"context"
	"encoding/base64"
	"strconv"
	"testing"
	"time"

	"github.com/faustbrian/go-audit"
	auditpostgres "github.com/faustbrian/go-audit/postgres"
	"github.com/faustbrian/go-authorization/v3"
	"github.com/faustbrian/go-clock"
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	identityoutbox "github.com/faustbrian/go-transactional-outbox/postgres/identity"
)

// credentialCompromisePhase is a denial-only native participant: the kernel
// owns the reference, user and credential-authority mutation; this phase only
// returns its exact frozen intent and receipt. password selects the password
// owner instead of the passkey owner.
type credentialCompromisePhase struct {
	command  identity.Command
	intent   kernel.CredentialCompromiseIntent
	password bool
}

func (p *credentialCompromisePhase) Descriptor() kernel.ContributorDescriptor {
	if p.password {
		return kernel.ContributorDescriptor{Owner: "identity/password/postgres", ContractID: "identity.password", Version: 1}
	}
	return kernel.ContributorDescriptor{Owner: "passkey/postgres", ContractID: "identity.passkey", Version: 1}
}
func (p *credentialCompromisePhase) FeatureOperations() []identity.FeatureOperation {
	if p.password {
		return []identity.FeatureOperation{{Owner: "identity/password", OperationID: "identity.password.mark-compromised", SchemaID: "identity.password.mark-compromised.outbox-test-v1", SchemaVersion: 1, RecordRequirement: identity.FeatureRecordRequired}}
	}
	return []identity.FeatureOperation{{Owner: "passkey", OperationID: "identity.passkey.mark-compromised", SchemaID: "identity.passkey.mark-compromised.outbox-test-v1", SchemaVersion: 1, RecordRequirement: identity.FeatureRecordRequired}}
}
func (p *credentialCompromisePhase) ValidateFeatureCommand(c identity.Command, _ kernel.CommandPlan) error {
	if c != p.command {
		return identity.ForbiddenError{}
	}
	return nil
}
func (p *credentialCompromisePhase) CredentialCompromise(c identity.Command) (kernel.CredentialCompromiseIntent, error) {
	if c != p.command {
		return kernel.CredentialCompromiseIntent{}, identity.ForbiddenError{}
	}
	return p.intent, nil
}
func (p *credentialCompromisePhase) ApplyFeature(_ context.Context, _ kernel.Work, c identity.Command) (identity.FeatureReceipt, error) {
	s, _ := c.Feature()
	return identity.FeatureReceipt{Operation: s.Operation, BeforeVersion: p.intent.Credential.Version, AfterVersion: p.intent.Credential.Version + 1}, nil
}
func (*credentialCompromisePhase) CheckFeatureCommit(context.Context, kernel.Work, identity.Command) error {
	return nil
}
func (*credentialCompromisePhase) RecoverParticipant(context.Context, kernel.RecoveryWork) (kernel.RecoveryStatus, error) {
	return kernel.RecoveryUnknown, nil
}

func compromiseAudit(t *testing.T, ctx context.Context, b identity.CommandBinding, action string, before, after uint64) audit.Record {
	t.Helper()
	builder, err := audit.NewBuilder(audit.BuilderConfig{IDGenerator: func() (string, error) { id, err := identity.NewSubjectID(); return string(id), err }})
	if err != nil {
		t.Fatal(err)
	}
	record, err := builder.Build(audit.RecordInput{Action: action, OccurredAt: time.Now().UTC().Truncate(time.Microsecond), Outcome: audit.OutcomeSucceeded, ReasonCode: "completed", Actor: audit.ActorInput{Kind: audit.ActorHuman, ID: string(b.ActorID)}, Subject: audit.SubjectInput{Type: "credential", ID: b.RecordID}, Context: audit.ContextInput{TenantID: string(b.TenantID), CorrelationID: b.CorrelationID}, Changes: audit.ChangeSetInput{Redacted: true}, Policy: audit.PolicyMetadata{PolicyID: b.PolicyID, Version: "1"}, Attributes: map[string]string{"identity.profile": "identity.security.v1", "command.id": string(b.CommandID), "retention.class": "protected", "aggregate.type": "credential", "aggregate.id": b.RecordID, "aggregate.before_version": strconv.FormatUint(before, 10), "aggregate.after_version": strconv.FormatUint(after, 10)}})
	if err != nil {
		t.Fatal(err)
	}
	redactor, err := audit.NewRedactor(audit.RedactionRules{AllowedAttributes: []string{"identity.profile", "command.id", "retention.class", "aggregate.type", "aggregate.id", "aggregate.before_version", "aggregate.after_version"}})
	if err != nil {
		t.Fatal(err)
	}
	record, err = redactor.Redact(ctx, record)
	if err != nil {
		t.Fatal(err)
	}
	return record
}

// Both credential owners compose through the same contributor: password mode
// commits password.compromised.v1 under the password owner and kind.
func TestCredentialCompromiseOutboxComposition(t *testing.T) {
	ctx, pool := passkeyOutboxDatabase(t)
	base := kernel.CredentialMigrationSource{Base: kernel.StatusMigrationSource{Base: kernel.MigrationSource{}, Version: 10}, Version: 11}
	history, err := (kernel.CredentialCompromiseMigrationSource{Base: kernel.PasskeyRegistrationMigrationSource{Base: kernel.PasswordSignupAcceptanceMigrationSource{Base: kernel.PasswordRegistrationMigrationSource{Base: base, Version: 12}, Version: 13}, Version: 14}, Version: 15}).Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Raw().Exec(ctx, history[len(history)-1].UpSQL()); err != nil {
		t.Fatal("compromise evidence migration", err)
	}
	repo, err := kernel.NewRepository(pool, kernel.Config{MaximumDuration: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	auditing, err := auditpostgres.NewIdentityContributor(auditpostgres.Config{})
	if err != nil {
		t.Fatal(err)
	}
	lifecycle, err := identityoutbox.NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	policy, err := authorization.NewDecisionService(compositionPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"commit", "event-failure", "stale-epoch", "password"} {
		t.Run(mode, func(t *testing.T) {
			commandID, err := identity.NewCommandID()
			if err != nil {
				t.Fatal(err)
			}
			userID, credentialID := identity.UserID("compromise-user-"+mode), identity.CredentialID("compromise-ref-"+mode)
			epoch := uint64(7)
			password := mode == "password"
			kind, owner, action, event := identity.CredentialPasskey, "passkey", "identity.passkey.mark_compromised", "passkey.compromised.v1"
			if password {
				kind, owner, action, event = identity.CredentialPassword, "identity/password", "identity.password.mark_compromised", "password.compromised.v1"
			}
			if _, err := pool.Raw().Exec(ctx, `INSERT INTO identity.users(tenant_id,user_id,status,version,credential_version,identifier_version,authority_version) VALUES('tenant-a',$1,'active',11,7,17,19)`, string(userID)); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Raw().Exec(ctx, `INSERT INTO identity.credential_references(tenant_id,user_id,credential_id,kind,owner,version,enabled) VALUES('tenant-a',$1,$2,$3,$4,3,true)`, string(userID), string(credentialID), int(kind), owner); err != nil {
				t.Fatal(err)
			}
			if mode == "stale-epoch" {
				epoch++
			}
			p := &credentialCompromisePhase{password: password, intent: kernel.CredentialCompromiseIntent{Credential: identity.CredentialRef{ID: credentialID, TenantID: "tenant-a", UserID: userID, Kind: kind, Owner: owner, Version: 3}, ExpectedUserVersion: 11, ExpectedAuthorityVersion: epoch}}
			op := p.FeatureOperations()[0]
			binding := identity.CommandBinding{CommandID: commandID, TenantID: "tenant-a", UserID: userID, ActorID: identity.ActorID(userID), ActorKind: authorization.SubjectUser, OperationID: op.OperationID, SchemaID: op.SchemaID, SchemaVersion: 1, PolicyID: "policy", PolicyVersion: 1, CorrelationID: "clone-verdict", RecordID: string(credentialID)}
			fields, err := kernel.CredentialCompromiseFields(p.intent)
			if err != nil {
				t.Fatal(err)
			}
			p.command, err = identity.NewFeatureCommand(identity.FeatureCommandSpec{Binding: binding, Operation: op, Fields: fields})
			if err != nil {
				t.Fatal(err)
			}
			registry, err := kernel.NewContributorRegistry([]kernel.Contributor{repo, auditing, lifecycle, p})
			if err != nil {
				t.Fatal(err)
			}
			coordinator, err := kernel.NewCoordinator(pool, registry, kernel.CoordinatorConfig{MaximumDuration: 2 * time.Second, LeaseDuration: time.Second, CurrentFingerprintKeyVersion: 1, RetainedFingerprintKeys: map[uint32][32]byte{1: {1}}, QueryPolicy: &kernel.CommandQueryPolicy{Authorization: policy, Clock: clock.System{}, PolicyVersion: 1}})
			if err != nil {
				t.Fatal(err)
			}
			auditDigest, err := kernel.FeatureAuditBindingDigest(binding, op, "credential", compromiseAudit(t, ctx, binding, action, 3, 4))
			if err != nil {
				t.Fatal(err)
			}
			plan, err := coordinator.PrepareCommandPlan(binding, p.command, kernel.CommandPlan{Contributors: registry.Descriptors(), Feature: &kernel.FeatureRegistration{Contributor: p.Descriptor(), Operation: op}, SubjectType: "credential", Audits: []kernel.AuditPlan{{EventType: action, SchemaVersion: 1, BindingDigest: auditDigest, RetentionPolicyVersion: 1, RequiredRecordCount: 1, MaxRecordBytes: 16384, MaxAggregateBytes: 16384, Required: true, RetentionClass: "protected"}}, Lifecycle: &kernel.LifecyclePlan{EventType: event, BeforeVersion: 3, AfterVersion: 4}})
			if err != nil {
				t.Fatal("prepare", err)
			}
			if mode == "event-failure" {
				if _, err := pool.Raw().Exec(ctx, `ALTER TABLE public.outbox_messages ADD CONSTRAINT test_compromise_event_rejection CHECK(topic<>'passkey.compromised.v1') NOT VALID`); err != nil {
					t.Fatal(err)
				}
				defer func() {
					if _, err := pool.Raw().Exec(ctx, `ALTER TABLE public.outbox_messages DROP CONSTRAINT test_compromise_event_rejection`); err != nil {
						t.Error(err)
					}
				}()
			}
			reservation, _, err := coordinator.ReserveCommand(ctx, binding, p.command, plan)
			if err != nil {
				t.Fatal("reserve", err)
			}
			work, err := coordinator.Begin(ctx, reservation)
			if err != nil {
				t.Fatal("begin", err)
			}
			result, applyErr := coordinator.ApplyFeature(ctx, work, p.command)
			if applyErr != nil {
				result, err = coordinator.Abort(work, applyErr)
			} else {
				result, err = coordinator.Commit(work, result)
			}
			success := mode == "commit" || password
			if success && (err != nil || result.Outcome != identity.CommitOutcomeCommitted) {
				t.Fatal("compromise did not commit", err, applyErr)
			}
			if !success && result.Outcome == identity.CommitOutcomeCommitted {
				t.Fatal("failed compromise committed")
			}
			rawID, _ := base64.RawURLEncoding.DecodeString(string(commandID))
			var credentialEpoch, userVersion, reference string
			var enabled bool
			var events, retained int
			if err := pool.Raw().QueryRow(ctx, `SELECT u.credential_version::text,u.version::text,c.version::text,c.enabled,(SELECT count(*) FROM public.outbox_messages WHERE metadata->>'identity.command_id'=$3),(SELECT count(*) FROM public.identity_outbox_bindings WHERE tenant_id='tenant-a' AND command_id=$4) FROM identity.users u JOIN identity.credential_references c USING(tenant_id,user_id) WHERE u.tenant_id='tenant-a' AND u.user_id=$1 AND c.credential_id=$2`, string(userID), string(credentialID), string(commandID), rawID).Scan(&credentialEpoch, &userVersion, &reference, &enabled, &events, &retained); err != nil {
				t.Fatal(err)
			}
			if !success {
				if credentialEpoch != "7" || userVersion != "11" || reference != "3" || !enabled || events != 0 || retained != 0 {
					t.Fatal("failed compromise left effects", credentialEpoch, userVersion, reference, enabled, events)
				}
				return
			}
			if credentialEpoch != "8" || userVersion != "12" || reference != "4" || enabled || events != 1 || retained != 1 {
				t.Fatal("compromise effects not atomic", credentialEpoch, userVersion, reference, enabled, events, retained)
			}
			var exact bool
			if err := pool.Raw().QueryRow(ctx, `SELECT m.topic=$3 AND p->>'profile'='identity-credential-compromise-v1' AND p->>'before_user_version'='11' AND p->>'after_user_version'='12' AND p->>'before_authority_version'='7' AND p->>'after_authority_version'='8' AND p->'lifecycle'->>'operation_id'=$4 AND p->'lifecycle'->>'subject_type'='credential' AND p->'lifecycle'->>'subject_id'=$2 AND p->'lifecycle'->>'before_version'='3' AND p->'lifecycle'->>'after_version'='4' FROM public.outbox_messages m CROSS JOIN LATERAL (SELECT convert_from(m.payload,'UTF8')::jsonb AS p) j WHERE m.metadata->>'identity.command_id'=$1`, string(commandID), string(credentialID), event, op.OperationID).Scan(&exact); err != nil || !exact {
				t.Fatal("canonical compromise envelope", err)
			}
		})
	}
}

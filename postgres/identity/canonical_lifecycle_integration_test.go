//go:build integration

package identityoutbox_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/faustbrian/go-audit"
	auditpg "github.com/faustbrian/go-audit/postgres"
	"github.com/faustbrian/go-authorization/v3"
	"github.com/faustbrian/go-clock"
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	identityoutbox "github.com/faustbrian/go-transactional-outbox/postgres/identity"
)

const canonicalTenant = "AgICAgICAgICAgICAgICAg"
const canonicalActor = "AwMDAwMDAwMDAwMDAwMDAw"

type canonicalCreationPolicy struct{}

func (canonicalCreationPolicy) Decide(ctx context.Context, r authorization.Request) (authorization.Decision, error) {
	if err := ctx.Err(); err != nil {
		return authorization.Decision{}, err
	}
	decision := authorization.Deny
	if r.Tenant == canonicalTenant && r.Subject.Kind == authorization.SubjectServiceAccount && r.Subject.ID == canonicalActor && r.Action == "identity.user.create" {
		decision = authorization.Allow
	}
	return authorization.Decision{Outcome: decision, Revision: 1}, nil
}

func TestCanonicalCreationNativeOutboxAtomicity(t *testing.T) {
	if os.Getenv("IDENTITY_OUTBOX_TEST_DSN") == "" {
		t.Fatal("explicit disposable PostgreSQL fixture required")
	}
	ctx, pool, installIndex := canonicalOutboxDatabase(t)
	schema := identity.AttributeSchema{ID: "canonical-fields", Version: 1, Fields: []identity.FieldPolicy{{Name: "display_name", Kind: identity.AttributeString, Cardinality: identity.CardinalityScalar, Normalization: identity.NormalizeNone, InputPermission: identity.FieldWrite, OutputPermission: identity.FieldRead, WriteAuthorization: identity.FieldWriteAdministrator, Sensitivity: identity.SensitivityPersonal, MigrationVersion: 1}}}
	repository, err := kernel.NewRepository(pool, kernel.Config{MaximumDuration: 2 * time.Second, AttributeSchemas: []identity.AttributeSchema{schema}})
	if err != nil {
		t.Fatal(err)
	}
	audits, err := auditpg.NewIdentityContributor(auditpg.Config{})
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := identityoutbox.NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	registry, err := kernel.NewContributorRegistry([]kernel.Contributor{repository, audits, outbox})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := authorization.NewDecisionService(canonicalCreationPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	config := kernel.CoordinatorConfig{MaximumDuration: 2 * time.Second, LeaseDuration: time.Second, CurrentFingerprintKeyVersion: 1, RetainedFingerprintKeys: map[uint32][32]byte{1: {1}}, QueryPolicy: &kernel.CommandQueryPolicy{Clock: clock.System{}, PolicyVersion: 1, Authorization: policy}}
	coordinator, err := kernel.NewCoordinator(pool, registry, config)
	if err != nil {
		t.Fatal(err)
	}
	// An adapter exposing only the original phase must not silently downgrade
	// selected canonical publication. The default composition remains valid.
	legacyRegistry, err := kernel.NewContributorRegistry([]kernel.Contributor{repository, audits, struct{ kernel.LifecycleContributor }{outbox}})
	if err != nil {
		t.Fatal(err)
	}
	legacyCoordinator, err := kernel.NewCoordinator(pool, legacyRegistry, config)
	if err != nil {
		t.Fatal(err)
	}
	if candidate, err := kernel.NewCreationUnitOfWork(legacyCoordinator, repository, kernel.CreationUnitOfWorkConfig{RetentionPolicyVersion: 1, CanonicalLifecycle: true}); err == nil || candidate != nil {
		t.Fatal("selected canonical profile accepted a legacy-only adapter")
	}
	if _, err := kernel.NewCreationUnitOfWork(legacyCoordinator, repository, kernel.CreationUnitOfWorkConfig{RetentionPolicyVersion: 1}); err != nil {
		t.Fatal("default legacy composition changed", err)
	}
	owner, err := kernel.NewCreationUnitOfWork(coordinator, repository, kernel.CreationUnitOfWorkConfig{RetentionPolicyVersion: 1, CanonicalLifecycle: true})
	if err != nil {
		t.Fatal(err)
	}
	redact := func(_ context.Context, in identity.RedactionPolicyInput) (identity.RedactionPolicyDecision, error) {
		return identity.RedactionPolicyDecision{VisibleFields: in.Fields, PolicyID: "canonical", PolicyVersion: 1, Reason: "visible"}, nil
	}
	creationConfig := identity.UserCreationConfig{
		Query: identity.UserQueryConfig{Clock: clock.System{}, MaximumDuration: 2 * time.Second, PolicyID: "canonical", PolicyVersion: 1, RedactionReasons: []identity.PolicyReason{"visible"}, ValidateCanonicalUserID: func(_ context.Context, id identity.UserID) error {
			_, err := identity.ParseSubjectID(string(id))
			return err
		}}, Schema: schema,
		Normalize: func(_ context.Context, _ identity.NormalizationPolicy, s identity.AttributeScalar) (identity.AttributeScalar, error) {
			return s, nil
		}, ValidateValue: func(context.Context, identity.FieldPolicy, identity.AttributeValue) error { return nil },
	}
	service, err := identity.NewUserCreationService(owner, policy, redact, creationConfig)
	if err != nil {
		t.Fatal(err)
	}
	request := func() identity.UserCreateRequest {
		t.Helper()
		command, err := identity.NewCommandID()
		if err != nil {
			t.Fatal(err)
		}
		user, err := identity.NewSubjectID()
		if err != nil {
			t.Fatal(err)
		}
		event, err := identity.NewLifecycleEventID()
		if err != nil {
			t.Fatal(err)
		}
		return identity.UserCreateRequest{CommandID: command, LifecycleEventID: event, TenantID: canonicalTenant, UserID: identity.UserID(user), SchemaVersion: 1, CorrelationID: string(command), ActorScope: authorization.DecisionContext{PolicyRevision: 1, Request: authorization.Request{Tenant: canonicalTenant, Subject: authorization.Subject{Kind: authorization.SubjectServiceAccount, ID: canonicalActor}, Action: "identity.user.create", Resource: authorization.Resource{Type: "identity.user", ID: authorization.ResourceID(user)}}}}
	}
	assertAbsent := func(r identity.UserCreateRequest) {
		t.Helper()
		var n int
		id, _ := base64.RawURLEncoding.DecodeString(string(r.CommandID))
		if err := pool.Raw().QueryRow(ctx, `SELECT (SELECT count(*) FROM identity.users WHERE tenant_id=$1 AND user_id=$2)+(SELECT count(*) FROM public.identity_outbox_bindings WHERE command_id=$3)`, string(r.TenantID), string(r.UserID), id).Scan(&n); err != nil || n != 0 {
			t.Fatal("denied creation retained a domain/outbox prefix", err)
		}
		if err := pool.Raw().QueryRow(ctx, `SELECT count(*) FROM audit.records WHERE correlation_id=$1 AND outcome=$2`, r.CorrelationID, int16(audit.OutcomeSucceeded)).Scan(&n); err != nil || n != 0 {
			t.Fatal("denied creation retained successful audit", err)
		}
	}
	missing := request()
	missing.LifecycleEventID = ""
	if _, err := service.UserCreate(ctx, missing); err == nil {
		t.Fatal("selected canonical profile silently used legacy emission")
	}
	assertAbsent(missing)
	denied := request()
	denied.ActorScope.Request.Subject.ID = "BAQEBAQEBAQEBAQEBAQEBA"
	if _, err := service.UserCreate(ctx, denied); err == nil {
		t.Fatal("canonical profile bypassed current authorization")
	}
	assertAbsent(denied)
	missingIndex := request()
	if result, err := service.UserCreate(ctx, missingIndex); err == nil || result.CommitOutcome == identity.CommitOutcomeCommitted {
		t.Fatal("canonical publication accepted missing retained uniqueness")
	}
	assertAbsent(missingIndex)
	installIndex()
	first := request()
	created, err := service.UserCreate(ctx, first)
	if err != nil || created.CommitOutcome != identity.CommitOutcomeCommitted {
		t.Fatal("native canonical creation", err)
	}
	var succeeded int
	if err := pool.Raw().QueryRow(ctx, `SELECT count(*) FROM audit.records WHERE correlation_id=$1 AND outcome=$2`, first.CorrelationID, int16(audit.OutcomeSucceeded)).Scan(&succeeded); err != nil || succeeded != 1 {
		t.Fatal("canonical native creation omitted required successful audit", err)
	}
	var payload []byte
	var transport, retained string
	var occurred time.Time
	if err := pool.Raw().QueryRow(ctx, `SELECT m.id,m.payload,m.created_at,b.canonical_event_id FROM public.outbox_messages m JOIN public.identity_outbox_bindings b ON b.effect_id=m.id WHERE b.canonical_event_id=$1`, string(first.LifecycleEventID)).Scan(&transport, &payload, &occurred, &retained); err != nil {
		t.Fatal(err)
	}
	canonical, err := identity.ParseLifecycleEnvelopeV1(payload)
	record := canonical.Record()
	if err != nil || len(transport) != 64 || retained != string(first.LifecycleEventID) || record.EventID != first.LifecycleEventID || record.CommandID != first.CommandID || string(record.AggregateID) != string(first.UserID) || record.TenantID != first.TenantID || string(record.Actor.ID) != canonicalActor || record.PolicyVersion != 1 || record.OccurredAtMicroseconds != occurred.UnixMicro() {
		t.Fatal("native canonical metadata changed original authority", err)
	}
	if replay, err := service.UserCreate(ctx, first); err != nil || replay != created {
		t.Fatal("original canonical retry changed receipt", err)
	}
	changed := first
	changed.LifecycleEventID = request().LifecycleEventID
	var conflict identity.ConflictError
	if _, err := service.UserCreate(ctx, changed); !errors.As(err, &conflict) {
		t.Fatal("new event identity under original command was accepted", err)
	}
	// Prune the transport payload, not the retained binding. Event identity must
	// remain unique, and no new account may commit under a colliding event.
	if _, err := pool.Raw().Exec(ctx, `DELETE FROM public.outbox_messages WHERE id=$1`, transport); err != nil {
		t.Fatal(err)
	}
	collision := request()
	collision.LifecycleEventID = first.LifecycleEventID
	if result, err := service.UserCreate(ctx, collision); err == nil || result.CommitOutcome == identity.CommitOutcomeCommitted {
		t.Fatal("pruning released canonical event uniqueness", err)
	}
	assertAbsent(collision)
	// A required outbox write failure must roll back creation and required audit
	// effects in the same Work. The existing journal remains the outcome owner.
	if _, err := pool.Raw().Exec(ctx, `ALTER TABLE public.outbox_messages ADD CONSTRAINT canonical_test_outbox_failure CHECK(false) NOT VALID`); err != nil {
		t.Fatal(err)
	}
	failed := request()
	failedResult, failedErr := service.UserCreate(ctx, failed)
	if _, err := pool.Raw().Exec(ctx, `ALTER TABLE public.outbox_messages DROP CONSTRAINT canonical_test_outbox_failure`); err != nil {
		t.Fatal(err)
	}
	if failedErr == nil || failedResult.CommitOutcome == identity.CommitOutcomeCommitted {
		t.Fatal("outbox failure committed canonical creation")
	}
	assertAbsent(failed)
	second := request()
	if result, err := service.UserCreate(ctx, second); err != nil || result.CommitOutcome != identity.CommitOutcomeCommitted || second.LifecycleEventID == first.LifecycleEventID {
		t.Fatal("independent command/event creation", err)
	}
	legacyOwner, err := kernel.NewCreationUnitOfWork(legacyCoordinator, repository, kernel.CreationUnitOfWorkConfig{RetentionPolicyVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	legacyService, err := identity.NewUserCreationService(legacyOwner, policy, redact, creationConfig)
	if err != nil {
		t.Fatal(err)
	}
	legacyRequest := request()
	legacyRequest.LifecycleEventID = ""
	if result, err := legacyService.UserCreate(ctx, legacyRequest); err != nil || result.CommitOutcome != identity.CommitOutcomeCommitted {
		t.Fatal("actual default legacy creation changed", err)
	}
	commandBytes, _ := base64.RawURLEncoding.DecodeString(string(legacyRequest.CommandID))
	if err := pool.Raw().QueryRow(ctx, `SELECT m.payload FROM public.outbox_messages m JOIN public.identity_outbox_bindings b ON b.effect_id=m.id WHERE b.command_id=$1 AND b.canonical_event_id IS NULL`, commandBytes).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var legacyPayload struct{ Profile string }
	if err := json.Unmarshal(payload, &legacyPayload); err != nil || legacyPayload.Profile != "identity-lifecycle-v1" {
		t.Fatal("default profile stopped emitting legacy JSON", err)
	}
}

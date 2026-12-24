package identityoutbox

import (
	"context"
	"encoding/json"
	"strconv"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	outbox "github.com/faustbrian/go-transactional-outbox/v2"
)

var _ kernel.CredentialCompromiseLifecycleContributor = (*Contributor)(nil)

// PersistCredentialCompromise persists the staged password.compromised.v1 or
// passkey.compromised.v1 event and its independent credential, user and
// credential-authority successors through the original Work. Only the kernel
// coordinator invokes this, once, after the compromise mutation and audit
// staging. It never reads current authority, renews evidence, closes Work or
// acknowledges downstream invalidation or cascade cleanup. Original bindings
// and pruning-safe replay use the existing outbox owner; no schema is added.
// Nil, cancelled or unstaged Work denies, and callers must propagate errors.
func (c *Contributor) PersistCredentialCompromise(ctx context.Context, w kernel.Work) error {
	if c == nil || c.writer == nil || ctx == nil {
		return invalid()
	}
	if err := ctx.Err(); err != nil {
		return failure(ctx, err)
	}
	receipt, err := w.StagedCredentialCompromise()
	if err != nil {
		return err
	}
	records, err := w.StagedLifecycle()
	if err != nil {
		return err
	}
	if len(records) != 1 {
		return invalid()
	}
	envelope, err := compromiseEnvelope(records[0], receipt)
	if err != nil {
		return err
	}
	return c.persistEnvelope(ctx, w.Exec, workQuery(w), records[0], envelope)
}

// compromiseEnvelope binds the v1 compromise event to its exact owner and
// successors. A password compromise is owned by identity/password, a passkey
// compromise by passkey; any other pairing denies.
func compromiseEnvelope(r kernel.StagedLifecycle, s kernel.CredentialCompromiseReceipt) (outbox.Envelope, error) {
	c := s.Credential
	var event, owner string
	var kind identity.CredentialKind
	switch r.OperationID {
	case "identity.password.mark-compromised":
		event, owner, kind = "password.compromised.v1", "identity/password", identity.CredentialPassword
	case "identity.passkey.mark-compromised":
		event, owner, kind = "passkey.compromised.v1", "passkey", identity.CredentialPasskey
	default:
		return outbox.Envelope{}, invalid()
	}
	if r.EventType != event || r.SubjectType != "credential" || string(c.ID) != r.SubjectID || c.TenantID != r.TenantID || c.UserID != r.UserID || c.Kind != kind || c.Owner != owner || s.BeforeCredentialVersion == 0 || s.BeforeCredentialVersion == ^uint64(0) || r.BeforeVersion != s.BeforeCredentialVersion || r.AfterVersion != c.Version || c.Version != s.BeforeCredentialVersion+1 || s.BeforeUserVersion == 0 || s.BeforeUserVersion == ^uint64(0) || s.AfterUserVersion != s.BeforeUserVersion+1 || s.BeforeAuthorityVersion == 0 || s.BeforeAuthorityVersion == ^uint64(0) || s.AfterAuthorityVersion != s.BeforeAuthorityVersion+1 {
		return outbox.Envelope{}, invalid()
	}
	envelope, err := lifecycleEnvelope(r)
	if err != nil {
		return outbox.Envelope{}, err
	}
	// The envelope's aggregate is the credential reference. The user and
	// credential-authority successors that deny every prior session travel in
	// the payload, bound to the retained lifecycle digest, as for replacement.
	envelope.Payload, err = json.Marshal(struct {
		Profile         string          `json:"profile"`
		Lifecycle       json.RawMessage `json:"lifecycle"`
		BeforeUser      string          `json:"before_user_version"`
		AfterUser       string          `json:"after_user_version"`
		BeforeAuthority string          `json:"before_authority_version"`
		AfterAuthority  string          `json:"after_authority_version"`
	}{"identity-credential-compromise-v1", envelope.Payload, strconv.FormatUint(s.BeforeUserVersion, 10), strconv.FormatUint(s.AfterUserVersion, 10), strconv.FormatUint(s.BeforeAuthorityVersion, 10), strconv.FormatUint(s.AfterAuthorityVersion, 10)})
	if err != nil {
		return outbox.Envelope{}, invalid()
	}
	return envelope, nil
}

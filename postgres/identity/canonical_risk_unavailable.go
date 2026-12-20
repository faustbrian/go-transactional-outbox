package identityoutbox

import (
	"context"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	"github.com/jackc/pgx/v5"
)

// RiskEpochUnavailableSchema declares the exact closed native unavailable
// metadata arm. It does not enable that arm on Coordinator PersistLifecycle.
func (*Contributor) RiskEpochUnavailableSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleRiskEpochUnavailableV1
}

// PersistRiskEpochUnavailable borrows the native owner's transaction to persist
// one closed unavailable projection. The owner establishes native custody,
// revision and occurrence time and must roll back on every error. This adapter
// neither begins, commits, rolls back nor retains the transaction. True reports
// newly persisted metadata in that transaction, not commit or delivery; false
// with nil error reports an exact retained duplicate, including after pruning.
// This metadata does not establish native health or authorize its transition.
func (c *Contributor) PersistRiskEpochUnavailable(ctx context.Context, tx pgx.Tx, unavailable kernel.RiskEpochUnavailableLifecycle) (bool, error) {
	if c == nil || c.writer == nil || ctx == nil || tx == nil {
		return false, invalid()
	}
	if err := ctx.Err(); err != nil {
		return false, failure(ctx, err)
	}
	r, err := unavailable.StagedLifecycle()
	if err != nil {
		return false, invalid()
	}
	s := r.CanonicalEnvelope.Record()
	if !validCanonicalLifecycleProjection(r) || s.Schema != identity.LifecycleRiskEpochUnavailableV1 ||
		r.OperationID != "identity.risk_valkey.mark_unavailable" || r.SubjectType != "risk_velocity_epoch" || r.UserID != "" ||
		r.BeforeVersion != s.EpochUnavailable.BeforeVersion {
		return false, invalid()
	}
	envelope, err := canonicalTransportEnvelope(r)
	if err != nil {
		return false, err
	}
	return c.persistEnvelopeResult(ctx, func(ctx context.Context, sql string, args ...any) (int64, error) {
		tag, err := tx.Exec(ctx, sql, args...)
		return tag.RowsAffected(), err
	}, func(ctx context.Context, sql string, args ...any) (bool, error) {
		var result bool
		err := tx.QueryRow(ctx, sql, args...).Scan(&result)
		return result, err
	}, r, envelope)
}

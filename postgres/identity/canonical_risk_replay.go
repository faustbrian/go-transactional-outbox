package identityoutbox

import (
	"context"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	"github.com/jackc/pgx/v5"
)

// RiskReplayCompletedSchema declares the exact closed native replay-completion
// metadata arm. It does not enable that arm on Coordinator PersistLifecycle.
func (*Contributor) RiskReplayCompletedSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleRiskReplayCompletedV1
}

// PersistRiskReplayCompleted borrows the native owner's closure transaction to
// persist one closed replay-completion projection. The owner establishes the
// boot epoch, lease generation and closure time and must roll back on every
// error. This adapter neither begins, commits, rolls back nor retains the
// transaction. True reports newly persisted metadata in that transaction, not
// commit or delivery; false with nil error reports an exact retained duplicate,
// including after pruning. The version is a non-contiguous lease generation,
// so the projection carries no predecessor. This metadata is history only and
// does not establish native health or authorize velocity admission.
func (c *Contributor) PersistRiskReplayCompleted(ctx context.Context, tx pgx.Tx, completed kernel.RiskReplayCompletedLifecycle) (bool, error) {
	if c == nil || c.writer == nil || ctx == nil || tx == nil {
		return false, invalid()
	}
	if err := ctx.Err(); err != nil {
		return false, failure(ctx, err)
	}
	r, err := completed.StagedLifecycle()
	if err != nil {
		return false, invalid()
	}
	s := r.CanonicalEnvelope.Record()
	if !validCanonicalLifecycleProjection(r) || s.Schema != identity.LifecycleRiskReplayCompletedV1 ||
		r.OperationID != "identity.risk_valkey.complete_replay" || r.SubjectType != "risk_velocity_replay" || r.UserID != "" ||
		r.BeforeVersion != 0 {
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

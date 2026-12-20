package identityoutbox

import (
	"context"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	"github.com/jackc/pgx/v5"
)

// RiskEpochPublicationSchema declares the exact closed native publication arm.
// It does not enable that arm on Coordinator PersistLifecycle.
func (*Contributor) RiskEpochPublicationSchema() identity.LifecycleEventSchemaV1 {
	return identity.LifecycleRiskEpochPublishedV1
}

// PersistRiskEpochPublication borrows the native owner's transaction for one
// closed publication projection. The owner must first establish its actual
// locked revision/cut/current authority and must roll back on every error.
// This adapter neither starts nor commits/rolls back/retains the transaction.
// True reports a newly persisted prefix, not commit or delivery; false with nil
// error means an exact retained duplicate, including after payload pruning.
// Creation/site Work phases and their existing authority remain unchanged.
func (c *Contributor) PersistRiskEpochPublication(ctx context.Context, tx pgx.Tx, publication kernel.RiskEpochPublicationLifecycle) (bool, error) {
	if c == nil || c.writer == nil || ctx == nil || tx == nil {
		return false, invalid()
	}
	if err := ctx.Err(); err != nil {
		return false, failure(ctx, err)
	}
	r, err := publication.StagedLifecycle()
	if err != nil {
		return false, invalid()
	}
	s := r.CanonicalEnvelope.Record()
	if !validCanonicalLifecycleProjection(r) || s.Schema != identity.LifecycleRiskEpochPublishedV1 ||
		r.OperationID != "identity.risk_valkey.publish_epoch" || r.SubjectType != "risk_velocity_epoch" || r.UserID != "" ||
		r.BeforeVersion != s.EpochPublished.BeforeVersion {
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

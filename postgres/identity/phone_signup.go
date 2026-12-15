package identityoutbox

import (
	"context"

	kernel "github.com/faustbrian/go-identity/postgres"
)

var _ kernel.PhoneSignupCreationLifecycleContributor = (*Contributor)(nil)

// PersistPhoneSignupCreation writes the verified-identifier and distinct
// account-creation lifecycle events through the original consuming Work. Only
// the coordinator invokes this after actual signup creation and protected audit
// staging. Both events retain their original command/index/digest bindings;
// no schema, journal or independent transaction is introduced. Nil, cancelled
// or unstaged Work denies before persistence. Any error must abort the Work,
// rolling both events back with signup and one-time consumption. Success is
// neither commitment nor session authority or downstream delivery. Independent
// calls are safe; each borrowed Work stays serial-use and must not be retained
// or closed by this contributor.
func (c *Contributor) PersistPhoneSignupCreation(ctx context.Context, w kernel.Work) error {
	if c == nil || c.writer == nil || ctx == nil {
		return invalid()
	}
	if err := ctx.Err(); err != nil {
		return failure(ctx, err)
	}
	primary, err := w.StagedLifecycle()
	if err != nil {
		return err
	}
	if len(primary) != 1 {
		return invalid()
	}
	creation, err := w.StagedPhoneSignupCreationLifecycle()
	if err != nil {
		return err
	}
	if err := c.persist(ctx, w.Exec, workQuery(w), primary[0]); err != nil {
		return err
	}
	return c.persist(ctx, w.Exec, workQuery(w), creation)
}

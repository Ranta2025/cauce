package cauce

import (
	"context"
	"errors"
)

// ErrNoTenant is returned when an operation arrives without a tenant scope.
var ErrNoTenant = errors.New("cauce: operation without tenant_id")

// Log is the append-only record of every operation the server has seen, per tenant.
//
// It is the source of truth for synchronisation: the merge engine is a pure function over it, and a
// replica only ever downloads what it missed, by cursor.
type Log interface {
	// Append stores op under tenant and assigns it the next sequence. When an operation with the
	// same op_id is already stored, it returns the existing record and fresh=false: that is the
	// idempotency guarantee, not an error.
	Append(ctx context.Context, tenant string, op Op) (stored StoredOp, fresh bool, err error)
	// Since returns the operations with Seq > after, in sequence order, up to limit. limit <= 0
	// means no limit.
	Since(ctx context.Context, tenant string, after int64, limit int) ([]StoredOp, error)
	// Cursor returns the highest sequence assigned in the tenant, or 0 when it is empty.
	Cursor(ctx context.Context, tenant string) (int64, error)
}

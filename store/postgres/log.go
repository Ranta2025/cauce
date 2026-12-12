// Package postgres stores the operation log in PostgreSQL.
//
// It is the production adapter for cauce.Log. Everything it does is in one transaction per
// operation: sequence allocation and insertion either both happen or neither does, because a
// sequence consumed without an operation would silently open a hole in the cursor a replica
// follows, and a replica that skips a sequence skips an operation nobody will ever send again.
package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Ranta2025/cauce"
)

// Log is the PostgreSQL implementation of cauce.Log.
type Log struct {
	db *sql.DB
}

// New returns a log over db. The caller owns the connection pool and applies schema.sql.
func New(db *sql.DB) *Log { return &Log{db: db} }

// uniqueViolation is the SQLSTATE PostgreSQL returns for a duplicate key.
const uniqueViolation = "23505"

// sqlStater lets the adapter recognise a SQLSTATE without importing one specific driver: pgx, lib/pq
// and anything else database/sql can drive all expose it.
type sqlStater interface{ SQLState() string }

// Append implements cauce.Log.
func (l *Log) Append(ctx context.Context, tenant string, op cauce.Op) (cauce.StoredOp, bool, error) {
	if tenant == "" {
		return cauce.StoredOp{}, false, cauce.ErrNoTenant
	}
	if err := op.Validate(); err != nil {
		return cauce.StoredOp{}, false, err
	}

	// Answer a retry from the stored row before allocating anything: burning a sequence on a
	// duplicate would be harmless but pointless, and this keeps the common retry path read-only.
	if existing, found, err := l.get(ctx, tenant, op.OpID); err != nil || found {
		return existing, false, err
	}

	fields := op.Fields
	if fields == nil {
		fields = map[string]any{}
	}
	payload, err := json.Marshal(fields)
	if err != nil {
		return cauce.StoredOp{}, false, fmt.Errorf("postgres: encode fields of %s: %w", op.OpID, err)
	}

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return cauce.StoredOp{}, false, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx,
		`insert into sync_tenants (tenant_id, next_seq) values ($1, 1)
		 on conflict (tenant_id) do nothing`, tenant); err != nil {
		return cauce.StoredOp{}, false, fmt.Errorf("postgres: ensure tenant: %w", err)
	}

	var seq int64
	if err := tx.QueryRowContext(ctx,
		`update sync_tenants set next_seq = next_seq + 1
		 where tenant_id = $1
		 returning next_seq - 1`, tenant).Scan(&seq); err != nil {
		return cauce.StoredOp{}, false, fmt.Errorf("postgres: allocate sequence: %w", err)
	}

	_, err = tx.ExecContext(ctx,
		`insert into sync_ops
		   (tenant_id, seq, op_id, replica_id, kind, entity_type, entity_id, hlc_wall, hlc_counter, fields)
		 values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		tenant, seq, op.OpID, op.ReplicaID, string(op.Kind), op.EntityType, op.EntityID,
		op.HLC.Wall, int64(op.HLC.Counter), payload)
	if err != nil {
		var state sqlStater
		if errors.As(err, &state) && state.SQLState() == uniqueViolation {
			// Another push of the same operation won the race. Its sequence is the truth; ours is
			// released with the transaction, which is why the sequence is allocated inside it.
			if err := tx.Rollback(); err != nil {
				return cauce.StoredOp{}, false, err
			}
			existing, found, err := l.get(ctx, tenant, op.OpID)
			if err != nil {
				return cauce.StoredOp{}, false, err
			}
			if !found {
				return cauce.StoredOp{}, false, fmt.Errorf("postgres: %s collided but is not stored", op.OpID)
			}
			return existing, false, nil
		}
		return cauce.StoredOp{}, false, fmt.Errorf("postgres: insert operation: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return cauce.StoredOp{}, false, err
	}

	return cauce.StoredOp{Op: op, TenantID: tenant, Seq: seq}, true, nil
}

// Since implements cauce.Log.
func (l *Log) Since(ctx context.Context, tenant string, after int64, limit int) ([]cauce.StoredOp, error) {
	if tenant == "" {
		return nil, cauce.ErrNoTenant
	}

	var (
		rows *sql.Rows
		err  error
	)
	if limit > 0 {
		rows, err = l.db.QueryContext(ctx, sinceQuery+` limit $3`, tenant, after, limit)
	} else {
		rows, err = l.db.QueryContext(ctx, sinceQuery, tenant, after)
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: read since %d: %w", after, err)
	}
	defer func() { _ = rows.Close() }()

	var out []cauce.StoredOp
	for rows.Next() {
		stored, err := scanOp(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, stored)
	}
	return out, rows.Err()
}

const sinceQuery = `
	select tenant_id, seq, op_id, replica_id, kind, entity_type, entity_id, hlc_wall, hlc_counter, fields
	  from sync_ops
	 where tenant_id = $1 and seq > $2
	 order by seq`

// Cursor implements cauce.Log.
func (l *Log) Cursor(ctx context.Context, tenant string) (int64, error) {
	if tenant == "" {
		return 0, cauce.ErrNoTenant
	}

	var next int64
	err := l.db.QueryRowContext(ctx,
		`select next_seq from sync_tenants where tenant_id = $1`, tenant).Scan(&next)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("postgres: read cursor: %w", err)
	}
	return next - 1, nil
}

// get returns the stored operation with this id, if the tenant already has it.
func (l *Log) get(ctx context.Context, tenant, opID string) (cauce.StoredOp, bool, error) {
	row := l.db.QueryRowContext(ctx, `
		select tenant_id, seq, op_id, replica_id, kind, entity_type, entity_id, hlc_wall, hlc_counter, fields
		  from sync_ops
		 where tenant_id = $1 and op_id = $2`, tenant, opID)

	stored, err := scanOp(row)
	if errors.Is(err, sql.ErrNoRows) {
		return cauce.StoredOp{}, false, nil
	}
	if err != nil {
		return cauce.StoredOp{}, false, err
	}
	return stored, true, nil
}

// scanner is satisfied by both *sql.Row and *sql.Rows.
type scanner interface{ Scan(dest ...any) error }

func scanOp(s scanner) (cauce.StoredOp, error) {
	var (
		stored  cauce.StoredOp
		kind    string
		counter int64
		payload []byte
	)
	if err := s.Scan(&stored.TenantID, &stored.Seq, &stored.OpID, &stored.ReplicaID, &kind,
		&stored.EntityType, &stored.EntityID, &stored.HLC.Wall, &counter, &payload); err != nil {
		return cauce.StoredOp{}, err
	}
	stored.Kind = cauce.Kind(kind)
	stored.HLC.Counter = uint32(counter)
	stored.HLC.ReplicaID = stored.ReplicaID
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &stored.Fields); err != nil {
			return cauce.StoredOp{}, fmt.Errorf("postgres: decode fields of %s: %w", stored.OpID, err)
		}
	}
	if stored.Fields == nil {
		stored.Fields = map[string]any{}
	}
	return stored, nil
}

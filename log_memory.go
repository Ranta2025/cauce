package cauce

import (
	"context"
	"fmt"
	"sync"
)

// MemoryLog is an in-memory Log. It exists for tests, the demo and local development; the production
// adapter is the Postgres one. It is safe for concurrent use.
type MemoryLog struct {
	mu       sync.RWMutex
	byTenant map[string]*tenantLog
}

type tenantLog struct {
	ops  []StoredOp
	byID map[string]int
	next int64
}

// NewMemoryLog returns an empty in-memory log.
func NewMemoryLog() *MemoryLog {
	return &MemoryLog{
		byTenant: make(map[string]*tenantLog),
	}
}

// Append implements Log.
func (l *MemoryLog) Append(ctx context.Context, tenant string, op Op) (StoredOp, bool, error) {
	if err := ctx.Err(); err != nil {
		return StoredOp{}, false, err
	}
	if tenant == "" {
		return StoredOp{}, false, ErrNoTenant
	}
	if err := op.Validate(); err != nil {
		return StoredOp{}, false, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	t := l.byTenant[tenant]
	if t == nil {
		t = &tenantLog{byID: make(map[string]int)}
		l.byTenant[tenant] = t
	}
	if idx, ok := t.byID[op.OpID]; ok {
		return t.ops[idx], false, nil
	}

	t.next++
	stored := StoredOp{Op: op, TenantID: tenant, Seq: t.next}
	t.byID[op.OpID] = len(t.ops)
	t.ops = append(t.ops, stored)
	return stored, true, nil
}

// Since implements Log.
func (l *MemoryLog) Since(ctx context.Context, tenant string, after int64, limit int) ([]StoredOp, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tenant == "" {
		return nil, ErrNoTenant
	}

	l.mu.RLock()
	defer l.mu.RUnlock()

	t := l.byTenant[tenant]
	if t == nil {
		return nil, nil
	}

	// Sequences are dense and start at 1, so the first index after the cursor is the cursor itself.
	start := int(after)
	if start < 0 {
		start = 0
	}
	if start >= len(t.ops) {
		return nil, nil
	}
	out := t.ops[start:]
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	// Copy so a caller cannot mutate the stored log by appending to the returned slice.
	result := make([]StoredOp, len(out))
	copy(result, out)
	return result, nil
}

// Cursor implements Log.
func (l *MemoryLog) Cursor(ctx context.Context, tenant string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if tenant == "" {
		return 0, ErrNoTenant
	}

	l.mu.RLock()
	defer l.mu.RUnlock()

	if t := l.byTenant[tenant]; t != nil {
		return t.next, nil
	}
	return 0, nil
}

// String makes the log readable in a failing test.
func (l *MemoryLog) String() string {
	l.mu.RLock()
	defer l.mu.RUnlock()

	out := "MemoryLog{"
	for tenant, t := range l.byTenant {
		out += fmt.Sprintf("%s: %d ops (cursor %d), ", tenant, len(t.ops), t.next)
	}
	return out + "}"
}

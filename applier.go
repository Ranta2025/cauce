package cauce

import (
	"context"
	"errors"
)

// projectPageSize bounds how much of the log Project holds at once. A projection of a long-lived
// tenant must not load its whole history into memory at the same time as it replays it.
const projectPageSize = 500

// Applier writes one resolved entity into the host application's own tables.
//
// Cauce never writes business tables: it computes what the row must look like, and the host applies
// it with its own schema, in its own transaction, with its own column names. That is what lets it be
// adopted by an existing backend without a migration of the data that matters.
type Applier interface {
	// Apply writes one entity. It is called in deterministic order, once per entity per projection.
	// The entity is owned by the projection: an applier must neither mutate it nor retain it.
	Apply(ctx context.Context, tenant string, e Entity) error
}

// Project replays a tenant's log through the merge engine and hands every resulting entity to
// applier, returning how many entities it wrote.
//
// It is how an existing backend materialises Cauce's state: read the log, get the resolved rows,
// write them. Replaying from the beginning is safe at any time because every operation is applied
// through last-writer-wins registers, so the result is the same whether the projection runs after
// one restart or after a thousand.
func Project(ctx context.Context, log Log, tenant string, applier Applier) (int, error) {
	if tenant == "" {
		return 0, ErrNoTenant
	}
	if applier == nil {
		return 0, errors.New("cauce: project needs an applier")
	}

	state := NewState()
	var cursor int64
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		page, err := log.Since(ctx, tenant, cursor, projectPageSize)
		if err != nil {
			return 0, err
		}
		if len(page) == 0 {
			break
		}
		for _, stored := range page {
			if _, err := Apply(state, stored.Op); err != nil {
				return 0, err
			}
		}
		cursor = page[len(page)-1].Seq
	}

	entities := state.Entities()
	for i := range entities {
		if err := applier.Apply(ctx, tenant, *entities[i]); err != nil {
			return 0, err
		}
	}
	return len(entities), nil
}

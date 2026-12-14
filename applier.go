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
	if applier == nil {
		return 0, errors.New("cauce: project needs an applier")
	}

	state, err := StateFrom(ctx, log, tenant)
	if err != nil {
		return 0, err
	}

	entities := state.Entities()
	for i := range entities {
		if err := applier.Apply(ctx, tenant, *entities[i]); err != nil {
			return 0, err
		}
	}
	return len(entities), nil
}

// StateFrom rebuilds a tenant's resolved state from its log.
//
// It is what a host calls the first time it has to apply a push for a tenant: the
// push only carries what changed, so the merge needs the state those changes land
// on. Rebuilding is a full replay, which is why a host that serves many pushes keeps
// the result instead of rebuilding each time.
func StateFrom(ctx context.Context, log Log, tenant string) (*State, error) {
	return stateFrom(ctx, log, tenant, nil)
}

// stateFrom replays the log into a fresh state, leaving out the operations in skip.
func stateFrom(ctx context.Context, log Log, tenant string, skip map[string]struct{}) (*State, error) {
	if tenant == "" {
		return nil, ErrNoTenant
	}

	state := NewState()
	var cursor int64
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		page, err := log.Since(ctx, tenant, cursor, projectPageSize)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return state, nil
		}
		for _, stored := range page {
			if _, skipped := skip[stored.OpID]; skipped {
				continue
			}
			if _, err := Apply(state, stored.Op); err != nil {
				return nil, err
			}
		}
		cursor = page[len(page)-1].Seq
	}
}

// StateFromBefore rebuilds a tenant's state as it was *before* the given operations.
//
// A host that applies a push has already stored those operations, so replaying the log
// naively would produce a state that already contains them: applying them again changes
// nothing, and the host would write nothing. Skipping them replays the state the batch
// actually lands on.
func StateFromBefore(ctx context.Context, log Log, tenant string, skip []Op) (*State, error) {
	skipIDs := make(map[string]struct{}, len(skip))
	for _, op := range skip {
		skipIDs[op.OpID] = struct{}{}
	}
	return stateFrom(ctx, log, tenant, skipIDs)
}

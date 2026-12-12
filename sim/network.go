package sim

import (
	"context"
	"errors"
	"fmt"
	"math/rand"

	"github.com/Ranta2025/cauce"
)

// defaultPullLimit bounds one pull so a replica learns operations in chunks, the way a device does
// over a slow link. Nothing is lost by the limit: the cursor, not the batch size, is what says what
// was already seen.
const defaultPullLimit = 16

// simTenant is the log scope every simulation writes to. A simulation models one tenant's devices;
// tenant isolation is the server's concern, verified where the server is.
const simTenant = "sim"

// ErrNotQuiescent is returned when replicas still have work after the allowed number of sync
// rounds, for example because the link drops everything forever. It is an explicit failure instead
// of a retry that never ends.
var ErrNotQuiescent = errors.New("sim: replicas did not reconcile within the allowed rounds")

// NetworkConfig describes the transport faults a simulation injects. The zero value is a perfect
// link.
type NetworkConfig struct {
	// Seed makes every random decision reproducible: the same seed with the same call order produces
	// the same drops, the same duplicates and the same reorderings.
	Seed int64
	// DropRate is the probability that a pushed operation never reaches the log. A dropped operation
	// stays in the replica queue, so the next Sync is the retry. 1 means a cut link, 0 a perfect one.
	DropRate float64
	// DuplicateRate is the probability that a delivered operation is delivered twice, in either
	// direction. Both the log and the replica must absorb that.
	DuplicateRate float64
}

// NetworkStats counts what the transport actually did. It exists so a test can prove it exercised
// the failure it claims: a convergence test over a link that dropped nothing would prove nothing.
type NetworkStats struct {
	// Dropped is how many pushes were lost.
	Dropped int
	// Duplicated is how many deliveries were repeated.
	Duplicated int
	// Reordered is how many deliveries landed in a position other than the one they were sent in.
	Reordered int
}

// Network is the only path between replicas. It owns the shared log and the seeded randomness that
// decides what the link loses, repeats or reorders.
type Network struct {
	log           *cauce.MemoryLog
	tenant        string
	rng           *rand.Rand
	dropRate      float64
	duplicateRate float64

	dropped    int
	duplicated int
	reordered  int
}

// NewNetwork returns a transport over log. Simulations are single-threaded by design: a concurrent
// driver would make the drop order — and therefore the whole outcome — depend on the scheduler.
func NewNetwork(log *cauce.MemoryLog, cfg NetworkConfig) *Network {
	return &Network{
		log:           log,
		tenant:        simTenant,
		rng:           rand.New(rand.NewSource(cfg.Seed)),
		dropRate:      cfg.DropRate,
		duplicateRate: cfg.DuplicateRate,
	}
}

// Stats returns what the transport has done so far.
func (n *Network) Stats() NetworkStats {
	return NetworkStats{Dropped: n.dropped, Duplicated: n.duplicated, Reordered: n.reordered}
}

// Sync is the only way state moves between replicas: it pushes the replica's queued operations to
// the shared log, then pulls everything after its cursor.
//
// It makes exactly one attempt per queued operation, so a drop is retried by the next Sync instead
// of spinning inside this call. A sync therefore always terminates: the queue only shrinks when the
// log acknowledged something, and the pull loop only advances the cursor.
func (n *Network) Sync(ctx context.Context, r *Replica) error {
	if err := n.push(ctx, r); err != nil {
		return err
	}
	return n.pull(ctx, r)
}

// push sends the replica's queue to the log. An operation leaves the queue only after the log stored
// it: the queue is the durability the link does not provide.
func (n *Network) push(ctx context.Context, r *Replica) error {
	queued := r.queue
	r.queue = nil

	delivered := make([]cauce.Op, 0, len(queued))
	retry := make([]cauce.Op, 0, len(queued))
	for _, op := range queued {
		if n.drop() {
			retry = append(retry, op)
			continue
		}
		delivered = append(delivered, op)
		if n.duplicate() {
			delivered = append(delivered, op)
		}
	}

	// Reordering happens before the log sees anything, so the sequence a replica pulls is not the
	// order its author wrote it. That is exactly what the merge must survive.
	shuffleDeliveries(n, delivered, func(op cauce.Op) string { return op.OpID })

	for i, op := range delivered {
		if _, _, err := n.log.Append(ctx, n.tenant, op); err != nil {
			// The log did not acknowledge these, so keep them: the next sync retries them.
			r.queue = append(retry, delivered[i:]...)
			return fmt.Errorf("sim: push %s: %w", op.OpID, err)
		}
	}
	r.queue = retry
	return nil
}

// pull reads every operation after the replica's cursor, in chunks, and applies it. The cursor
// advances over the whole batch before applying it: the batch came from the log, so a missing or
// repeated delivery is the transport's concern, not the cursor's.
func (n *Network) pull(ctx context.Context, r *Replica) error {
	for {
		stored, err := n.log.Since(ctx, n.tenant, r.cursor, defaultPullLimit)
		if err != nil {
			return fmt.Errorf("sim: pull replica %s after %d: %w", r.id, r.cursor, err)
		}
		if len(stored) == 0 {
			return nil
		}
		r.cursor = stored[len(stored)-1].Seq

		// The replica must also survive the link repeating or reordering a pull batch: a device that
		// reconnects mid-sync can receive the same response twice.
		batch := make([]cauce.StoredOp, 0, len(stored))
		for _, op := range stored {
			batch = append(batch, op)
			if n.duplicate() {
				batch = append(batch, op)
			}
		}
		shuffleDeliveries(n, batch, func(op cauce.StoredOp) string { return op.OpID + "@" + fmt.Sprint(op.Seq) })

		for _, op := range batch {
			if err := r.applyStored(op); err != nil {
				return err
			}
		}
	}
}

// drop decides one message's fate.
func (n *Network) drop() bool {
	if n.rng.Float64() < n.dropRate {
		n.dropped++
		return true
	}
	return false
}

// duplicate decides whether a delivered message is delivered a second time.
func (n *Network) duplicate() bool {
	if n.rng.Float64() < n.duplicateRate {
		n.duplicated++
		return true
	}
	return false
}

// shuffleDeliveries reorders a batch in place and counts the positions that changed, which is what
// lets Stats report a real reorder instead of "the shuffle ran".
func shuffleDeliveries[T any](n *Network, batch []T, key func(T) string) {
	before := make([]string, len(batch))
	for i, item := range batch {
		before[i] = key(item)
	}
	n.rng.Shuffle(len(batch), func(i, j int) { batch[i], batch[j] = batch[j], batch[i] })
	for i, item := range batch {
		if key(item) != before[i] {
			n.reordered++
		}
	}
}

// syncAll runs one sync round over every replica, in the given order. The order is fixed so the
// seeded randomness stays deterministic.
func (n *Network) syncAll(ctx context.Context, replicas []*Replica) error {
	for _, r := range replicas {
		if err := n.Sync(ctx, r); err != nil {
			return err
		}
	}
	return nil
}

// quiescent reports whether every replica has an empty queue and has pulled the whole log. It is
// the termination condition that keeps the sync loop bounded.
func (n *Network) quiescent(ctx context.Context, replicas []*Replica) (bool, error) {
	end, err := n.log.Cursor(ctx, n.tenant)
	if err != nil {
		return false, fmt.Errorf("sim: read log cursor: %w", err)
	}
	for _, r := range replicas {
		if r.Pending() != 0 || r.cursor != end {
			return false, nil
		}
	}
	return true, nil
}

// RunUntilQuiescent syncs every replica round after round until nothing is left to move, and returns
// how many rounds it took.
//
// The budget is the point: a link that never delivers again must fail with ErrNotQuiescent instead
// of retrying forever. A round is one sync per replica, so a drop costs one round, not a spin.
func (n *Network) RunUntilQuiescent(ctx context.Context, replicas []*Replica, maxRounds int) (int, error) {
	for round := 1; round <= maxRounds; round++ {
		if err := ctx.Err(); err != nil {
			return round - 1, err
		}
		if err := n.syncAll(ctx, replicas); err != nil {
			return round, err
		}
		done, err := n.quiescent(ctx, replicas)
		if err != nil {
			return round, err
		}
		if done {
			return round, nil
		}
	}
	return maxRounds, fmt.Errorf("%w: %d replicas, %d rounds", ErrNotQuiescent, len(replicas), maxRounds)
}

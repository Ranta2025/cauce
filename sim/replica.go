package sim

import (
	"fmt"

	"github.com/Ranta2025/cauce"
)

// Replica is one device: its own materialised state, the cursor of what it has pulled, and the
// outbound operations the network has not acknowledged yet.
//
// The queue is the only source of outbound operations. A local write applies to the local state
// first — otherwise the user would not see their own edit while offline — and is then queued for the
// log. It never touches the log directly, which is what makes "not yet synchronised" a real state.
type Replica struct {
	id    string
	state *cauce.State
	// cursor is the highest log sequence this replica has pulled. It restarts from here on every
	// sync, so the replica can miss a message and still recover without a full download.
	cursor int64
	// queue holds operations the log has not acknowledged. A drop leaves an operation here, so the
	// next sync is the retry.
	queue []cauce.Op
	// applied remembers the operation ids applied from the log. The merge is idempotent, so this is
	// not needed for correctness; it exists so "delivered twice, applied once" is observable, and a
	// duplicated pull batch still costs one apply instead of one per copy.
	applied        map[string]struct{}
	appliedFromLog int
}

// NewReplica returns an empty replica with the given identity.
func NewReplica(id string) *Replica {
	return &Replica{
		id:      id,
		state:   cauce.NewState(),
		applied: make(map[string]struct{}),
	}
}

// ID returns the replica identity, which is also the HLC tie-breaker its operations carry.
func (r *Replica) ID() string { return r.id }

// Digest is the stable hash of the replica's state, the value tests compare to prove convergence.
func (r *Replica) Digest() string { return r.state.Digest() }

// Pending returns how many locally produced operations the log has not acknowledged.
func (r *Replica) Pending() int { return len(r.queue) }

// AppliedFromLog returns how many distinct operations this replica applied from the log.
func (r *Replica) AppliedFromLog() int { return r.appliedFromLog }

// LocalWrite applies an operation to the local state and queues it for the log.
//
// The operation must be issued by this replica: a replica that queued someone else's operation
// would make the wire format lie about who wrote what, and the HLC's tie-break would point at the
// wrong device.
func (r *Replica) LocalWrite(op cauce.Op) error {
	if err := op.Validate(); err != nil {
		return fmt.Errorf("sim: replica %s: %w", r.id, err)
	}
	if op.ReplicaID != r.id {
		return fmt.Errorf("sim: replica %s cannot write operation %s issued by %s", r.id, op.OpID, op.ReplicaID)
	}
	if _, err := cauce.Apply(r.state, op); err != nil {
		return fmt.Errorf("sim: replica %s: %w", r.id, err)
	}
	r.queue = append(r.queue, op)
	return nil
}

// applyStored merges one operation pulled from the log.
func (r *Replica) applyStored(stored cauce.StoredOp) error {
	if _, seen := r.applied[stored.OpID]; seen {
		// The transport delivered an operation this replica already applied: the state would not
		// change, but counting it again would hide a real double apply behind the merge's
		// idempotence.
		return nil
	}
	if _, err := cauce.Apply(r.state, stored.Op); err != nil {
		return fmt.Errorf("sim: replica %s: %w", r.id, err)
	}
	r.applied[stored.OpID] = struct{}{}
	r.appliedFromLog++
	return nil
}

package cauce

import (
	"fmt"
	"math/rand"
	"testing"
	"testing/quick"

	"github.com/Ranta2025/cauce/hlc"
)

// genOp is a randomly generated operation. testing/quick fills it with arbitrary values, so every
// field is clamped here instead of trusting the range.
type genOp struct {
	Entity  uint8
	Kind    uint8
	Field   uint8
	Value   int64
	Wall    int64
	Counter uint8
	Replica uint8
}

func abs(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

var (
	testFields   = []string{"name", "phone", "address"}
	testReplicas = []string{"replica-a", "replica-b", "replica-c"}
)

// buildOps turns generated values into valid operations with stable identities. The ids depend on
// the position in the generated slice, so shuffling later never renames an operation.
func buildOps(generated []genOp) []Op {
	ops := make([]Op, 0, len(generated))
	for i, g := range generated {
		kinds := []Kind{KindCreate, KindSet, KindDelete}
		kind := kinds[int(g.Kind)%len(kinds)]
		replica := testReplicas[int(g.Replica)%len(testReplicas)]

		op := Op{
			OpID:       fmt.Sprintf("op-%d", i),
			ReplicaID:  replica,
			Kind:       kind,
			EntityType: "client",
			EntityID:   fmt.Sprintf("c-%d", int(g.Entity)%3),
			HLC: hlc.Timestamp{
				// A small wall range forces ties, so the replica id tie-break is exercised too.
				Wall:      abs(g.Wall) % 5,
				Counter:   uint32(g.Counter % 3),
				ReplicaID: replica,
			},
		}
		if kind != KindDelete {
			field := testFields[int(g.Field)%len(testFields)]
			op.Fields = map[string]any{field: abs(g.Value) % 10}
		}
		ops = append(ops, op)
	}
	return ops
}

func applyAll(ops []Op) *State {
	s := NewState()
	for _, op := range ops {
		if _, err := Apply(s, op); err != nil {
			panic("generated an invalid operation: " + err.Error())
		}
	}
	return s
}

// shuffleWith returns a permutation driven by the operations themselves, so a failing case can be
// replayed from the printed ops without needing the generator's seed.
func shuffleWith(ops []Op, seed int64) []Op {
	out := make([]Op, len(ops))
	copy(out, ops)
	rng := rand.New(rand.NewSource(seed))
	rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

func seedFor(ops []Op) int64 {
	var seed int64 = 1
	for _, op := range ops {
		seed = seed*31 + int64(len(op.OpID)+len(op.EntityID)+int(op.HLC.Wall)+int(op.HLC.Counter))
		seed = seed*31 + int64(len(op.Fields))
	}
	return seed
}

// TestPropertyConvergenceUnderAnyOrder is the central claim of the project: replicas that received
// the same operations hold the same state, whatever the order.
func TestPropertyConvergenceUnderAnyOrder(t *testing.T) {
	cfg := &quick.Config{MaxCount: 400}

	property := func(generated []genOp) bool {
		ops := buildOps(generated)
		seed := seedFor(ops)

		for attempt := int64(0); attempt < 3; attempt++ {
			a := applyAll(ops)
			b := applyAll(shuffleWith(ops, seed+attempt))
			if a.Digest() != b.Digest() {
				return false
			}
		}
		return true
	}

	if err := quick.Check(property, cfg); err != nil {
		t.Fatalf("convergence under reordering failed: %v", err)
	}
}

// TestPropertyDuplicateDeliveryChangesNothing pins the idempotency the whole protocol relies on.
func TestPropertyDuplicateDeliveryChangesNothing(t *testing.T) {
	cfg := &quick.Config{MaxCount: 300}

	property := func(generated []genOp) bool {
		ops := buildOps(generated)

		once := applyAll(ops)

		twice := NewState()
		for _, op := range ops {
			if _, err := Apply(twice, op); err != nil {
				return false
			}
			if _, err := Apply(twice, op); err != nil {
				return false
			}
		}
		return once.Digest() == twice.Digest()
	}

	if err := quick.Check(property, cfg); err != nil {
		t.Fatalf("duplicate delivery changed the state: %v", err)
	}
}

// TestPropertyIncrementalApplicationEqualsBatch checks that syncing in chunks converges to the same
// state as applying everything at once: that is what lets a device sync a slice at a time.
func TestPropertyIncrementalApplicationEqualsBatch(t *testing.T) {
	cfg := &quick.Config{MaxCount: 300}

	property := func(generated []genOp) bool {
		ops := buildOps(generated)
		if len(ops) == 0 {
			return true
		}

		batch := applyAll(ops)

		incremental := NewState()
		cut := len(ops) / 2
		for _, op := range ops[:cut] {
			if _, err := Apply(incremental, op); err != nil {
				return false
			}
		}
		if incremental.Digest() == "" {
			return false
		}
		for _, op := range ops[cut:] {
			if _, err := Apply(incremental, op); err != nil {
				return false
			}
		}
		return batch.Digest() == incremental.Digest()
	}

	if err := quick.Check(property, cfg); err != nil {
		t.Fatalf("incremental application diverged from the batch: %v", err)
	}
}

// TestMaríaScenarioConverges is the worked example from the design, kept as a named regression: two
// devices edit the same client while disconnected, one of them deletes her, and both must agree.
func TestMaríaScenarioConverges(t *testing.T) {
	name := op(KindCreate, "op-1", "replica-a", 1000, map[string]any{"name": "María"})
	phoneA := op(KindSet, "op-2", "replica-a", 2000, map[string]any{"phone": "555-1111"})
	deleteA := op(KindDelete, "op-3", "replica-a", 4000, nil)
	addressB := op(KindSet, "op-4", "replica-b", 5000, map[string]any{"address": "Calle 8"})

	phoneAFirst := applyAll([]Op{name, phoneA, deleteA, addressB})
	addressBFirst := applyAll([]Op{addressB, deleteA, phoneA, name})

	if phoneAFirst.Digest() != addressBFirst.Digest() {
		t.Fatal("the two devices disagree")
	}

	e, _ := phoneAFirst.Entity("client", "c-1")
	if !e.Deleted {
		t.Fatal("the row was deleted on one device and must stay deleted")
	}
	if got := e.Fields["phone"].Value; got != "555-1111" {
		t.Fatalf("the phone edit is kept for audit, got %v", got)
	}
	// The address edit is newer than the tombstone: it is kept and is not a conflict. It does not
	// resurrect the row either — only an explicit create does that.
	if got := e.Fields["address"].Value; got != "Calle 8" {
		t.Fatalf("a newer edit is kept, address = %v", got)
	}
	conflicts := phoneAFirst.Conflicts("client", "c-1")
	if len(conflicts) != 1 || conflicts[0].Field != "phone" {
		t.Fatalf("only the edit older than the tombstone is a conflict, got %v", conflicts)
	}
}

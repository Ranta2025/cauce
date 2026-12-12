package sim

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/Ranta2025/cauce"
	"github.com/Ranta2025/cauce/hlc"
)

// scenarioOp builds a valid operation for a named replica. The wall clock is explicit because the
// simulator must not read the real clock: a test that depends on "now" is not reproducible.
func scenarioOp(kind cauce.Kind, opID, replica string, wall int64, entity string, fields map[string]any) cauce.Op {
	return cauce.Op{
		OpID:       opID,
		ReplicaID:  replica,
		Kind:       kind,
		EntityType: "client",
		EntityID:   entity,
		Fields:     fields,
		HLC:        hlc.Timestamp{Wall: wall, ReplicaID: replica},
	}
}

// TestReplicasConvergeThroughTheLog is the claim this package exists to prove: with N replicas and
// an unreliable link, once everyone has synchronised everyone holds the same state. Note what is
// asserted: not that the pure merge is order independent (merge_test does that) but that the whole
// push/pull path through the log reaches the same digest.
func TestReplicasConvergeThroughTheLog(t *testing.T) {
	ctx := context.Background()

	for replicas := 2; replicas <= 5; replicas++ {
		for _, seed := range []int64{1, 7, 42, 1234} {
			s := Scenario{Seed: seed, ReplicaCount: replicas, OpCount: 40}
			res, err := s.Run(ctx)
			if err != nil {
				t.Fatalf("%s failed: %v", s, err)
			}

			// Quiescence means every injected operation reached the log; otherwise the digest could
			// agree because everyone is equally missing the same data.
			if res.LogOps != s.OpCount {
				t.Fatalf("%s: log holds %d operations, want %d", s, res.LogOps, s.OpCount)
			}
			// A run over a perfect link would converge trivially, so demand that the transport
			// actually failed: drops, duplicates and reordering all happened.
			if res.Stats.Dropped == 0 || res.Stats.Duplicated == 0 || res.Stats.Reordered == 0 {
				t.Fatalf("%s did not exercise the link: %+v", s, res.Stats)
			}
			for i, digest := range res.Digests {
				if digest != res.Digests[0] {
					t.Fatalf("%s: replica %d diverged: %s != %s", s, i, digest, res.Digests[0])
				}
			}
		}
	}
}

// TestOfflineReplicaDivergesAndConverges pins the middle of the story: an offline replica really is
// divergent, so convergence afterwards is not an artifact of both sides having been empty.
func TestOfflineReplicaDivergesAndConverges(t *testing.T) {
	ctx := context.Background()
	log := cauce.NewMemoryLog()
	net := NewNetwork(log, NetworkConfig{Seed: 3}) // no drops: the partition is the missing Sync

	a := NewReplica("replica-a")
	b := NewReplica("replica-b")

	mustWrite(t, a, scenarioOp(cauce.KindCreate, "op-1", a.ID(), 1000, "c-1", map[string]any{"name": "María"}))
	mustWrite(t, b, scenarioOp(cauce.KindSet, "op-2", b.ID(), 2000, "c-1", map[string]any{"phone": "555-1111"}))

	// Only A reaches the log; B never calls Sync, which is what being offline means here.
	if err := net.Sync(ctx, a); err != nil {
		t.Fatalf("sync replica-a: %v", err)
	}
	if a.Digest() == b.Digest() {
		t.Fatalf("an offline replica cannot hold the same state: digest %s", a.Digest())
	}

	// B comes back: one sync pushes its queue and pulls what it missed.
	if err := net.Sync(ctx, b); err != nil {
		t.Fatalf("sync replica-b: %v", err)
	}
	if b.Pending() != 0 {
		t.Fatalf("replica-b still has %d queued operations after syncing", b.Pending())
	}
	// A must pull B's edit before both can agree; the log, not a side channel, carries it.
	if err := net.Sync(ctx, a); err != nil {
		t.Fatalf("sync replica-a again: %v", err)
	}
	if a.Digest() != b.Digest() {
		t.Fatalf("replicas did not converge: %s != %s", a.Digest(), b.Digest())
	}
}

// TestDuplicateDeliveryAppliesOnce proves both dedupe layers: the log stores an operation once even
// if the transport delivers it twice, and the replica applies it once even if the pull batch repeats
// it. Counting applications is the only way to see this; the digest would hide a double apply
// because the merge is idempotent by design.
func TestDuplicateDeliveryAppliesOnce(t *testing.T) {
	ctx := context.Background()
	log := cauce.NewMemoryLog()
	net := NewNetwork(log, NetworkConfig{Seed: 5, DuplicateRate: 1}) // every message is delivered twice

	a := NewReplica("replica-a")
	b := NewReplica("replica-b")
	mustWrite(t, a, scenarioOp(cauce.KindSet, "op-1", a.ID(), 1000, "c-1", map[string]any{"phone": "555-1111"}))

	if err := net.Sync(ctx, a); err != nil {
		t.Fatalf("sync replica-a: %v", err)
	}
	if net.Stats().Duplicated == 0 {
		t.Fatal("the network did not duplicate anything, so this test proves nothing")
	}
	if got := a.AppliedFromLog(); got != 1 {
		t.Fatalf("replica-a applied %d operations from the log, want 1", got)
	}
	cursor, err := log.Cursor(ctx, simTenant)
	if err != nil {
		t.Fatalf("log cursor: %v", err)
	}
	if cursor != 1 {
		t.Fatalf("log stored %d operations, want 1", cursor)
	}

	if err := net.Sync(ctx, b); err != nil {
		t.Fatalf("sync replica-b: %v", err)
	}
	if got := b.AppliedFromLog(); got != 1 {
		t.Fatalf("replica-b applied %d operations from the log, want 1", got)
	}
	if a.Digest() != b.Digest() {
		t.Fatalf("duplicate delivery broke convergence: %s != %s", a.Digest(), b.Digest())
	}
}

// TestDroppedOperationsArriveWhenResent is the dropped-message case: the link loses everything, the
// queue keeps the operation, and the next sync on a working link is the retry. Nothing else is
// needed, which is why the replica cannot remove an operation before the log acknowledges it.
func TestDroppedOperationsArriveWhenResent(t *testing.T) {
	ctx := context.Background()
	log := cauce.NewMemoryLog()

	// A partitioned link: every push is dropped. This is "the network is down", not "the queue
	// forgot", so the operations must still be there afterwards.
	cut := NewNetwork(log, NetworkConfig{Seed: 11, DropRate: 1})
	a := NewReplica("replica-a")
	b := NewReplica("replica-b")
	mustWrite(t, a, scenarioOp(cauce.KindCreate, "op-1", a.ID(), 1000, "c-1", map[string]any{"name": "María"}))
	mustWrite(t, a, scenarioOp(cauce.KindSet, "op-2", a.ID(), 2000, "c-1", map[string]any{"phone": "555-1111"}))

	if err := cut.Sync(ctx, a); err != nil {
		t.Fatalf("sync replica-a on a cut link: %v", err)
	}
	if got := cut.Stats().Dropped; got != 2 {
		t.Fatalf("dropped %d messages, want 2", got)
	}
	if got := a.Pending(); got != 2 {
		t.Fatalf("replica-a has %d queued operations after a cut sync, want 2", got)
	}
	cursor, err := log.Cursor(ctx, simTenant)
	if err != nil {
		t.Fatalf("log cursor: %v", err)
	}
	if cursor != 0 {
		t.Fatalf("the log stored %d operations even though every push was dropped", cursor)
	}
	if err := cut.Sync(ctx, b); err != nil {
		t.Fatalf("sync replica-b on a cut link: %v", err)
	}
	if a.Digest() == b.Digest() {
		t.Fatal("replica-b cannot know replica-a's edits while the link is cut")
	}

	// The link heals. The replicas do nothing special: the queue is retried by the next sync.
	live := NewNetwork(log, NetworkConfig{Seed: 12})
	if _, err := live.RunUntilQuiescent(ctx, []*Replica{a, b}, 10); err != nil {
		t.Fatalf("replicas did not reconcile after the link healed: %v", err)
	}
	if a.Pending() != 0 || b.Pending() != 0 {
		t.Fatalf("queues not empty after quiescence: replica-a %d, replica-b %d", a.Pending(), b.Pending())
	}
	if a.Digest() != b.Digest() {
		t.Fatalf("replicas did not converge after a resend: %s != %s", a.Digest(), b.Digest())
	}
}

// TestSyncTerminatesAtQuiescence covers the bounded-loop requirement. A run must stop when nothing
// is left to move, and a link that never heals must report that instead of retrying forever.
func TestSyncTerminatesAtQuiescence(t *testing.T) {
	ctx := context.Background()

	for _, seed := range []int64{2, 9, 21} {
		s := Scenario{Seed: seed, ReplicaCount: 3, OpCount: 25}
		res, err := s.Run(ctx)
		if err != nil {
			t.Fatalf("%s did not reach quiescence: %v", s, err)
		}
		if res.Rounds <= 0 {
			t.Fatalf("%s reported %d rounds", s, res.Rounds)
		}
		if res.Rounds > 100 {
			t.Fatalf("%s needed %d rounds; the retry loop is not bounded in practice", s, res.Rounds)
		}
	}

	// A permanently partitioned link must exhaust its budget and say so: no infinite retry.
	log := cauce.NewMemoryLog()
	cut := NewNetwork(log, NetworkConfig{Seed: 4, DropRate: 1})
	r := NewReplica("replica-a")
	mustWrite(t, r, scenarioOp(cauce.KindSet, "op-1", r.ID(), 1000, "c-1", map[string]any{"phone": "555-1111"}))

	rounds, err := cut.RunUntilQuiescent(ctx, []*Replica{r}, 5)
	if !errors.Is(err, ErrNotQuiescent) {
		t.Fatalf("a link that never heals must return ErrNotQuiescent, got %v", err)
	}
	if rounds != 5 {
		t.Fatalf("stopped after %d rounds, want the 5-round budget", rounds)
	}
}

// TestSameSeedSameOutcome is the reproducibility contract: copying the printed scenario is enough
// to replay a failure, because every random decision comes from the seed.
func TestSameSeedSameOutcome(t *testing.T) {
	ctx := context.Background()
	s := Scenario{Seed: 42, ReplicaCount: 4, OpCount: 30}

	first, err := s.Run(ctx)
	if err != nil {
		t.Fatalf("%s failed: %v", s, err)
	}
	second, err := s.Run(ctx)
	if err != nil {
		t.Fatalf("%s failed on replay: %v", s, err)
	}

	if first.Scenario != s.String() {
		t.Fatalf("result names scenario %q, want %q", first.Scenario, s.String())
	}
	if !slices.Equal(first.Digests, second.Digests) {
		t.Fatalf("%s is not reproducible: %v then %v", s, first.Digests, second.Digests)
	}
	if first.Rounds != second.Rounds || first.LogOps != second.LogOps {
		t.Fatalf("%s is not reproducible: %+v then %+v", s, first, second)
	}
}

func mustWrite(t *testing.T, r *Replica, op cauce.Op) {
	t.Helper()
	if err := r.LocalWrite(op); err != nil {
		t.Fatalf("replica %s write %s: %v", r.ID(), op.OpID, err)
	}
}

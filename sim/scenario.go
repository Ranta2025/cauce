package sim

import (
	"context"
	"fmt"
	"math/rand"

	"github.com/Ranta2025/cauce"
	"github.com/Ranta2025/cauce/hlc"
)

const (
	// scenarioDropRate and scenarioDuplicateRate are lossy enough that a scenario exercises drops and
	// repeats in almost every run, and mild enough that quiescence is reached in a few rounds.
	scenarioDropRate      = 0.3
	scenarioDuplicateRate = 0.15
	// scenarioMaxRounds bounds a scenario run. With a 30% drop rate every operation lands long before
	// this; the budget exists so a broken run fails instead of hanging.
	scenarioMaxRounds = 200
)

// Scenario is a runnable, printable partition simulation. Seed, ReplicaCount and OpCount are
// everything needed to replay it, and String is formatted to be pasted into a failing test.
type Scenario struct {
	Seed         int64
	ReplicaCount int
	OpCount      int
}

// String is the compact, pasteable form of the scenario.
func (s Scenario) String() string {
	return fmt.Sprintf("sim{seed=%d replicas=%d ops=%d}", s.Seed, s.ReplicaCount, s.OpCount)
}

// Result is what one scenario run observed.
type Result struct {
	// Scenario is the printed description, carried in the result so a failing assertion can quote it.
	Scenario string
	// Digests holds one state digest per replica, in replica order.
	Digests []string
	// Rounds is how many sync rounds were needed to reach quiescence.
	Rounds int
	// LogOps is how many operations the shared log ended up holding.
	LogOps int
	// Stats is what the transport did, so a test can prove the run exercised loss and reordering
	// instead of converging over a link that never failed.
	Stats NetworkStats
}

// Run builds the replicas, injects the generated operations and syncs until quiescent.
func (s Scenario) Run(ctx context.Context) (Result, error) {
	if s.ReplicaCount < 1 {
		return Result{}, fmt.Errorf("sim: scenario %s needs at least one replica", s)
	}
	if s.OpCount < 0 {
		return Result{}, fmt.Errorf("sim: scenario %s has a negative operation count", s)
	}

	replicas := make([]*Replica, s.ReplicaCount)
	for i := range replicas {
		replicas[i] = NewReplica(replicaID(i))
	}

	log := cauce.NewMemoryLog()
	net := NewNetwork(log, NetworkConfig{
		Seed:          s.Seed,
		DropRate:      scenarioDropRate,
		DuplicateRate: scenarioDuplicateRate,
	})

	for _, op := range generateOps(s.Seed, s.ReplicaCount, s.OpCount) {
		// The generator only produces ids for replicas that exist, so the index is always in range.
		target := replicas[replicaIndex(op.ReplicaID)]
		if err := target.LocalWrite(op); err != nil {
			return Result{}, fmt.Errorf("sim: scenario %s: %w", s, err)
		}
	}

	rounds, err := net.RunUntilQuiescent(ctx, replicas, scenarioMaxRounds)
	if err != nil {
		return Result{}, fmt.Errorf("sim: scenario %s: %w", s, err)
	}

	cursor, err := log.Cursor(ctx, net.tenant)
	if err != nil {
		return Result{}, fmt.Errorf("sim: scenario %s: %w", s, err)
	}

	res := Result{
		Scenario: s.String(),
		Digests:  make([]string, len(replicas)),
		Rounds:   rounds,
		LogOps:   int(cursor),
		Stats:    net.Stats(),
	}
	for i, r := range replicas {
		res.Digests[i] = r.Digest()
	}
	return res, nil
}

// replicaID is derived from the index rather than generated, so the printed scenario alone
// determines every identifier in the run.
func replicaID(index int) string { return fmt.Sprintf("r%d", index) }

// replicaIndex reverses replicaID. Ids are "r" followed by the index, which keeps parsing trivial.
func replicaIndex(id string) int {
	var index int
	for _, digit := range id[1:] {
		index = index*10 + int(digit-'0')
	}
	return index
}

var (
	scenarioFields = []string{"name", "phone", "address"}
	// Creates are half as likely as edits and deletes because a dataset of nothing but creates never
	// exercises the field registers the merge is about.
	scenarioKinds = []cauce.Kind{cauce.KindCreate, cauce.KindSet, cauce.KindSet, cauce.KindDelete}
)

// generateOps produces the operations a scenario injects, deterministically from seed.
//
// Wall time advances with the operation index: every replica's issued timestamps then increase, the
// way a real hlc.Clock guarantees. Using the real clock here would make a replay differ between runs.
func generateOps(seed int64, replicaCount, count int) []cauce.Op {
	if replicaCount < 1 {
		replicaCount = 1
	}
	rng := rand.New(rand.NewSource(seed))
	ops := make([]cauce.Op, 0, count)
	for i := 0; i < count; i++ {
		author := replicaID(rng.Intn(replicaCount))
		op := cauce.Op{
			OpID:       fmt.Sprintf("op-%d", i),
			ReplicaID:  author,
			Kind:       scenarioKinds[rng.Intn(len(scenarioKinds))],
			EntityType: "client",
			EntityID:   fmt.Sprintf("c-%d", rng.Intn(3)),
			HLC:        hlc.Timestamp{Wall: int64(1000 + i), ReplicaID: author},
		}
		if op.Kind != cauce.KindDelete {
			op.Fields = map[string]any{scenarioFields[rng.Intn(len(scenarioFields))]: rng.Intn(10)}
		}
		ops = append(ops, op)
	}
	return ops
}

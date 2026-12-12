package sim

import (
	"context"
	"testing"
)

// BenchmarkReconcile measures one full reconciliation: N replicas each write their share of the
// operations while the link drops, duplicates and reorders, and everyone syncs until quiescent. It
// is the number that answers "how much does a six-hour offline day cost to reconcile".
func BenchmarkReconcile(b *testing.B) {
	ctx := context.Background()

	for _, replicas := range []int{2, 5} {
		b.Run(replicaName(replicas), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				s := Scenario{Seed: int64(i), ReplicaCount: replicas, OpCount: 200}
				if _, err := s.Run(ctx); err != nil {
					b.Fatalf("%s: %v", s, err)
				}
			}
		})
	}
}

func replicaName(n int) string {
	switch n {
	case 2:
		return "replicas_2"
	case 5:
		return "replicas_5"
	default:
		return "replicas_many"
	}
}

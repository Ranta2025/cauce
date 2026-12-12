package cauce

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/Ranta2025/cauce/hlc"
)

// benchOp builds an operation for benchmarking. The clock is fixed so the measurement covers the
// merge, not the wall clock.
func benchOp(i int, entity string) Op {
	return Op{
		OpID:       fmt.Sprintf("op-%d", i),
		ReplicaID:  "replica-a",
		Kind:       KindSet,
		EntityType: "client",
		EntityID:   entity,
		Fields:     map[string]any{"phone": "555-1234", "name": "María"},
		HLC:        hlc.Timestamp{Wall: int64(1000 + i), ReplicaID: "replica-a"},
	}
}

// BenchmarkApplyUniqueEntities is the common case in a real sync: a replica's backlog arrives as
// operations on mostly different rows, so almost every write wins its field.
func BenchmarkApplyUniqueEntities(b *testing.B) {
	ops := make([]Op, b.N)
	for i := range ops {
		ops[i] = benchOp(i, fmt.Sprintf("c-%d", i))
	}

	b.ReportAllocs()
	b.ResetTimer()
	s := NewState()
	for i := 0; i < b.N; i++ {
		if _, err := Apply(s, ops[i]); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkApplyContendedField is the worst case: every operation writes the same entity and the
// same field, so the merge compares a clock on every single one and almost all of them lose.
func BenchmarkApplyContendedField(b *testing.B) {
	ops := make([]Op, b.N)
	for i := range ops {
		ops[i] = benchOp(i, "c-1")
	}

	b.ReportAllocs()
	b.ResetTimer()
	s := NewState()
	for i := 0; i < b.N; i++ {
		if _, err := Apply(s, ops[i]); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkClockSend measures the ordering primitive on its own: every operation a replica produces
// pays for it, so it has to be cheap.
func BenchmarkClockSend(b *testing.B) {
	c := hlc.New("replica-a", nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = c.Send()
	}
}

// BenchmarkOpEncode measures the cost and, through B/op, the size of one operation on the wire. The
// size is the number that matters on metered mobile data.
func BenchmarkOpEncode(b *testing.B) {
	op := benchOp(1, "c-1")

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		payload, err := json.Marshal(op)
		if err != nil {
			b.Fatal(err)
		}
		if len(payload) == 0 {
			b.Fatal("empty payload")
		}
	}
}

// BenchmarkLogAppend measures the log's own cost with no database in the way: the floor that the
// network, the driver and Postgres are added to in production.
func BenchmarkLogAppend(b *testing.B) {
	log := NewMemoryLog()
	ops := make([]Op, b.N)
	for i := range ops {
		ops[i] = benchOp(i, fmt.Sprintf("c-%d", i))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := log.Append(context.Background(), "salon-1", ops[i]); err != nil {
			b.Fatal(err)
		}
	}
}

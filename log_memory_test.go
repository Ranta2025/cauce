package cauce

import (
	"context"
	"testing"

	"github.com/Ranta2025/cauce/hlc"
)

func newTestLog() *MemoryLog { return NewMemoryLog() }

func mustAppend(t *testing.T, l *MemoryLog, tenant string, op Op) (StoredOp, bool) {
	t.Helper()
	stored, fresh, err := l.Append(context.Background(), tenant, op)
	if err != nil {
		t.Fatalf("append %s: %v", op.OpID, err)
	}
	return stored, fresh
}

func TestAppendAssignsMonotonicSequencePerTenant(t *testing.T) {
	l := newTestLog()

	first, fresh := mustAppend(t, l, "salon-1", testOp("op-1", "replica-a", 1000))
	second, _ := mustAppend(t, l, "salon-1", testOp("op-2", "replica-a", 1001))

	if !fresh {
		t.Fatal("the first append should be fresh")
	}
	if first.Seq != 1 || second.Seq != 2 {
		t.Fatalf("sequences = %d, %d; want 1, 2", first.Seq, second.Seq)
	}
}

func TestSequenceIsIndependentPerTenant(t *testing.T) {
	l := newTestLog()

	_, _ = mustAppend(t, l, "salon-1", testOp("op-1", "replica-a", 1000))
	_, _ = mustAppend(t, l, "salon-1", testOp("op-2", "replica-a", 1001))
	other, _ := mustAppend(t, l, "salon-2", testOp("op-1", "replica-a", 1002))

	if other.Seq != 1 {
		t.Fatalf("a different tenant starts at 1, got %d", other.Seq)
	}
}

func TestSameOpIDIsStoredOncePerTenant(t *testing.T) {
	l := newTestLog()
	op := testOp("op-1", "replica-a", 1000)

	first, fresh := mustAppend(t, l, "salon-1", op)
	again, freshAgain := mustAppend(t, l, "salon-1", op)

	if !fresh {
		t.Fatal("the first append should be fresh")
	}
	if freshAgain {
		t.Fatal("re-appending the same op_id must not be fresh")
	}
	if again.Seq != first.Seq {
		t.Fatalf("duplicate returned seq %d, want the original %d", again.Seq, first.Seq)
	}

	all, err := l.Since(context.Background(), "salon-1", 0, 0)
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	if len(all) != 1 {
		t.Fatalf("stored %d operations, want 1", len(all))
	}
}

func TestSameOpIDInDifferentTenantsIsStoredTwice(t *testing.T) {
	l := newTestLog()

	if _, fresh := mustAppend(t, l, "salon-1", testOp("op-1", "replica-a", 1000)); !fresh {
		t.Fatal("first tenant append should be fresh")
	}
	if _, fresh := mustAppend(t, l, "salon-2", testOp("op-1", "replica-a", 1000)); !fresh {
		t.Fatal("the same op_id in another tenant is a different operation")
	}
}

func TestSinceReturnsOnlyOperationsAfterTheCursor(t *testing.T) {
	l := newTestLog()
	for i, id := range []string{"op-1", "op-2", "op-3"} {
		mustAppend(t, l, "salon-1", testOp(id, "replica-a", int64(1000+i)))
	}

	afterFirst, err := l.Since(context.Background(), "salon-1", 1, 0)
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	if len(afterFirst) != 2 || afterFirst[0].OpID != "op-2" || afterFirst[1].OpID != "op-3" {
		t.Fatalf("got %v, want op-2 then op-3", ids(afterFirst))
	}

	limited, err := l.Since(context.Background(), "salon-1", 0, 2)
	if err != nil {
		t.Fatalf("since with limit: %v", err)
	}
	if len(limited) != 2 {
		t.Fatalf("limit ignored: got %d operations", len(limited))
	}

	none, err := l.Since(context.Background(), "salon-1", 3, 0)
	if err != nil {
		t.Fatalf("since at head: %v", err)
	}
	if len(none) != 0 {
		t.Fatalf("expected nothing after the head, got %v", ids(none))
	}
}

func TestSinceNeverLeaksAnotherTenant(t *testing.T) {
	l := newTestLog()
	mustAppend(t, l, "salon-1", testOp("op-1", "replica-a", 1000))
	mustAppend(t, l, "salon-2", testOp("op-2", "replica-a", 1001))

	got, err := l.Since(context.Background(), "salon-1", 0, 0)
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	if len(got) != 1 || got[0].OpID != "op-1" {
		t.Fatalf("tenant leak: got %v", ids(got))
	}
}

func TestCursorReportsTheHeadSequence(t *testing.T) {
	l := newTestLog()

	if cursor, err := l.Cursor(context.Background(), "salon-1"); err != nil || cursor != 0 {
		t.Fatalf("empty tenant cursor = %d, %v; want 0, nil", cursor, err)
	}

	mustAppend(t, l, "salon-1", testOp("op-1", "replica-a", 1000))
	mustAppend(t, l, "salon-1", testOp("op-2", "replica-a", 1001))

	if cursor, err := l.Cursor(context.Background(), "salon-1"); err != nil || cursor != 2 {
		t.Fatalf("cursor = %d, %v; want 2, nil", cursor, err)
	}
}

func TestRejectsOperationWithoutTenant(t *testing.T) {
	l := newTestLog()
	if _, _, err := l.Append(context.Background(), "", testOp("op-1", "replica-a", 1000)); err == nil {
		t.Fatal("an operation without a tenant must be rejected")
	}
}

func TestAppendRejectsInvalidOperation(t *testing.T) {
	l := newTestLog()
	op := testOp("", "replica-a", 1000)

	if _, _, err := l.Append(context.Background(), "salon-1", op); err == nil {
		t.Fatal("an operation without an op_id must be rejected")
	}
	if cursor, _ := l.Cursor(context.Background(), "salon-1"); cursor != 0 {
		t.Fatalf("a rejected append must not consume a sequence, cursor = %d", cursor)
	}
}

func TestStoredOpKeepsTheClockForOrdering(t *testing.T) {
	l := newTestLog()
	op := testOp("op-1", "replica-a", 4242)
	op.HLC = hlc.Timestamp{Wall: 4242, Counter: 7, ReplicaID: "replica-a"}

	stored, _ := mustAppend(t, l, "salon-1", op)

	if stored.HLC.Compare(op.HLC) != 0 {
		t.Fatalf("stored hlc = %v, want %v", stored.HLC, op.HLC)
	}
}

func ids(ops []StoredOp) []string {
	out := make([]string, len(ops))
	for i, op := range ops {
		out[i] = op.OpID
	}
	return out
}

package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Ranta2025/cauce"
	"github.com/Ranta2025/cauce/hlc"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" driver database/sql needs
)

// openTestDB returns a log over a real database, or skips. These tests are the only place the
// adapter meets PostgreSQL: without a DSN there is nothing honest to assert, so they skip loudly
// instead of pretending a passing answer.
func openTestDB(t testing.TB) *Log {
	t.Helper()

	dsn := os.Getenv("CAUCE_PG_DSN")
	if dsn == "" {
		t.Skip("CAUCE_PG_DSN is not set: this adapter needs a real PostgreSQL to be meaningful")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open %s: %v", dsn, err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}

	schema, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	if _, err := db.ExecContext(ctx, string(schema)); err != nil {
		t.Fatalf("apply schema: %v", err)
	}
	if _, err := db.ExecContext(ctx, `truncate sync_ops; delete from sync_tenants`); err != nil {
		t.Fatalf("reset tables: %v", err)
	}
	return New(db)
}

func testOp(opID, replica, entity string, wall int64) cauce.Op {
	return cauce.Op{
		OpID:       opID,
		ReplicaID:  replica,
		Kind:       cauce.KindSet,
		EntityType: "client",
		EntityID:   entity,
		Fields:     map[string]any{"phone": "555"},
		HLC:        hlc.Timestamp{Wall: wall, ReplicaID: replica},
	}
}

func TestAppendAndSinceRoundTrip(t *testing.T) {
	log := openTestDB(t)
	ctx := context.Background()

	op := testOp("op-1", "replica-a", "c-1", 1000)
	stored, fresh, err := log.Append(ctx, "salon-1", op)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if !fresh || stored.Seq != 1 {
		t.Fatalf("stored = %+v fresh = %v, want seq 1 and fresh", stored, fresh)
	}

	page, err := log.Since(ctx, "salon-1", 0, 0)
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	if len(page) != 1 {
		t.Fatalf("read %d operations, want 1", len(page))
	}
	if page[0].HLC != op.HLC {
		t.Fatalf("clock round trip: %v, want %v", page[0].HLC, op.HLC)
	}
	if page[0].Fields["phone"] != "555" {
		t.Fatalf("fields round trip: %v", page[0].Fields)
	}
}

func TestSequenceIsMonotonicPerTenant(t *testing.T) {
	log := openTestDB(t)
	ctx := context.Background()

	for i, opID := range []string{"op-1", "op-2", "op-3"} {
		stored, _, err := log.Append(ctx, "salon-1", testOp(opID, "replica-a", "c-1", int64(1000+i)))
		if err != nil {
			t.Fatalf("append %s: %v", opID, err)
		}
		if stored.Seq != int64(i+1) {
			t.Fatalf("%s got seq %d, want %d", opID, stored.Seq, i+1)
		}
	}

	other, _, err := log.Append(ctx, "salon-2", testOp("op-1", "replica-a", "c-1", 1000))
	if err != nil {
		t.Fatalf("append for the second tenant: %v", err)
	}
	if other.Seq != 1 {
		t.Fatalf("a new tenant starts at 1, got %d", other.Seq)
	}
}

func TestDuplicateOpIDReturnsTheOriginalSequence(t *testing.T) {
	log := openTestDB(t)
	ctx := context.Background()
	op := testOp("op-1", "replica-a", "c-1", 1000)

	first, _, err := log.Append(ctx, "salon-1", op)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	again, fresh, err := log.Append(ctx, "salon-1", op)
	if err != nil {
		t.Fatalf("re-append: %v", err)
	}
	if fresh {
		t.Fatal("a duplicate must not be fresh")
	}
	if again.Seq != first.Seq {
		t.Fatalf("duplicate got seq %d, want %d", again.Seq, first.Seq)
	}
}

func TestConcurrentAppendsAllocateDistinctSequences(t *testing.T) {
	log := openTestDB(t)
	ctx := context.Background()

	const writers = 8
	seqs := make([]int64, writers)
	errs := make([]error, writers)

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			stored, _, err := log.Append(ctx, "salon-1", testOp(fmt.Sprintf("op-%d", i), "replica-a", "c-1", int64(1000+i)))
			seqs[i], errs[i] = stored.Seq, err
		}(i)
	}
	wg.Wait()

	seen := make(map[int64]bool, writers)
	for i := 0; i < writers; i++ {
		if errs[i] != nil {
			t.Fatalf("writer %d: %v", i, errs[i])
		}
		if seen[seqs[i]] {
			t.Fatalf("sequence %d was handed to two writers", seqs[i])
		}
		seen[seqs[i]] = true
	}
}

func TestSinceHonoursLimitAndCursor(t *testing.T) {
	log := openTestDB(t)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if _, _, err := log.Append(ctx, "salon-1", testOp(fmt.Sprintf("op-%d", i), "replica-a", "c-1", int64(1000+i))); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	page, err := log.Since(ctx, "salon-1", 0, 2)
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	if len(page) != 2 || page[0].Seq != 1 || page[1].Seq != 2 {
		t.Fatalf("limited page = %v, want seqs 1..2", page)
	}

	rest, err := log.Since(ctx, "salon-1", 2, 0)
	if err != nil {
		t.Fatalf("since after page: %v", err)
	}
	if len(rest) != 3 || rest[0].Seq != 3 {
		t.Fatalf("rest = %d operations starting at %d, want 3 starting at 3", len(rest), rest[0].Seq)
	}

	cursor, err := log.Cursor(ctx, "salon-1")
	if err != nil || cursor != 5 {
		t.Fatalf("cursor = %d, %v; want 5, nil", cursor, err)
	}
	if cursor, err := log.Cursor(ctx, "nobody"); err != nil || cursor != 0 {
		t.Fatalf("unknown tenant cursor = %d, %v; want 0, nil", cursor, err)
	}
}

func TestTenantsAreIsolated(t *testing.T) {
	log := openTestDB(t)
	ctx := context.Background()
	if _, _, err := log.Append(ctx, "salon-1", testOp("op-1", "replica-a", "c-1", 1000)); err != nil {
		t.Fatalf("append: %v", err)
	}
	if _, _, err := log.Append(ctx, "salon-2", testOp("op-2", "replica-a", "c-1", 1001)); err != nil {
		t.Fatalf("append: %v", err)
	}

	page, err := log.Since(ctx, "salon-1", 0, 0)
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	if len(page) != 1 || page[0].OpID != "op-1" {
		t.Fatalf("tenant leak: %v", page)
	}
}

func TestAppendRefusesAnOperationWithoutTenant(t *testing.T) {
	log := openTestDB(t)
	if _, _, err := log.Append(context.Background(), "", testOp("op-1", "replica-a", "c-1", 1000)); !errors.Is(err, cauce.ErrNoTenant) {
		t.Fatalf("err = %v, want ErrNoTenant", err)
	}
}

// TestConcurrentDuplicatePushStoresOneRow is the race the unique index exists for: two devices (or
// one device retrying through a flaky link) push the same operation at the same moment. Exactly one
// wins, both are told the same sequence, and the tenant log holds one row — never two, and never a
// sequence consumed by the loser.
func TestConcurrentDuplicatePushStoresOneRow(t *testing.T) {
	log := openTestDB(t)
	ctx := context.Background()
	op := testOp("op-dup", "replica-a", "c-1", 1000)

	const writers = 8
	type result struct {
		stored cauce.StoredOp
		fresh  bool
		err    error
	}
	results := make([]result, writers)

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			stored, fresh, err := log.Append(ctx, "salon-1", op)
			results[i] = result{stored: stored, fresh: fresh, err: err}
		}(i)
	}
	wg.Wait()

	freshCount := 0
	var seq int64
	for i, r := range results {
		if r.err != nil {
			t.Fatalf("writer %d: %v", i, r.err)
		}
		if r.fresh {
			freshCount++
		}
		if seq == 0 {
			seq = r.stored.Seq
		}
		if r.stored.Seq != seq {
			t.Fatalf("writer %d got seq %d, writer 0 got %d: they must agree", i, r.stored.Seq, seq)
		}
	}
	if freshCount != 1 {
		t.Fatalf("%d writers reported a fresh store, want exactly 1", freshCount)
	}

	page, err := log.Since(ctx, "salon-1", 0, 0)
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	if len(page) != 1 {
		t.Fatalf("the log holds %d rows, want 1", len(page))
	}
	if cursor, err := log.Cursor(ctx, "salon-1"); err != nil || cursor != 1 {
		t.Fatalf("cursor = %d, %v; want 1: the losers must not consume a sequence", cursor, err)
	}
}

// BenchmarkAppend measures the real cost of storing one operation: the number a mobile backend pays
// per edit, and the floor the network is added to on top.
func BenchmarkAppend(b *testing.B) {
	log := openTestDB(b)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := log.Append(ctx, "bench", testOp(fmt.Sprintf("op-%d", i), "replica-a", "c-1", int64(1000+i))); err != nil {
			b.Fatal(err)
		}
	}
}

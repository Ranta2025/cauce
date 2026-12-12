package cauce

import (
	"context"
	"errors"
	"testing"
)

// recordingApplier captures what the projection handed to the host app.
type recordingApplier struct {
	seen   []string
	failOn string
}

func (r *recordingApplier) Apply(_ context.Context, tenant string, e Entity) error {
	if r.failOn != "" && e.ID == r.failOn {
		return errors.New("applier refused")
	}
	r.seen = append(r.seen, tenant+"/"+e.ID)
	return nil
}

func TestProjectWritesEveryEntityOnce(t *testing.T) {
	log := NewMemoryLog()
	ctx := context.Background()

	ops := []Op{
		op(KindCreate, "op-1", "replica-a", 1000, map[string]any{"name": "María"}),
		op(KindSet, "op-2", "replica-b", 2000, map[string]any{"phone": "555"}),
	}
	second := op(KindCreate, "op-3", "replica-a", 1000, map[string]any{"name": "Ana"})
	second.EntityID = "c-2"
	ops = append(ops, second)

	for _, o := range ops {
		if _, _, err := log.Append(ctx, "salon-1", o); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	applier := &recordingApplier{}
	n, err := Project(ctx, log, "salon-1", applier)
	if err != nil {
		t.Fatalf("project: %v", err)
	}

	if n != 2 {
		t.Fatalf("projected %d entities, want 2", n)
	}
	want := []string{"salon-1/c-1", "salon-1/c-2"}
	if len(applier.seen) != len(want) {
		t.Fatalf("applier saw %v, want %v", applier.seen, want)
	}
	for i, id := range want {
		if applier.seen[i] != id {
			t.Fatalf("applier saw %v, want %v", applier.seen, want)
		}
	}
}

func TestProjectStopsOnApplierError(t *testing.T) {
	log := NewMemoryLog()
	ctx := context.Background()
	for _, o := range []Op{
		op(KindCreate, "op-1", "replica-a", 1000, map[string]any{"name": "María"}),
		op(KindCreate, "op-2", "replica-a", 2000, map[string]any{"name": "Ana"}),
	} {
		if _, _, err := log.Append(ctx, "salon-1", o); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	applier := &recordingApplier{failOn: "c-1"}
	if _, err := Project(ctx, log, "salon-1", applier); err == nil {
		t.Fatal("an applier failure must stop the projection")
	}
	if len(applier.seen) != 0 {
		t.Fatalf("the projection kept going after a failure: %v", applier.seen)
	}
}

func TestProjectRequiresTenantAndApplier(t *testing.T) {
	ctx := context.Background()
	if _, err := Project(ctx, NewMemoryLog(), "", &recordingApplier{}); err == nil {
		t.Fatal("an empty tenant must be refused")
	}
	if _, err := Project(ctx, NewMemoryLog(), "salon-1", nil); err == nil {
		t.Fatal("a nil applier must be refused")
	}
}

func TestProjectWalksTheLogInPages(t *testing.T) {
	log := NewMemoryLog()
	ctx := context.Background()
	for i := 0; i < projectPageSize+3; i++ {
		o := op(KindSet, "op-"+string(rune('a'+i%26))+string(rune('a'+i/26)), "replica-a", int64(1000+i), map[string]any{"phone": i})
		o.EntityID = "c-" + string(rune('a'+i%26)) + string(rune('a'+i/26))
		if _, _, err := log.Append(ctx, "salon-1", o); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	applier := &recordingApplier{}
	n, err := Project(ctx, log, "salon-1", applier)
	if err != nil {
		t.Fatalf("project: %v", err)
	}
	if n != projectPageSize+3 {
		t.Fatalf("projected %d entities across pages, want %d", n, projectPageSize+3)
	}
}

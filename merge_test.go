package cauce

import (
	"testing"

	"github.com/Ranta2025/cauce/hlc"
)

func op(kind Kind, opID string, replica string, wall int64, fields map[string]any) Op {
	return Op{
		OpID:       opID,
		ReplicaID:  replica,
		Kind:       kind,
		EntityType: "client",
		EntityID:   "c-1",
		Fields:     fields,
		HLC:        hlc.Timestamp{Wall: wall, ReplicaID: replica},
	}
}

func mustApply(t *testing.T, s *State, o Op) Outcome {
	t.Helper()
	out, err := Apply(s, o)
	if err != nil {
		t.Fatalf("apply %s: %v", o.OpID, err)
	}
	return out
}

func TestDifferentFieldsFromTwoReplicasBothSurvive(t *testing.T) {
	s := NewState()
	mustApply(t, s, op(KindCreate, "op-1", "replica-a", 1000, map[string]any{"name": "María"}))
	mustApply(t, s, op(KindSet, "op-2", "replica-a", 2000, map[string]any{"phone": "555-1111"}))
	mustApply(t, s, op(KindSet, "op-3", "replica-b", 2001, map[string]any{"address": "Calle 8"}))

	e, ok := s.Entity("client", "c-1")
	if !ok {
		t.Fatal("entity was not created")
	}
	for field, want := range map[string]any{"name": "María", "phone": "555-1111", "address": "Calle 8"} {
		if got := e.Fields[field].Value; got != want {
			t.Fatalf("%s = %v, want %v", field, got, want)
		}
	}
	if e.Deleted {
		t.Fatal("entity should be alive")
	}
}

func TestNewerValueWinsTheSameField(t *testing.T) {
	s := NewState()
	mustApply(t, s, op(KindSet, "op-1", "replica-a", 2000, map[string]any{"phone": "nuevo"}))
	out := mustApply(t, s, op(KindSet, "op-2", "replica-b", 1000, map[string]any{"phone": "viejo"}))

	e, _ := s.Entity("client", "c-1")
	if got := e.Fields["phone"].Value; got != "nuevo" {
		t.Fatalf("phone = %v, want the newer value", got)
	}
	if len(out.Applied) != 0 {
		t.Fatalf("the older write must not be applied, got %v", out.Applied)
	}
}

func TestEqualTimestampsAreBrokenByReplicaID(t *testing.T) {
	s := NewState()
	mustApply(t, s, op(KindSet, "op-1", "replica-b", 2000, map[string]any{"phone": "de-b"}))
	mustApply(t, s, op(KindSet, "op-2", "replica-a", 2000, map[string]any{"phone": "de-a"}))

	e, _ := s.Entity("client", "c-1")
	if got := e.Fields["phone"].Value; got != "de-b" {
		t.Fatalf("phone = %v, want the value from the higher replica id", got)
	}
}

func TestApplyingTheSameOperationTwiceChangesNothing(t *testing.T) {
	s := NewState()
	o := op(KindSet, "op-1", "replica-a", 1000, map[string]any{"phone": "555"})

	mustApply(t, s, o)
	before := s.Digest()
	mustApply(t, s, o)

	if after := s.Digest(); after != before {
		t.Fatalf("digest changed after a duplicate: %s then %s", before, after)
	}
}

func TestSetOnAnUnknownEntityIsAnUpsert(t *testing.T) {
	s := NewState()

	mustApply(t, s, op(KindSet, "op-1", "replica-a", 1000, map[string]any{"phone": "555"}))

	if _, ok := s.Entity("client", "c-1"); !ok {
		t.Fatal("a set that arrives before its create must not be lost: it upserts")
	}
}

func TestDeleteKeepsTheFieldsAndTheEntityStaysDeleted(t *testing.T) {
	s := NewState()
	mustApply(t, s, op(KindCreate, "op-1", "replica-a", 1000, map[string]any{"name": "María"}))
	mustApply(t, s, op(KindDelete, "op-2", "replica-a", 2000, nil))
	mustApply(t, s, op(KindSet, "op-3", "replica-b", 3000, map[string]any{"phone": "555"}))

	e, ok := s.Entity("client", "c-1")
	if !ok {
		t.Fatal("a deleted entity keeps its tombstone and must still be readable")
	}
	if !e.Deleted {
		t.Fatal("an edit after the delete must not resurrect the entity")
	}
	if got := e.Fields["phone"].Value; got != "555" {
		t.Fatalf("the edit is kept even though the entity is deleted, got %v", got)
	}
	if got := e.Fields["name"].Value; got != "María" {
		t.Fatalf("the tombstone must not drop the fields, name = %v", got)
	}
}

func TestCreateAfterDeleteResurrects(t *testing.T) {
	s := NewState()
	mustApply(t, s, op(KindCreate, "op-1", "replica-a", 1000, map[string]any{"name": "María"}))
	mustApply(t, s, op(KindDelete, "op-2", "replica-a", 2000, nil))
	mustApply(t, s, op(KindCreate, "op-3", "replica-a", 3000, map[string]any{"name": "María"}))

	e, _ := s.Entity("client", "c-1")
	if e.Deleted {
		t.Fatal("an explicit create newer than the delete resurrects the entity")
	}
}

func TestDeleteOlderThanCreateDoesNotKill(t *testing.T) {
	s := NewState()
	mustApply(t, s, op(KindCreate, "op-1", "replica-a", 3000, map[string]any{"name": "María"}))
	mustApply(t, s, op(KindDelete, "op-2", "replica-b", 2000, nil))

	e, _ := s.Entity("client", "c-1")
	if e.Deleted {
		t.Fatal("a delete older than the create must not win")
	}
}

func TestConflictsSurfaceEditsLostToADelete(t *testing.T) {
	s := NewState()
	mustApply(t, s, op(KindCreate, "op-1", "replica-a", 1000, map[string]any{"name": "María"}))
	mustApply(t, s, op(KindDelete, "op-2", "replica-a", 2000, nil))
	mustApply(t, s, op(KindSet, "op-3", "replica-b", 1500, map[string]any{"phone": "555"}))

	conflicts := s.Conflicts("client", "c-1")
	if len(conflicts) != 1 {
		t.Fatalf("got %d conflicts, want 1: %v", len(conflicts), conflicts)
	}
	if conflicts[0].Field != "phone" {
		t.Fatalf("conflict field = %q, want phone", conflicts[0].Field)
	}
	if conflicts[0].Reason != ReasonSupersededByDelete {
		t.Fatalf("reason = %q, want %q", conflicts[0].Reason, ReasonSupersededByDelete)
	}
}

func TestNoConflictWhenTheEditIsNewerThanTheDelete(t *testing.T) {
	s := NewState()
	mustApply(t, s, op(KindDelete, "op-1", "replica-a", 1000, nil))
	mustApply(t, s, op(KindSet, "op-2", "replica-b", 2000, map[string]any{"phone": "555"}))

	if got := s.Conflicts("client", "c-1"); len(got) != 0 {
		t.Fatalf("an edit after the delete is not a conflict, got %v", got)
	}
}

func TestDigestIsStableAndOrderIndependentForASet(t *testing.T) {
	ops := []Op{
		op(KindCreate, "op-1", "replica-a", 1000, map[string]any{"name": "María"}),
		op(KindSet, "op-2", "replica-b", 2000, map[string]any{"phone": "555"}),
		op(KindSet, "op-3", "replica-c", 1500, map[string]any{"address": "Calle 8"}),
	}
	permutations := [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}

	var want string
	for _, order := range permutations {
		s := NewState()
		for _, i := range order {
			mustApply(t, s, ops[i])
		}
		if want == "" {
			want = s.Digest()
		} else if got := s.Digest(); got != want {
			t.Fatalf("order %v produced a different digest: %s vs %s", order, got, want)
		}
	}
}

func TestOutcomeReportsWhatTheHostMustWrite(t *testing.T) {
	s := NewState()

	out := mustApply(t, s, op(KindSet, "op-1", "replica-a", 1000, map[string]any{"phone": "555", "name": "María"}))

	if out.Deleted {
		t.Fatal("a set does not delete")
	}
	if len(out.Applied) != 2 {
		t.Fatalf("applied = %v, want both fields", out.Applied)
	}
}

func TestApplyRejectsAnInvalidOperation(t *testing.T) {
	if _, err := Apply(NewState(), Op{}); err == nil {
		t.Fatal("an empty operation must be rejected")
	}
}

func TestApplyRejectsAnUnknownKind(t *testing.T) {
	o := op(Kind("upsert"), "op-1", "replica-a", 1000, map[string]any{"phone": "555"})
	if _, err := Apply(NewState(), o); err == nil {
		t.Fatal("an unknown kind must be rejected")
	}
}

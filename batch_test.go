package cauce

import (
	"testing"

	"github.com/Ranta2025/cauce/hlc"
)

func batchOp(opID, replica, entity string, kind Kind, wall int64, fields map[string]any) Op {
	return Op{
		OpID:       opID,
		ReplicaID:  replica,
		Kind:       kind,
		EntityType: "client",
		EntityID:   entity,
		Fields:     fields,
		HLC:        hlc.Timestamp{Wall: wall, ReplicaID: replica},
	}
}

// TestApplyBatchReturnsOnlyWhatChanged is the contract the push path needs: hand
// back the entities an incoming batch actually moved, so the host writes those rows
// and nothing else. Replaying the whole log per push is correct and quadratic.
func TestApplyBatchReturnsOnlyWhatChanged(t *testing.T) {
	s := NewState()
	ops := []Op{
		batchOp("op-1", "replica-a", "c-1", KindCreate, 1000, map[string]any{"name": "María"}),
		batchOp("op-2", "replica-b", "c-1", KindSet, 2000, map[string]any{"phone": "555"}),
		batchOp("op-3", "replica-a", "c-2", KindCreate, 1500, map[string]any{"name": "Ana"}),
	}

	changed, err := ApplyBatch(s, ops)
	if err != nil {
		t.Fatalf("apply batch: %v", err)
	}

	if len(changed) != 2 {
		t.Fatalf("changed %d entidades, quiere 2 (c-1 una sola vez)", len(changed))
	}
	if changed[0].ID != "c-1" || changed[1].ID != "c-2" {
		t.Fatalf("changed = %v, quiere c-1 y después c-2", []string{changed[0].ID, changed[1].ID})
	}
	if changed[0].Fields["phone"].Value != "555" {
		t.Fatalf("la entidad devuelta no trae el cambio: %+v", changed[0].Fields)
	}
}

func TestApplyBatchOmitsOperationsThatLost(t *testing.T) {
	s := NewState()
	if _, err := ApplyBatch(s, []Op{batchOp("op-1", "replica-a", "c-1", KindSet, 5000, map[string]any{"phone": "nuevo"})}); err != nil {
		t.Fatalf("primer batch: %v", err)
	}

	changed, err := ApplyBatch(s, []Op{batchOp("op-2", "replica-b", "c-1", KindSet, 1000, map[string]any{"phone": "viejo"})})
	if err != nil {
		t.Fatalf("segundo batch: %v", err)
	}
	if len(changed) != 0 {
		t.Fatalf("una operación que pierde no cambia nada, devolvió %v", changed)
	}
}

func TestApplyBatchReportsTheFirstInvalidOperation(t *testing.T) {
	valid := batchOp("op-1", "replica-a", "c-1", KindSet, 1000, map[string]any{"phone": "555"})
	invalid := batchOp("op-2", "replica-a", "c-1", Kind("upsert"), 2000, map[string]any{"phone": "666"})

	if _, err := ApplyBatch(NewState(), []Op{valid, invalid}); err == nil {
		t.Fatal("una operación inválida tiene que cortar el lote y decirlo")
	}
}

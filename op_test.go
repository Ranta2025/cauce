package cauce

import (
	"encoding/json"
	"testing"

	"github.com/Ranta2025/cauce/hlc"
)

func testOp(opID, replica string, wall int64) Op {
	return Op{
		OpID:       opID,
		ReplicaID:  replica,
		Kind:       KindSet,
		EntityType: "client",
		EntityID:   "c-1",
		Fields:     map[string]any{"phone": "555-1234"},
		HLC:        hlc.Timestamp{Wall: wall, Counter: 0, ReplicaID: replica},
	}
}

func TestOpRoundTripsThroughJSONWithStableKeys(t *testing.T) {
	original := testOp("op-1", "replica-a", 1000)

	raw, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err != nil {
		t.Fatalf("unmarshal into map: %v", err)
	}
	for _, want := range []string{"op_id", "replica_id", "kind", "entity_type", "entity_id", "fields", "hlc"} {
		if _, ok := keys[want]; !ok {
			t.Fatalf("wire format is missing %q; got %s", want, raw)
		}
	}

	var hlcKeys map[string]json.RawMessage
	if err := json.Unmarshal(keys["hlc"], &hlcKeys); err != nil {
		t.Fatalf("unmarshal hlc: %v", err)
	}
	for _, want := range []string{"wall", "counter", "replica_id"} {
		if _, ok := hlcKeys[want]; !ok {
			t.Fatalf("hlc wire format is missing %q; got %s", want, keys["hlc"])
		}
	}

	var decoded Op
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.OpID != original.OpID || decoded.ReplicaID != original.ReplicaID {
		t.Fatalf("round trip lost identity: %+v", decoded)
	}
	if decoded.Kind != KindSet {
		t.Fatalf("kind = %q, want %q", decoded.Kind, KindSet)
	}
	if decoded.HLC.Compare(original.HLC) != 0 {
		t.Fatalf("hlc changed: %v then %v", original.HLC, decoded.HLC)
	}
	if got := decoded.Fields["phone"]; got != "555-1234" {
		t.Fatalf("fields lost: %v", decoded.Fields)
	}
}

func TestUnknownKindIsRejected(t *testing.T) {
	for _, kind := range []Kind{KindCreate, KindSet, KindDelete} {
		if err := kind.Validate(); err != nil {
			t.Fatalf("%q should be valid: %v", kind, err)
		}
	}
	if err := Kind("upsert").Validate(); err == nil {
		t.Fatal("an unknown kind must not validate")
	}
}

func TestOpValidateRequiresIdentity(t *testing.T) {
	base := testOp("op-1", "replica-a", 1000)

	cases := map[string]func(*Op){
		"no op id":       func(o *Op) { o.OpID = "" },
		"no replica":     func(o *Op) { o.ReplicaID = "" },
		"no entity type": func(o *Op) { o.EntityType = "" },
		"no entity id":   func(o *Op) { o.EntityID = "" },
		"bad kind":       func(o *Op) { o.Kind = Kind("upsert") },
		"no hlc":         func(o *Op) { o.HLC = hlc.Timestamp{} },
		"delete with fields": func(o *Op) {
			o.Kind = KindDelete
			o.Fields = map[string]any{"phone": "x"}
		},
		"set without fields": func(o *Op) { o.Fields = nil },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			op := base
			mutate(&op)
			if err := op.Validate(); err == nil {
				t.Fatalf("expected a validation error for %s", name)
			}
		})
	}

	if err := base.Validate(); err != nil {
		t.Fatalf("the base operation should be valid: %v", err)
	}
}

func TestDeleteIsValidWithoutFields(t *testing.T) {
	op := testOp("op-2", "replica-a", 1000)
	op.Kind = KindDelete
	op.Fields = nil

	if err := op.Validate(); err != nil {
		t.Fatalf("a delete carries no fields and is valid: %v", err)
	}
}

// wireGolden is the byte-for-byte shape the TypeScript SDK must also produce for this sample. It is
// written out here as a literal on purpose: if the Go encoder changes a key or its order, this test
// fails and so does the SDK's, which is the only thing stopping the two implementations from drifting
// apart silently.
//
// Byte identity is asserted for ordinary text, not for every possible value. Go escapes <, > and &
// as \u003c, \u003e and \u0026 and JSON.stringify does not, and a non-ASCII object key can sort
// differently in UTF-16 than in bytes. Those travel as different bytes carrying the same JSON value,
// which is what the protocol requires; the bytes are pinned so a rename or a reordering cannot hide.
const wireGolden = `{"op_id":"op-1","replica_id":"replica-a","kind":"set","entity_type":"client","entity_id":"c-1","fields":{"phone":"555-1234"},"hlc":{"wall":1765000000000,"counter":3,"replica_id":"replica-a"}}`

func TestWireFormatIsGolden(t *testing.T) {
	op := Op{
		OpID:       "op-1",
		ReplicaID:  "replica-a",
		Kind:       KindSet,
		EntityType: "client",
		EntityID:   "c-1",
		Fields:     map[string]any{"phone": "555-1234"},
		HLC:        hlc.Timestamp{Wall: 1765000000000, Counter: 3, ReplicaID: "replica-a"},
	}

	raw, err := json.Marshal(op)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(raw) != wireGolden {
		t.Fatalf("the wire format changed:\n got %s\nwant %s", raw, wireGolden)
	}
}

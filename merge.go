package cauce

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"

	"github.com/Ranta2025/cauce/hlc"
)

// FieldValue is the winning write for one field, with the clock that won it and how it was written.
type FieldValue struct {
	Value any           `json:"value"`
	HLC   hlc.Timestamp `json:"hlc"`
	// OpID is the final tie-breaker. A well-behaved hybrid logical clock never issues two identical
	// timestamps for the same replica, but a buggy or hostile client can, and then the winner would
	// otherwise be whichever arrived first — exactly the order dependence this engine exists to
	// remove. The op id makes the order total over operations, not just over timestamps.
	OpID string `json:"op_id"`
	// Via records the kind of operation that wrote it. It distinguishes the fields a create brought
	// in from an edit, which is what keeps the conflict report free of noise.
	Via Kind `json:"via"`
}

// beatsField reports whether a write with (stamp, opID) wins over the one currently stored.
func beatsField(stamp hlc.Timestamp, opID string, current FieldValue) bool {
	if c := stamp.Compare(current.HLC); c != 0 {
		return c > 0
	}
	return opID > current.OpID
}

// Entity is the materialised state of one row.
//
// It is built only from last-writer-wins registers: one per field, plus the newest create and the
// newest delete. The state after any set of operations is therefore a function of that set alone,
// never of the order they arrived in — which is what makes convergence provable instead of hopeful.
type Entity struct {
	Type   string                `json:"type"`
	ID     string                `json:"id"`
	Fields map[string]FieldValue `json:"fields"`
	// CreateAt is the newest create seen. It is what allows an explicit resurrection.
	CreateAt hlc.Timestamp `json:"create_at,omitempty"`
	// DeletedAt is the newest tombstone seen.
	DeletedAt hlc.Timestamp `json:"deleted_at,omitempty"`
	// Deleted is derived: a tombstone wins unless a newer explicit create followed it.
	Deleted bool `json:"deleted"`
}

// Reason explains why a write did not survive.
type Reason string

// ReasonSupersededByDelete marks an edit that lost to a tombstone: the row was deleted and the edit
// is older than the delete, so the row stays deleted. The edit is not discarded — it is kept in the
// log and reported here, which is the difference from answering 409 and dropping the operation.
const ReasonSupersededByDelete Reason = "superseded_by_delete"

// Conflict reports one write that lost, and to what.
type Conflict struct {
	Field  string        `json:"field"`
	Reason Reason        `json:"reason"`
	Lost   hlc.Timestamp `json:"lost_hlc"`
	To     hlc.Timestamp `json:"to_hlc"`
}

// Outcome is what the host app has to write after an operation was applied.
type Outcome struct {
	// Applied lists the fields this operation actually wrote, sorted.
	Applied []string `json:"applied"`
	// Deleted is the entity's state after the operation.
	Deleted bool `json:"deleted"`
	// Changed is false when the operation lost every field to a newer write.
	Changed bool `json:"changed"`
}

// State is the materialised view of every entity known to one replica.
type State struct {
	entities map[string]*Entity
}

// NewState returns an empty state.
func NewState() *State {
	return &State{entities: make(map[string]*Entity)}
}

func entityKey(entityType, id string) string { return entityType + "\x00" + id }

func (s *State) ensure(entityType, id string) *Entity {
	key := entityKey(entityType, id)
	e := s.entities[key]
	if e == nil {
		e = &Entity{Type: entityType, ID: id, Fields: make(map[string]FieldValue)}
		s.entities[key] = e
	}
	return e
}

// Entity returns the materialised row, if it exists. A deleted row is still returned: its tombstone
// and its fields are part of the state.
func (s *State) Entity(entityType, id string) (*Entity, bool) {
	e, ok := s.entities[entityKey(entityType, id)]
	return e, ok
}

// Entities returns every materialised row, ordered by type then id.
func (s *State) Entities() []*Entity {
	out := make([]*Entity, 0, len(s.entities))
	for _, e := range s.entities {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Type != out[j].Type {
			return out[i].Type < out[j].Type
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// Apply merges one operation into the state. It is a pure join: no clock reads, no I/O, no
// dependence on what arrived before, which is what the convergence property rests on.
func Apply(s *State, o Op) (Outcome, error) {
	if err := o.Validate(); err != nil {
		return Outcome{}, err
	}

	e := s.ensure(o.EntityType, o.EntityID)
	out := Outcome{}

	switch o.Kind {
	case KindCreate, KindSet:
		for _, name := range sortedKeys(o.Fields) {
			current, exists := e.Fields[name]
			if exists && !beatsField(o.HLC, o.OpID, current) {
				continue // an older write loses to the winner already stored
			}
			e.Fields[name] = FieldValue{Value: o.Fields[name], HLC: o.HLC, OpID: o.OpID, Via: o.Kind}
			out.Applied = append(out.Applied, name)
		}
		if o.Kind == KindCreate && o.HLC.After(e.CreateAt) {
			e.CreateAt = o.HLC
		}
	case KindDelete:
		if o.HLC.After(e.DeletedAt) {
			e.DeletedAt = o.HLC
		}
	}

	e.Deleted = isDeleted(e)
	out.Deleted = e.Deleted
	out.Changed = len(out.Applied) > 0 || o.Kind == KindDelete
	return out, nil
}

// isDeleted derives the tombstone from the two registers: a delete wins unless a strictly newer
// explicit create followed it.
func isDeleted(e *Entity) bool {
	if e.DeletedAt.ReplicaID == "" {
		return false
	}
	if e.CreateAt.ReplicaID == "" {
		return true
	}
	return !e.CreateAt.After(e.DeletedAt)
}

// Conflicts reports the fields of an entity whose winning edit is older than its tombstone, so the
// host app can show the user an edit that was superseded by a delete.
//
// Only fields written by a set are reported: the fields a create brought in are not edits racing a
// delete, and reporting them would bury the one conflict that matters.
func (s *State) Conflicts(entityType, id string) []Conflict {
	e, ok := s.entities[entityKey(entityType, id)]
	if !ok || !e.Deleted {
		return nil
	}

	var out []Conflict
	for _, name := range sortedKeys(e.Fields) {
		f := e.Fields[name]
		if f.Via != KindSet {
			continue
		}
		if f.HLC.Before(e.DeletedAt) {
			out = append(out, Conflict{
				Field:  name,
				Reason: ReasonSupersededByDelete,
				Lost:   f.HLC,
				To:     e.DeletedAt,
			})
		}
	}
	return out
}

// Digest is a stable hash of the whole state, used to assert that two replicas converged.
func (s *State) Digest() string {
	canonical := struct {
		Entities []*Entity `json:"entities"`
	}{Entities: s.Entities()}

	// encoding/json sorts map keys, and Entities() is ordered, so the bytes are deterministic.
	raw, err := json.Marshal(canonical)
	if err != nil {
		// Every value in the state came from JSON in the first place.
		panic("cauce: state is not serialisable: " + err.Error())
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ApplyBatch merges a batch of operations into s and returns the entities the batch
// actually moved, in State.Entities() order.
//
// It is the incremental counterpart to Project. Project replays a whole tenant log
// through the merge, which is right for a rebuild and wrong for every push: a
// replica's push touches a handful of rows, and a host that rewrites every row on
// every push stops being a sync.
//
// An operation that loses changes nothing and is not returned. An operation the
// engine cannot understand stops the batch and is returned as an error, because a
// caller that keeps applying past an invalid operation writes a state nobody asked
// for.
func ApplyBatch(s *State, ops []Op) ([]Entity, error) {
	changed := make(map[string]struct{}, len(ops))
	for _, op := range ops {
		out, err := Apply(s, op)
		if err != nil {
			return nil, err
		}
		if out.Changed {
			changed[entityKey(op.EntityType, op.EntityID)] = struct{}{}
		}
	}

	result := make([]Entity, 0, len(changed))
	for _, e := range s.Entities() {
		if _, ok := changed[entityKey(e.Type, e.ID)]; ok {
			result = append(result, *e)
		}
	}
	return result, nil
}

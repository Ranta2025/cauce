package cauce

import (
	"errors"
	"fmt"

	"github.com/Ranta2025/cauce/hlc"
)

// Kind is what an operation does to an entity.
type Kind string

const (
	// KindCreate inserts an entity. On an entity that already exists it behaves exactly as KindSet,
	// so a retried create can never duplicate a row.
	KindCreate Kind = "create"
	// KindSet writes individual fields. Each field is decided independently.
	KindSet Kind = "set"
	// KindDelete writes a tombstone. The fields are kept so a later edit can be classified instead
	// of resurrecting the entity by accident.
	KindDelete Kind = "delete"
)

// ErrInvalidKind is returned for a kind this version does not understand.
var ErrInvalidKind = errors.New("cauce: unknown operation kind")

// Validate reports whether the kind is one this version can apply.
func (k Kind) Validate() error {
	switch k {
	case KindCreate, KindSet, KindDelete:
		return nil
	default:
		return fmt.Errorf("%w: %q", ErrInvalidKind, string(k))
	}
}

// Op is one immutable fact produced by a replica: the unit the protocol moves and the log stores.
//
// OpID is the idempotency key. It must be unique per tenant for the lifetime of the system: a
// replica that sends the same operation twice must be acknowledged twice with the same sequence
// number, and applied once.
type Op struct {
	OpID       string         `json:"op_id"`
	ReplicaID  string         `json:"replica_id"`
	Kind       Kind           `json:"kind"`
	EntityType string         `json:"entity_type"`
	EntityID   string         `json:"entity_id"`
	Fields     map[string]any `json:"fields,omitempty"`
	HLC        hlc.Timestamp  `json:"hlc"`
}

// Validate rejects an operation that cannot be applied, before it reaches the log.
func (o Op) Validate() error {
	switch {
	case o.OpID == "":
		return errors.New("cauce: operation without op_id")
	case o.ReplicaID == "":
		return errors.New("cauce: operation without replica_id")
	case o.EntityType == "":
		return errors.New("cauce: operation without entity_type")
	case o.EntityID == "":
		return errors.New("cauce: operation without entity_id")
	}
	if err := o.Kind.Validate(); err != nil {
		return err
	}
	if o.HLC.ReplicaID == "" {
		return errors.New("cauce: operation without a hybrid logical clock")
	}
	switch o.Kind {
	case KindSet, KindCreate:
		if len(o.Fields) == 0 {
			return fmt.Errorf("cauce: %s without fields", o.Kind)
		}
	case KindDelete:
		if len(o.Fields) != 0 {
			return errors.New("cauce: delete carries no fields")
		}
	}
	return nil
}

// Status is what happened to an operation once the log accepted it.
type Status string

const (
	// StatusApplied means the merge engine applied the operation to the entity state.
	StatusApplied Status = "applied"
	// StatusRejected means it was stored but not applied. It is kept, with a reason, so the losing
	// edit is visible to the host app instead of disappearing.
	StatusRejected Status = "rejected"
)

// StoredOp is an operation as the log keeps it.
type StoredOp struct {
	Op
	// TenantID scopes the operation. Every read and write is confined to one tenant.
	TenantID string `json:"tenant_id"`
	// Seq is the per-tenant monotonic sequence the log assigned. It is the sync cursor.
	Seq int64 `json:"seq"`
	// Status and RejectWhy are set by the caller that applied the operation.
	Status    Status `json:"status,omitempty"`
	RejectWhy string `json:"reject_why,omitempty"`
}

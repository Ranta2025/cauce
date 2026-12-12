// Package hlc implements a hybrid logical clock, the ordering primitive Cauce uses to decide
// which of two concurrent edits wins.
//
// A wall clock alone cannot order operations that came from different devices: cheap Android
// devices drift and users change the time zone. A Lamport counter alone cannot order two replicas
// that never exchanged a message. A hybrid logical clock keeps the wall clock as close to real time
// as possible while guaranteeing that every timestamp this device issues is strictly greater than
// any timestamp it has already issued or seen.
//
// The replica id is part of the timestamp so that two devices that happen to produce the same
// (wall, counter) pair still have a total, deterministic order: every device breaks the tie the
// same way. That is what makes "the same result on every device" reachable without vector clocks.
package hlc

import (
	"strings"
	"sync"
	"time"
)

// Timestamp is a totally ordered point in the timeline of the whole system.
type Timestamp struct {
	Wall      int64  `json:"wall"`       // milliseconds since the Unix epoch
	Counter   uint32 `json:"counter"`    // logical ticks within the same millisecond
	ReplicaID string `json:"replica_id"` // tie-breaker: the replica that issued the timestamp
}

// Compare returns -1 if a is before b, 0 if they are identical, and 1 if a is after b.
//
// Wall time dominates, the logical counter breaks equal wall times, and the replica id breaks exact
// ties. The order is total and independent of the device that computes it.
func (a Timestamp) Compare(b Timestamp) int {
	switch {
	case a.Wall != b.Wall:
		if a.Wall < b.Wall {
			return -1
		}
		return 1
	case a.Counter != b.Counter:
		if a.Counter < b.Counter {
			return -1
		}
		return 1
	default:
		return strings.Compare(a.ReplicaID, b.ReplicaID)
	}
}

// Before reports whether a happens before b.
func (a Timestamp) Before(b Timestamp) bool { return a.Compare(b) < 0 }

// After reports whether a happens after b.
func (a Timestamp) After(b Timestamp) bool { return a.Compare(b) > 0 }

// Clock issues timestamps for one replica. It is safe for concurrent use.
type Clock struct {
	replicaID string
	now       func() time.Time

	mu      sync.Mutex
	wall    int64
	counter uint32
}

// New returns a clock for replicaID. now is injected so tests can control the wall clock; pass
// time.Now in production.
func New(replicaID string, now func() time.Time) *Clock {
	if now == nil {
		now = time.Now
	}
	return &Clock{replicaID: replicaID, now: now}
}

// ReplicaID returns the replica this clock belongs to.
func (c *Clock) ReplicaID() string { return c.replicaID }

// Send issues the timestamp for a locally produced operation.
//
// When the wall clock moved forward the counter restarts at zero; when it did not (same
// millisecond, or a clock that jumped backwards) the counter advances so the new timestamp is still
// greater than the previous one.
func (c *Clock) Send() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()

	physical := c.now().UnixMilli()
	if physical > c.wall {
		c.wall = physical
		c.counter = 0
	} else {
		c.counter++
	}
	return c.snapshot()
}

// Receive merges a timestamp observed from another replica and returns the timestamp for the next
// local event. Every subsequent local timestamp is greater than remote.
func (c *Clock) Receive(remote Timestamp) Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()

	physical := c.now().UnixMilli()
	wall := max(c.wall, remote.Wall, physical)

	switch {
	case wall == c.wall && wall == remote.Wall:
		// Both sides are at this instant: step past whichever counter is higher.
		c.counter = max(c.counter, remote.Counter) + 1
	case wall == c.wall:
		// Local side owns the instant.
		c.counter++
	case wall == remote.Wall:
		// Remote side owns the instant: step past its counter.
		c.counter = remote.Counter + 1
	default:
		// The physical clock advanced past both; start a fresh counter.
		c.counter = 0
	}
	c.wall = wall
	return c.snapshot()
}

// Timestamp returns the clock's current position without advancing it.
func (c *Clock) Timestamp() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snapshot()
}

// snapshot must be called with the lock held.
func (c *Clock) snapshot() Timestamp {
	return Timestamp{Wall: c.wall, Counter: c.counter, ReplicaID: c.replicaID}
}

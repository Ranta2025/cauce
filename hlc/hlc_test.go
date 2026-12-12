package hlc

import (
	"testing"
	"time"
)

// fixedClock returns a controllable wall clock for tests.
type fixedClock struct{ t time.Time }

func (f *fixedClock) now() time.Time { return f.t }

func (f *fixedClock) advance(ms int64) { f.t = f.t.Add(time.Duration(ms) * time.Millisecond) }

func at(ms int64) time.Time { return time.UnixMilli(ms) }

func TestSendAdvancesWallClock(t *testing.T) {
	w := &fixedClock{t: at(1000)}
	c := New("replica-a", w.now)

	ts := c.Send()

	if ts.Wall != 1000 {
		t.Fatalf("wall = %d, want 1000", ts.Wall)
	}
	if ts.Counter != 0 {
		t.Fatalf("counter = %d, want 0 on first send", ts.Counter)
	}
	if ts.ReplicaID != "replica-a" {
		t.Fatalf("replica = %q, want replica-a", ts.ReplicaID)
	}
}

func TestSendTwiceInSameMillisecondIncrementsCounter(t *testing.T) {
	w := &fixedClock{t: at(1000)}
	c := New("replica-a", w.now)

	first := c.Send()
	second := c.Send()

	if second.Wall != first.Wall {
		t.Fatalf("wall moved within the same millisecond: %d then %d", first.Wall, second.Wall)
	}
	if second.Counter != first.Counter+1 {
		t.Fatalf("counter = %d, want %d", second.Counter, first.Counter+1)
	}
	if !second.After(first) {
		t.Fatalf("second send is not after the first: %v then %v", first, second)
	}
}

func TestSendIsMonotonicWhenWallClockGoesBackwards(t *testing.T) {
	w := &fixedClock{t: at(5000)}
	c := New("replica-a", w.now)
	first := c.Send()

	w.t = at(4000) // the device clock jumped backwards
	second := c.Send()

	if !second.After(first) {
		t.Fatalf("send after a backwards clock is not after the previous one: %v then %v", first, second)
	}
	if second.Wall < first.Wall {
		t.Fatalf("wall went backwards: %d then %d", first.Wall, second.Wall)
	}
}

func TestReceiveMovesPastRemote(t *testing.T) {
	w := &fixedClock{t: at(1000)}
	c := New("replica-b", w.now)
	remote := Timestamp{Wall: 9000, Counter: 3, ReplicaID: "replica-a"}

	got := c.Receive(remote)

	if !got.After(remote) {
		t.Fatalf("receive result %v is not after remote %v", got, remote)
	}
	if got.Wall != remote.Wall {
		t.Fatalf("wall = %d, want to adopt the remote wall %d", got.Wall, remote.Wall)
	}
	if got.Counter != remote.Counter+1 {
		t.Fatalf("counter = %d, want %d", got.Counter, remote.Counter+1)
	}
}

func TestReceiveWhenLocalIsAheadKeepsLocalWall(t *testing.T) {
	w := &fixedClock{t: at(1000)}
	c := New("replica-b", w.now)
	c.Send() // local wall 1000
	c.Send()
	local := c.Timestamp()
	w.t = at(20000) // local clock now far ahead

	got := c.Receive(Timestamp{Wall: 500, Counter: 0, ReplicaID: "replica-a"})

	if got.Wall != 20000 {
		t.Fatalf("wall = %d, want 20000", got.Wall)
	}
	if !got.After(local) {
		t.Fatalf("receive result %v is not after local %v", got, local)
	}
}

func TestTiesAreBrokenByReplicaID(t *testing.T) {
	a := Timestamp{Wall: 100, Counter: 2, ReplicaID: "replica-a"}
	b := Timestamp{Wall: 100, Counter: 2, ReplicaID: "replica-b"}

	if got := a.Compare(b); got >= 0 {
		t.Fatalf("a.Compare(b) = %d, want a negative value", got)
	}
	if got := b.Compare(a); got <= 0 {
		t.Fatalf("b.Compare(a) = %d, want a positive value", got)
	}
	if got := a.Compare(a); got != 0 {
		t.Fatalf("a.Compare(a) = %d, want 0", got)
	}
}

func TestCompareOrdersByWallThenCounter(t *testing.T) {
	cases := []struct {
		name string
		a, b Timestamp
		want int
	}{
		{"wall wins", Timestamp{Wall: 200}, Timestamp{Wall: 199, Counter: 9}, 1},
		{"counter breaks equal wall", Timestamp{Wall: 200, Counter: 5}, Timestamp{Wall: 200, Counter: 4}, 1},
		{"equal", Timestamp{Wall: 200, Counter: 5, ReplicaID: "x"}, Timestamp{Wall: 200, Counter: 5, ReplicaID: "x"}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.a.Compare(tc.b)
			if (got > 0) != (tc.want > 0) || (got < 0) != (tc.want < 0) || (got == 0) != (tc.want == 0) {
				t.Fatalf("Compare = %d, want sign of %d", got, tc.want)
			}
		})
	}
}

func TestTwoReplicasNeverProduceEqualTimestamps(t *testing.T) {
	w := &fixedClock{t: at(1000)}
	a := New("replica-a", w.now)
	b := New("replica-b", w.now)

	ta := a.Send()
	tb := b.Send()

	if ta.Compare(tb) == 0 {
		t.Fatalf("two replicas produced equal timestamps: %v and %v", ta, tb)
	}
}

// Command cauce-demo is the two-device demonstration: two independent replicas, one real syncapi
// server, and a network that is cut in the middle.
//
// It exists because the merge tests prove the algebra and the simulator proves the transport, and
// neither is what a reader evaluating this project sees first. The demo is the smallest runnable,
// end-to-end proof that push, pull, cursor and tombstone work over real HTTP, and its output is
// recorded in the README as a transcript — which is why every timestamp comes from an explicit fake
// clock. time.Now would make that transcript differ on every machine and every run.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Ranta2025/cauce"
	"github.com/Ranta2025/cauce/hlc"
	"github.com/Ranta2025/cauce/syncapi"
)

const (
	// tenant is the single tenant every request is scoped to. A second tenant would only add noise:
	// tenant isolation is verified where the server is, not in the demo.
	tenant = "demo"

	entityType = "client"
	entityID   = "maria"

	// maxRounds bounds the reconnect loop. Two rounds reach quiescence here; the budget exists so a
	// broken sync fails with a message instead of looping forever.
	maxRounds = 8
)

var (
	// The two devices' wall clocks start apart on purpose: cheap phones drift and users change the
	// time zone, which is the reason the merge compares hybrid logical clocks instead of wall time.
	// B being behind is what makes the offline phone edit older than the delete it races.
	clockA = time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC)
	clockB = clockA.Add(-2 * time.Minute)
)

// errOffline is what a cut network looks like from inside a device: the request never leaves.
var errOffline = errors.New("network is down")

// offlineTransport refuses every request, which is how this demo cuts the network. Pointing the
// devices at an unreachable address would also work, but the failure would then depend on the host
// (refused, timed out, no route) and the recorded transcript has to be identical on every machine.
type offlineTransport struct{}

func (offlineTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errOffline
}

// stepClock is a fake wall clock: it starts at a fixed instant and advances one step per read, so
// the same demo run produces the same timestamps on every machine.
type stepClock struct {
	now  time.Time
	step time.Duration
}

func (c *stepClock) read() time.Time {
	t := c.now
	c.now = c.now.Add(c.step)
	return t
}

// device is one phone: its own materialised state, its own cursor into the shared log, and the
// operations the log has not acknowledged yet. Nothing is shared with the other device — the HTTP
// API is the only thing they have in common, which is the point of the demo.
type device struct {
	id     string
	state  *cauce.State
	clock  *hlc.Clock
	cursor int64
	// queue holds the operations the log has not acknowledged. An operation leaves it only after the
	// server stored it: offline, the queue is the only durability there is.
	queue []cauce.Op
	// written counts the operations this device authored, to keep op ids stable and readable.
	written int
	baseURL string
	client  *http.Client
}

func newDevice(id string, start time.Time, baseURL string) *device {
	fake := &stepClock{now: start, step: time.Second}
	return &device{
		id:      id,
		state:   cauce.NewState(),
		clock:   hlc.New(id, fake.read),
		baseURL: baseURL,
		client:  &http.Client{},
	}
}

// Pending returns how many operations this device still owes the log.
func (d *device) Pending() int { return len(d.queue) }

// connect is the network switch. Offline swaps the transport, so the device keeps calling the same
// real endpoints and the call fails on the way out.
func (d *device) connect(online bool) {
	if online {
		d.client.Transport = http.DefaultTransport
		return
	}
	d.client.Transport = offlineTransport{}
}

// write applies an operation to this device's own state first and then queues it. The user has to
// see their own edit while offline, so the local copy changes even though the log has not heard of
// it yet.
func (d *device) write(kind cauce.Kind, fields map[string]any) (cauce.Op, error) {
	d.written++
	op := cauce.Op{
		OpID:       fmt.Sprintf("%s-%d", d.id, d.written),
		ReplicaID:  d.id,
		Kind:       kind,
		EntityType: entityType,
		EntityID:   entityID,
		Fields:     fields,
		HLC:        d.clock.Send(),
	}
	if _, err := cauce.Apply(d.state, op); err != nil {
		return cauce.Op{}, fmt.Errorf("device %s could not apply its own operation: %w", d.id, err)
	}
	d.queue = append(d.queue, op)
	return op, nil
}

// sync is one round trip: push what is queued, then pull what was missed. Exactly one attempt per
// queued operation, so a failure leaves the queue intact and the next sync is the retry.
func (d *device) sync(ctx context.Context) (syncResult, error) {
	pushed, err := d.push(ctx)
	if err != nil {
		return syncResult{}, err
	}
	pulled, err := d.pull(ctx)
	if err != nil {
		return syncResult{}, err
	}
	return syncResult{pushed: pushed, pulled: pulled, cursor: d.cursor}, nil
}

type syncResult struct {
	pushed, pulled int
	cursor         int64
}

func (r syncResult) String() string {
	return fmt.Sprintf("pushed %d, pulled %d, cursor %d", r.pushed, r.pulled, r.cursor)
}

// pushRequest and pushResponse mirror the JSON in syncapi/doc.go. The types there are unexported,
// so the client declares the shape it expects instead of reaching into the server.
type pushRequest struct {
	ReplicaID string     `json:"replica_id"`
	Ops       []cauce.Op `json:"ops"`
}

type pushResponse struct {
	Accepted []struct {
		OpID string `json:"op_id"`
		Seq  int64  `json:"seq"`
	} `json:"accepted"`
	Rejected []struct {
		OpID   string `json:"op_id"`
		Reason string `json:"reason"`
		Detail string `json:"detail"`
	} `json:"rejected"`
}

type pullResponse struct {
	Ops    []cauce.StoredOp `json:"ops"`
	Cursor int64            `json:"cursor"`
}

// push sends the queue to the real endpoint. An operation leaves the queue only once the log has it,
// which is what makes an interrupted push safe to retry.
func (d *device) push(ctx context.Context) (int, error) {
	if len(d.queue) == 0 {
		return 0, nil
	}
	payload, err := json.Marshal(pushRequest{ReplicaID: d.id, Ops: d.queue})
	if err != nil {
		return 0, fmt.Errorf("device %s could not encode its batch: %w", d.id, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.baseURL+"/v1/sync/push", bytes.NewReader(payload))
	if err != nil {
		return 0, fmt.Errorf("device %s could not build the push request: %w", d.id, err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := d.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	var answer pushResponse
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		return 0, fmt.Errorf("device %s could not read the push answer: %w", d.id, err)
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("device %s: push answered %d", d.id, resp.StatusCode)
	}
	if len(answer.Rejected) != 0 {
		// One rejected operation means the demo itself is malformed; retrying would hide that.
		return 0, fmt.Errorf("device %s: the server rejected %s: %s", d.id, answer.Rejected[0].OpID, answer.Rejected[0].Reason)
	}

	acknowledged := make(map[string]struct{}, len(answer.Accepted))
	for _, accepted := range answer.Accepted {
		acknowledged[accepted.OpID] = struct{}{}
	}
	queued := len(d.queue)
	remaining := make([]cauce.Op, 0, queued)
	for _, op := range d.queue {
		if _, ok := acknowledged[op.OpID]; !ok {
			remaining = append(remaining, op)
		}
	}
	d.queue = remaining
	if len(remaining) != 0 {
		return 0, fmt.Errorf("device %s: %d operations were neither accepted nor rejected", d.id, len(remaining))
	}
	return queued, nil
}

// pull reads everything after the cursor, page by page, and applies it. The cursor is where to
// continue, so a page cut short costs another round trip and never a lost operation.
func (d *device) pull(ctx context.Context) (int, error) {
	pulled := 0
	for {
		since := d.cursor
		url := fmt.Sprintf("%s/v1/sync/pull?since=%d", d.baseURL, since)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return pulled, fmt.Errorf("device %s could not build the pull request: %w", d.id, err)
		}

		resp, err := d.client.Do(req)
		if err != nil {
			return pulled, err
		}
		var answer pullResponse
		decodeErr := json.NewDecoder(resp.Body).Decode(&answer)
		// A read-only body's close error says nothing about the data, and the decode above is the one
		// that can be wrong.
		_ = resp.Body.Close()
		if decodeErr != nil {
			return pulled, fmt.Errorf("device %s could not read the pull answer: %w", d.id, decodeErr)
		}
		if resp.StatusCode != http.StatusOK {
			return pulled, fmt.Errorf("device %s: pull answered %d", d.id, resp.StatusCode)
		}

		for _, stored := range answer.Ops {
			if _, err := cauce.Apply(d.state, stored.Op); err != nil {
				return pulled, fmt.Errorf("device %s could not apply %s: %w", d.id, stored.OpID, err)
			}
			// Observing a timestamp moves this clock past it, so the next local edit is stamped
			// after everything this device has seen rather than after its own skewed wall clock.
			d.clock.Receive(stored.HLC)
			pulled++
		}

		if len(answer.Ops) == 0 {
			// An empty page leaves the cursor where it was: that is where this replica stops.
			if answer.Cursor != since {
				return pulled, fmt.Errorf("device %s: an empty page moved the cursor from %d to %d", d.id, since, answer.Cursor)
			}
			return pulled, nil
		}
		if answer.Cursor <= since {
			return pulled, fmt.Errorf("device %s: the cursor did not advance past %d", d.id, since)
		}
		d.cursor = answer.Cursor
	}
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "cauce-demo: "+err.Error())
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()

	// A real handler over a real log, served by a real HTTP server. The devices below only know a
	// base URL, so everything they learn travels through the endpoints a phone app would call.
	log := cauce.NewMemoryLog()
	server := httptest.NewServer(syncapi.New(log, func(*http.Request) (string, error) {
		return tenant, nil
	}))
	defer server.Close()

	a := newDevice("A", clockA, server.URL)
	b := newDevice("B", clockB, server.URL)

	fmt.Println("Cauce demo: two devices, one shared log, and the network cut in between.")
	fmt.Println()
	fact("setup", "server", `syncapi over cauce.MemoryLog, one tenant "demo", real HTTP`)
	fact("setup", "device A", "replica \"A\", wall clock 12:00:00 UTC")
	fact("setup", "device B", "replica \"B\", wall clock 11:58:00 UTC, two minutes behind A")
	fact("setup", "clock", "hybrid logical clock, shown as wall+counter+replica: 12:00:00.000+1 B")

	if err := phaseCreate(ctx, a, b); err != nil {
		return err
	}
	if err := phaseOffline(ctx, a, b); err != nil {
		return err
	}
	if err := phaseReconnect(ctx, log, a, b); err != nil {
		return err
	}
	phaseReport(a)
	if err := verify(a, b); err != nil {
		return err
	}
	closing()
	return nil
}

// phaseCreate is the happy path: one device writes, both sync, both agree. It also gives the offline
// phase something to disagree about.
func phaseCreate(ctx context.Context, a, b *device) error {
	section("[1] online: A creates the client, then both devices sync")

	op, err := a.write(cauce.KindCreate, map[string]any{
		"name":  "María",
		"phone": "555-0100",
	})
	if err != nil {
		return err
	}
	fact("A", "write", opText(op))

	for _, d := range []*device{a, b} {
		res, err := d.sync(ctx)
		if err != nil {
			return fmt.Errorf("device %s, online sync: %w", d.id, err)
		}
		fact(d.id, "sync", res.String())
	}

	fact("A", "state", describe(a.state))
	fact("B", "state", describe(b.state))
	if a.state.Digest() != b.state.Digest() {
		fact("both", "differ", "the state digests do not match")
		return fmt.Errorf("the devices diverged after the first sync: A %s, B %s", a.state.Digest(), b.state.Digest())
	}
	fact("both", "agree", "state digest "+shortDigest(a.state)+" is identical on A and B")
	return nil
}

// phaseOffline cuts the link and lets each device edit its own copy. None of it reaches the log: the
// operations sit in the queues, which is the state every offline-first app has to survive.
func phaseOffline(ctx context.Context, a, b *device) error {
	section("[2] offline: the link is cut and both devices keep editing")

	a.connect(false)
	b.connect(false)
	fact("link", "cut", "every request fails in the transport, so nothing reaches the log")

	op, err := a.write(cauce.KindDelete, nil)
	if err != nil {
		return err
	}
	fact("A", "write", opText(op))

	op, err = b.write(cauce.KindSet, map[string]any{"phone": "555-0199"})
	if err != nil {
		return err
	}
	fact("B", "write", opText(op))

	for _, d := range []*device{a, b} {
		if _, err := d.sync(ctx); !errors.Is(err, errOffline) {
			return fmt.Errorf("device %s: with the link cut the sync must fail with errOffline, got %v", d.id, err)
		}
		fact(d.id, "sync", pendingText(d.Pending()))
	}

	fact("A", "state", describe(a.state))
	fact("B", "state", describe(b.state))
	// The disagreement is the situation, not a failure: each device applied its own edit to its own
	// copy and has not seen the other's.
	fact("both", "differ", "A believes the client is deleted, B believes she still exists")
	return nil
}

// phaseReconnect restores the link and syncs both devices round after round until nothing is
// pending and every cursor has reached the end of the log.
func phaseReconnect(ctx context.Context, log *cauce.MemoryLog, a, b *device) error {
	section("[3] online again: sync both devices until nothing is pending")
	a.connect(true)
	b.connect(true)

	for round := 1; round <= maxRounds; round++ {
		for _, d := range []*device{a, b} {
			res, err := d.sync(ctx)
			if err != nil {
				return fmt.Errorf("device %s, round %d: %w", d.id, round, err)
			}
			fact(fmt.Sprintf("round %d", round), d.id, res.String())
		}

		// The tenant cursor is read from the log, not from the push response's head: head is
		// informational and a client must never use it as the next since. The demo is the harness
		// watching from the side, so it may ask the log where it actually ends.
		head, err := log.Cursor(ctx, tenant)
		if err != nil {
			return fmt.Errorf("read the log cursor: %w", err)
		}
		if !quiescent(head, a, b) {
			continue
		}

		fact("both", "idle", fmt.Sprintf("no pending operations, both cursors = the log cursor %d", head))
		fact("A", "state", describe(a.state))
		fact("B", "state", describe(b.state))
		if a.state.Digest() == b.state.Digest() {
			fact("both", "agree", "state digest "+shortDigest(a.state)+" is identical on A and B")
		} else {
			fact("both", "differ", "A is "+shortDigest(a.state)+", B is "+shortDigest(b.state))
		}
		return nil
	}
	return fmt.Errorf("the devices did not reconcile within %d rounds", maxRounds)
}

// phaseReport prints the conflict report: the writes that lost, kept in the log instead of dropped.
func phaseReport(a *device) {
	section("[4] conflict report: the work that lost")

	conflicts := a.state.Conflicts(entityType, entityID)
	for _, conflict := range conflicts {
		fact("A", "conflict", fmt.Sprintf("%s/%s  field=%s  reason=%s", entityType, entityID, conflict.Field, conflict.Reason))
		fact("A", "timestamps", fmt.Sprintf("lost %s  to %s", stamp(conflict.Lost), stamp(conflict.To)))
	}
}

// verify decides the exit code. Everything printed above is a claim; this is where the claims the
// transcript makes are checked instead of assumed.
func verify(a, b *device) error {
	if a.state.Digest() != b.state.Digest() {
		return fmt.Errorf("the devices did not converge: A %s, B %s", a.state.Digest(), b.state.Digest())
	}
	entity, ok := a.state.Entity(entityType, entityID)
	if !ok {
		return fmt.Errorf("%s/%s is missing from the final state", entityType, entityID)
	}
	if !entity.Deleted {
		return fmt.Errorf("the tombstone did not survive: %s/%s is not deleted", entityType, entityID)
	}
	conflicts := a.state.Conflicts(entityType, entityID)
	if len(conflicts) != 1 || conflicts[0].Field != "phone" || conflicts[0].Reason != cauce.ReasonSupersededByDelete {
		return fmt.Errorf("expected exactly the phone edit reported as %s, got %v", cauce.ReasonSupersededByDelete, conflicts)
	}
	return nil
}

func closing() {
	fmt.Println()
	fmt.Println("Both devices now hold exactly the same state. B's phone edit was not discarded: it is still")
	fmt.Println("in the log and reported above as the edit that lost, because A's delete carries the newer")
	fmt.Println("timestamp — B's clock runs behind, and the merge compares clocks, never the order the edits")
	fmt.Println("arrived in. That is the point: devices disagree while offline, reconnect in any order, and")
	fmt.Println("still end up with one shared version of the truth, without losing anyone's work.")
}

// quiescent reports whether every device has an empty queue and has pulled the whole log. It is the
// termination condition of the reconnect loop.
func quiescent(head int64, devices ...*device) bool {
	for _, d := range devices {
		if d.Pending() != 0 || d.cursor != head {
			return false
		}
	}
	return true
}

// fact prints one line: who observed what. Three aligned columns keep the transcript scannable
// without a table in the README.
func fact(scope, action, detail string) {
	fmt.Printf("%-9s %-11s %s\n", scope, action, detail)
}

// section separates the beats of the story: online, offline, reconnect, report.
func section(title string) {
	fmt.Printf("\n%s\n\n", title)
}

// pendingText is what a device says about an operation the log has not acknowledged.
func pendingText(n int) string {
	if n == 1 {
		return "unreachable, 1 operation still queued"
	}
	return fmt.Sprintf("unreachable, %d operations still queued", n)
}

// opText renders an operation the way the device authored it.
func opText(op cauce.Op) string {
	text := string(op.Kind) + " " + op.EntityType + "/" + op.EntityID
	if fields := fieldText(op.Fields); fields != "" {
		text += "  " + fields
	}
	return text + "  hlc " + stamp(op.HLC)
}

// describe renders one entity as a line an outside reader can follow: its fields in a stable order
// and whether the row is deleted.
func describe(state *cauce.State) string {
	entity, ok := state.Entity(entityType, entityID)
	if !ok {
		return entityType + "/" + entityID + "  (unknown)"
	}
	values := make(map[string]any, len(entity.Fields))
	for name, field := range entity.Fields {
		values[name] = field.Value
	}
	text := entityType + "/" + entityID
	if fields := fieldText(values); fields != "" {
		text += "  " + fields
	}
	return text + fmt.Sprintf("  deleted=%t", entity.Deleted)
}

// fieldText renders field values sorted by name, so the transcript never depends on map order.
func fieldText(fields map[string]any) string {
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		value := fields[name]
		if text, ok := value.(string); ok {
			parts = append(parts, name+"="+strconv.Quote(text))
			continue
		}
		parts = append(parts, fmt.Sprintf("%s=%v", name, value))
	}
	return strings.Join(parts, " ")
}

// stamp renders a hybrid logical clock so a reader can compare two writes at a glance: the wall time
// in UTC, the logical counter, and the replica whose id breaks exact ties.
func stamp(ts hlc.Timestamp) string {
	return fmt.Sprintf("%s+%d %s", time.UnixMilli(ts.Wall).UTC().Format("15:04:05.000"), ts.Counter, ts.ReplicaID)
}

// shortDigest keeps the compared hash visible without filling the line; the full value is what the
// demo actually compares.
func shortDigest(state *cauce.State) string {
	return state.Digest()[:12]
}

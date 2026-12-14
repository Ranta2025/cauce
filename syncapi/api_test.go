package syncapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Ranta2025/cauce"
	"github.com/Ranta2025/cauce/hlc"
)

// headerTenant stands in for the host app's session: the API must learn the tenant from the
// TenantFunc and from nowhere else, so a test can prove that by changing only the header.
const headerTenant = "X-Test-Tenant"

// resolveTenant is the TenantFunc a host app would wire in.
func resolveTenant(r *http.Request) (string, error) {
	tenant := r.Header.Get(headerTenant)
	if tenant == "" {
		return "", errors.New("syncapi_test: no tenant in session")
	}
	return tenant, nil
}

// testOp builds a valid operation for a named replica. The wall clock is explicit because the API
// must not be sensitive to when the test runs.
func testOp(opID, replica string, wall int64) cauce.Op {
	return cauce.Op{
		OpID:       opID,
		ReplicaID:  replica,
		Kind:       cauce.KindSet,
		EntityType: "client",
		EntityID:   "c-1",
		Fields:     map[string]any{"phone": "555-1234"},
		HLC:        hlc.Timestamp{Wall: wall, ReplicaID: replica},
	}
}

// api drives the handler in-process: a real socket would add a port and a race to every assertion
// without exercising anything the handler does.
type api struct {
	t      *testing.T
	h      http.Handler
	tenant string
}

func newAPI(t *testing.T, tenant string) *api {
	t.Helper()
	return &api{t: t, h: New(cauce.NewMemoryLog(), resolveTenant), tenant: tenant}
}

// do sends one request as a tenant and returns the raw response.
func (a *api) do(method, target, body string) *httptest.ResponseRecorder {
	a.t.Helper()
	return serve(a.t, a.h, method, target, body, a.tenant)
}

func serve(t *testing.T, h http.Handler, method, target, body, tenant string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if tenant != "" {
		req.Header.Set(headerTenant, tenant)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// push sends a batch and decodes the accepted/rejected answer. It fails on any status but 200, so
// tests about the batch semantics state only the batch.
func (a *api) push(replica string, ops ...cauce.Op) pushResponse {
	a.t.Helper()
	raw, err := json.Marshal(pushRequest{ReplicaID: replica, Ops: ops})
	if err != nil {
		a.t.Fatalf("marshal push request: %v", err)
	}
	rec := a.do(http.MethodPost, pushPath, string(raw))
	if rec.Code != http.StatusOK {
		a.t.Fatalf("push = %d, body %s", rec.Code, rec.Body)
	}
	return decode[pushResponse](a.t, rec)
}

// pull reads a page. query carries the URL parameters only, including the leading "?".
func (a *api) pull(query string) pullResponse {
	a.t.Helper()
	rec := a.do(http.MethodGet, pullPath+query, "")
	if rec.Code != http.StatusOK {
		a.t.Fatalf("pull %q = %d, body %s", query, rec.Code, rec.Body)
	}
	return decode[pullResponse](a.t, rec)
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return out
}

func opIDs(ops []cauce.StoredOp) []string {
	out := make([]string, len(ops))
	for i, op := range ops {
		out[i] = op.OpID
	}
	return out
}

// expectIDs fails unless got is exactly want, in order: an order-sensitive protocol cannot be
// checked by set membership.
func expectIDs(t *testing.T, got []cauce.StoredOp, want ...string) {
	t.Helper()
	if ids := opIDs(got); strings.Join(ids, ",") != strings.Join(want, ",") {
		t.Fatalf("ops = %v, want %v", ids, want)
	}
}

func TestPushThenPullReturnsTheOperationsInSequenceOrder(t *testing.T) {
	a := newAPI(t, "salon-1")

	pushed := a.push("replica-a", testOp("op-1", "replica-a", 1000), testOp("op-2", "replica-a", 1001), testOp("op-3", "replica-a", 1002))

	wantAccepted := []acceptedOp{{OpID: "op-1", Seq: 1}, {OpID: "op-2", Seq: 2}, {OpID: "op-3", Seq: 3}}
	if fmt.Sprint(pushed.Accepted) != fmt.Sprint(wantAccepted) {
		t.Fatalf("accepted = %v, want %v", pushed.Accepted, wantAccepted)
	}
	if len(pushed.Rejected) != 0 {
		t.Fatalf("rejected = %v, want none", pushed.Rejected)
	}
	if pushed.Head != 3 {
		t.Fatalf("push head = %d, want 3", pushed.Head)
	}

	pulled := a.pull("")
	expectIDs(t, pulled.Ops, "op-1", "op-2", "op-3")
	if pulled.Cursor != 3 {
		t.Fatalf("pull cursor = %d, want 3", pulled.Cursor)
	}
	if pulled.Ops[1].Seq != 2 {
		t.Fatalf("pulled op-2 at seq %d, want 2", pulled.Ops[1].Seq)
	}
}

func TestPullAfterACursorReturnsOnlyNewerOperations(t *testing.T) {
	a := newAPI(t, "salon-1")
	a.push("replica-a", testOp("op-1", "replica-a", 1000), testOp("op-2", "replica-a", 1001), testOp("op-3", "replica-a", 1002))

	pulled := a.pull("?since=2")
	expectIDs(t, pulled.Ops, "op-3")
	if pulled.Cursor != 3 {
		t.Fatalf("cursor = %d, want the tenant head 3", pulled.Cursor)
	}

	caughtUp := a.pull("?since=3")
	expectIDs(t, caughtUp.Ops)
	if caughtUp.Cursor != 3 {
		t.Fatalf("cursor at head = %d, want 3", caughtUp.Cursor)
	}
}

func TestRePushingTheSameBatchReturnsTheSameSequencesAndStoresNothingNew(t *testing.T) {
	a := newAPI(t, "salon-1")
	batch := []cauce.Op{testOp("op-1", "replica-a", 1000), testOp("op-2", "replica-a", 1001), testOp("op-3", "replica-a", 1002)}

	first := a.push("replica-a", batch...)
	second := a.push("replica-a", batch...)

	if fmt.Sprint(first.Accepted) != fmt.Sprint(second.Accepted) {
		t.Fatalf("retry accepted %v, want the original %v", second.Accepted, first.Accepted)
	}
	if len(second.Rejected) != 0 {
		t.Fatalf("a retry must not be an error: rejected = %v", second.Rejected)
	}
	if second.Head != first.Head {
		t.Fatalf("retry head = %d, want %d", second.Head, first.Head)
	}
	expectIDs(t, a.pull("").Ops, "op-1", "op-2", "op-3")
}

func TestPushAcceptsTheValidOperationAndRejectsTheInvalidOne(t *testing.T) {
	a := newAPI(t, "salon-1")
	valid := testOp("op-1", "replica-a", 1000)
	invalid := testOp("op-2", "replica-a", 1001)
	invalid.EntityID = ""

	pushed := a.push("replica-a", valid, invalid)

	if fmt.Sprint(pushed.Accepted) != fmt.Sprint([]acceptedOp{{OpID: "op-1", Seq: 1}}) {
		t.Fatalf("accepted = %v, want op-1 at seq 1", pushed.Accepted)
	}
	if len(pushed.Rejected) != 1 {
		t.Fatalf("rejected = %v, want one entry", pushed.Rejected)
	}
	rejected := pushed.Rejected[0]
	if rejected.OpID != "op-2" || rejected.Reason != "invalid_operation" {
		t.Fatalf("rejected = %+v, want op-2 with reason invalid_operation", rejected)
	}
	if rejected.Detail == "" {
		t.Fatal("a rejection must say what was wrong with the operation")
	}
	if pushed.Head != 1 {
		t.Fatalf("head = %d, want 1: the rejected operation consumed no sequence", pushed.Head)
	}
	expectIDs(t, a.pull("").Ops, "op-1")
}

func TestPushRejectsAnOperationFromAnotherReplica(t *testing.T) {
	a := newAPI(t, "salon-1")

	pushed := a.push("replica-a", testOp("op-1", "replica-b", 1000))

	if pushed.Accepted == nil || len(pushed.Accepted) != 0 {
		t.Fatalf("accepted = %v, want an empty list, not null", pushed.Accepted)
	}
	if len(pushed.Rejected) != 1 {
		t.Fatalf("rejected = %v, want one entry", pushed.Rejected)
	}
	if reject := pushed.Rejected[0]; reject.OpID != "op-1" || reject.Reason != "replica_mismatch" {
		t.Fatalf("rejected = %+v, want op-1 with reason replica_mismatch", reject)
	}
	if pushed.Head != 0 {
		t.Fatalf("head = %d, want 0", pushed.Head)
	}
	expectIDs(t, a.pull("").Ops)
}

func TestTenantsNeverSeeEachOthersOperations(t *testing.T) {
	// One log, two handlers: a tenant leak would have to cross this boundary to be caught here, so
	// the isolation claim is about the handler's scoping, not about separate stores.
	log := cauce.NewMemoryLog()
	mine := &api{t: t, h: New(log, resolveTenant), tenant: "salon-1"}
	theirs := &api{t: t, h: New(log, resolveTenant), tenant: "salon-2"}

	mine.push("replica-a", testOp("op-1", "replica-a", 1000))
	theirs.push("replica-a", testOp("op-2", "replica-a", 1001))

	expectIDs(t, mine.pull("").Ops, "op-1")
	expectIDs(t, theirs.pull("").Ops, "op-2")

	// A body cannot name its own tenant: the tenant arrives from the session, so this payload has
	// no effect on where the operation lands.
	smuggled := `{"tenant_id":"salon-2","replica_id":"replica-a","ops":[{"op_id":"op-3","replica_id":"replica-a","kind":"set","entity_type":"client","entity_id":"c-1","fields":{"phone":"1"},"hlc":{"wall":1002,"counter":0,"replica_id":"replica-a"}}]}`
	if rec := mine.do(http.MethodPost, pushPath, smuggled); rec.Code != http.StatusOK {
		t.Fatalf("push with a smuggled tenant = %d, body %s", rec.Code, rec.Body)
	}
	expectIDs(t, mine.pull("").Ops, "op-1", "op-3")
	expectIDs(t, theirs.pull("").Ops, "op-2")
}

// spyLog counts the calls that reach the log, so "nothing reaches the log" can be asserted instead
// of assumed.
type spyLog struct {
	*cauce.MemoryLog
	appends int
	reads   int
}

func (s *spyLog) Append(ctx context.Context, tenant string, op cauce.Op) (cauce.StoredOp, bool, error) {
	s.appends++
	return s.MemoryLog.Append(ctx, tenant, op)
}

func (s *spyLog) Since(ctx context.Context, tenant string, after int64, limit int) ([]cauce.StoredOp, error) {
	s.reads++
	return s.MemoryLog.Since(ctx, tenant, after, limit)
}

func (s *spyLog) Cursor(ctx context.Context, tenant string) (int64, error) {
	s.reads++
	return s.MemoryLog.Cursor(ctx, tenant)
}

func TestTenantFailureIs401AndNeverTouchesTheLog(t *testing.T) {
	log := &spyLog{MemoryLog: cauce.NewMemoryLog()}
	h := New(log, func(*http.Request) (string, error) { return "", errors.New("no session") })

	body, err := json.Marshal(pushRequest{ReplicaID: "replica-a", Ops: []cauce.Op{testOp("op-1", "replica-a", 1000)}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	for _, req := range []struct{ method, target, body string }{
		{http.MethodPost, pushPath, string(body)},
		{http.MethodGet, pullPath, ""},
	} {
		rec := serve(t, h, req.method, req.target, req.body, "salon-1")
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s = %d, want 401", req.method, req.target, rec.Code)
		}
		envelope := decode[errorEnvelope](t, rec)
		if envelope.Error.Code != "unauthorized" || envelope.Error.Message == "" {
			t.Fatalf("error envelope = %+v, want a code and a message", envelope.Error)
		}
	}

	if log.appends != 0 || log.reads != 0 {
		t.Fatalf("log touched by a refused request: %d appends, %d reads", log.appends, log.reads)
	}
}

func TestEmptyTenantIsRefusedLikeAFailedLogin(t *testing.T) {
	h := New(cauce.NewMemoryLog(), func(*http.Request) (string, error) { return "", nil })

	if rec := serve(t, h, http.MethodGet, pullPath, "", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("pull with an empty tenant = %d, want 401", rec.Code)
	}
}

func TestWrongMethodOrPathIsAnsweredInJSON(t *testing.T) {
	a := newAPI(t, "salon-1")
	a.push("replica-a", testOp("op-1", "replica-a", 1000))

	cases := []struct {
		method, target string
		status         int
		code           string
		allow          string
	}{
		{http.MethodGet, pushPath, http.StatusMethodNotAllowed, "method_not_allowed", http.MethodPost},
		{http.MethodDelete, pushPath, http.StatusMethodNotAllowed, "method_not_allowed", http.MethodPost},
		{http.MethodPost, pullPath, http.StatusMethodNotAllowed, "method_not_allowed", http.MethodGet},
		{http.MethodGet, "/v1/sync", http.StatusNotFound, "not_found", ""},
		{http.MethodGet, "/v1/sync/pull/extra", http.StatusNotFound, "not_found", ""},
		{http.MethodGet, "/", http.StatusNotFound, "not_found", ""},
	}
	for _, c := range cases {
		rec := a.do(c.method, c.target, "")
		if rec.Code != c.status {
			t.Fatalf("%s %s = %d, want %d", c.method, c.target, rec.Code, c.status)
		}
		if allow := rec.Header().Get("Allow"); allow != c.allow {
			t.Fatalf("%s %s Allow = %q, want %q", c.method, c.target, allow, c.allow)
		}
		envelope := decode[errorEnvelope](t, rec)
		if envelope.Error.Code != c.code || envelope.Error.Message == "" {
			t.Fatalf("%s %s envelope = %+v, want code %q and a message", c.method, c.target, envelope.Error, c.code)
		}
	}
}

func TestPullDefaultsTo100AndClampsAboveTheCap(t *testing.T) {
	a := newAPI(t, "salon-1")
	ops := make([]cauce.Op, 600)
	for i := range ops {
		ops[i] = testOp(fmt.Sprintf("op-%d", i+1), "replica-a", int64(1000+i))
	}
	a.push("replica-a", ops...)

	page := a.pull("")
	if len(page.Ops) != 100 {
		t.Fatalf("default page = %d operations, want 100", len(page.Ops))
	}
	if page.Ops[0].Seq != 1 || page.Ops[len(page.Ops)-1].Seq != 100 {
		t.Fatalf("default page spans seq %d..%d, want 1..100", page.Ops[0].Seq, page.Ops[len(page.Ops)-1].Seq)
	}
	if page.Cursor != 100 {
		t.Fatalf("cursor = %d, want 100: the last sequence this page carried", page.Cursor)
	}

	// Above the cap the limit is clamped, not rejected: the client still makes progress.
	clamped := a.pull("?limit=100000")
	if len(clamped.Ops) != 500 {
		t.Fatalf("clamped page = %d operations, want 500", len(clamped.Ops))
	}
	if clamped.Cursor != 500 {
		t.Fatalf("clamped cursor = %d, want 500: a cut page must not skip the rest", clamped.Cursor)
	}

	last := a.pull("?since=599&limit=50")
	expectIDs(t, last.Ops, "op-600")
	if last.Cursor != 600 {
		t.Fatalf("cursor = %d, want 600", last.Cursor)
	}
}

func TestPullRejectsMalformedParameters(t *testing.T) {
	a := newAPI(t, "salon-1")
	a.push("replica-a", testOp("op-1", "replica-a", 1000))

	for _, query := range []string{"?since=-1", "?since=abc", "?since=1.5", "?limit=0", "?limit=-5", "?limit=abc"} {
		rec := a.do(http.MethodGet, pullPath+query, "")
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("pull %s = %d, want 400", query, rec.Code)
		}
		if envelope := decode[errorEnvelope](t, rec); envelope.Error.Code != "bad_request" || envelope.Error.Message == "" {
			t.Fatalf("pull %s envelope = %+v, want bad_request and a message", query, envelope.Error)
		}
	}
}

func TestPushRejectsAMalformedBody(t *testing.T) {
	a := newAPI(t, "salon-1")

	for _, body := range []string{`{"replica_id":`, `{"replica_id":5}`, `[]`} {
		rec := a.do(http.MethodPost, pushPath, body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("push %q = %d, want 400", body, rec.Code)
		}
		if envelope := decode[errorEnvelope](t, rec); envelope.Error.Code != "bad_request" {
			t.Fatalf("push %q envelope = %+v, want bad_request", body, envelope.Error)
		}
	}
}

func TestPullFromAnEmptyTenantReturnsAnEmptyList(t *testing.T) {
	a := newAPI(t, "salon-1")

	pulled := a.pull("")
	if pulled.Ops == nil {
		t.Fatal("ops = null, want []: a client decoding an array must not see null")
	}
	if len(pulled.Ops) != 0 || pulled.Cursor != 0 {
		t.Fatalf("empty tenant pull = %+v, want no ops and cursor 0", pulled)
	}
}

// TestACutPageNeverSkipsOperations is the regression this protocol lives or dies by: a replica that
// follows the cursor must see every operation, even when the server had to cut the page short. When
// the cursor was the tenant head, a clamped page handed back a cursor past everything it did not
// send, and the replica silently lost those operations for good.
func TestACutPageNeverSkipsOperations(t *testing.T) {
	a := newAPI(t, "salon-1")
	ops := make([]cauce.Op, 600)
	for i := range ops {
		ops[i] = testOp(fmt.Sprintf("op-%d", i+1), "replica-a", int64(1000+i))
	}
	a.push("replica-a", ops...)

	seen := make(map[string]struct{}, len(ops))
	since := int64(0)
	for round := 0; round < 10; round++ {
		page := a.pull(fmt.Sprintf("?since=%d&limit=200", since))
		for _, op := range page.Ops {
			seen[op.OpID] = struct{}{}
		}
		if page.Cursor < since {
			t.Fatalf("cursor went backwards: %d after %d", page.Cursor, since)
		}
		if page.Cursor == since {
			break // caught up
		}
		since = page.Cursor
	}

	if len(seen) != len(ops) {
		t.Fatalf("a replica following the cursor saw %d operations, want %d", len(seen), len(ops))
	}
	for _, op := range ops {
		if _, ok := seen[op.OpID]; !ok {
			t.Fatalf("operation %s was skipped by the cursor", op.OpID)
		}
	}
}

// TestHandlersCanBeMountedAtAnyPath is the adoption path: a host with its own URL shape (here
// /api/v1/salons/:id/sync/push) mounts the two handlers itself and keeps its own routing,
// middleware and tenant rule. The default ServeHTTP paths are a convenience, not the contract.
func TestHandlersCanBeMountedAtAnyPath(t *testing.T) {
	log := cauce.NewMemoryLog()
	h := New(log, func(*http.Request) (string, error) { return "salon-1", nil })

	mux := http.NewServeMux()
	mux.Handle("POST /api/v1/salons/s1/sync/push", h.Push())
	mux.Handle("GET /api/v1/salons/s1/sync/pull", h.Pull())
	server := httptest.NewServer(mux)
	defer server.Close()

	pushBody, err := json.Marshal(pushRequest{ReplicaID: "replica-a", Ops: []cauce.Op{testOp("op-1", "replica-a", 1000)}})
	if err != nil {
		t.Fatalf("marshal push body: %v", err)
	}
	resp, err := http.Post(server.URL+"/api/v1/salons/s1/sync/push", "application/json", bytes.NewReader(pushBody))
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("push status = %d, want 200", resp.StatusCode)
	}
	var pushed pushResponse
	if err := json.NewDecoder(resp.Body).Decode(&pushed); err != nil {
		t.Fatalf("decode push: %v", err)
	}
	if len(pushed.Accepted) != 1 || pushed.Accepted[0].Seq != 1 {
		t.Fatalf("accepted = %v, want one operation at seq 1", pushed.Accepted)
	}

	pullResp, err := http.Get(server.URL + "/api/v1/salons/s1/sync/pull?since=0")
	if err != nil {
		t.Fatalf("pull: %v", err)
	}
	defer func() { _ = pullResp.Body.Close() }()
	var pulled pullResponse
	if err := json.NewDecoder(pullResp.Body).Decode(&pulled); err != nil {
		t.Fatalf("decode pull: %v", err)
	}
	if len(pulled.Ops) != 1 {
		t.Fatalf("pulled %d operations, want 1", len(pulled.Ops))
	}
}

// batchFake recuerda lo que el handler le entregó para aplicar.
type batchFake struct {
	calls []int
	fail  error
}

func (b *batchFake) ApplyOps(_ context.Context, _ string, ops []cauce.Op) error {
	b.calls = append(b.calls, len(ops))
	return b.fail
}

func pushServer(t *testing.T, log cauce.Log, applier BatchApplier) *httptest.Server {
	t.Helper()
	h := New(log, func(*http.Request) (string, error) { return "salon-1", nil }, WithApplier(applier))
	mux := http.NewServeMux()
	mux.Handle("POST /push", h.Push())
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

func postOps(t *testing.T, server *httptest.Server, ops ...cauce.Op) *http.Response {
	t.Helper()
	body, err := json.Marshal(pushRequest{ReplicaID: "replica-a", Ops: ops})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	resp, err := http.Post(server.URL+"/push", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

// TestPushHandsOnlyNewOperationsToTheApplier is what makes applying incremental: a
// retry of a batch the log already has must not rewrite the host's rows again.
func TestPushHandsOnlyNewOperationsToTheApplier(t *testing.T) {
	applier := &batchFake{}
	server := pushServer(t, cauce.NewMemoryLog(), applier)
	op := testOp("op-1", "replica-a", 1000)

	if resp := postOps(t, server, op); resp.StatusCode != http.StatusOK {
		t.Fatalf("primer push = %d, quiere 200", resp.StatusCode)
	}
	if len(applier.calls) != 1 || applier.calls[0] != 1 {
		t.Fatalf("aplicó %v, quiere una llamada con una operación", applier.calls)
	}

	if resp := postOps(t, server, op); resp.StatusCode != http.StatusOK {
		t.Fatalf("reintento = %d, quiere 200", resp.StatusCode)
	}
	if len(applier.calls) != 1 {
		t.Fatalf("el reintento volvió a aplicar: %v", applier.calls)
	}
}

// TestPushFailsWhenTheHostCannotApply: las operaciones quedan en el log, pero el push
// no puede contestar éxito si las tablas del salón no se escribieron. El reintento es
// seguro porque la idempotencia es por op_id.
func TestPushFailsWhenTheHostCannotApply(t *testing.T) {
	applier := &batchFake{fail: errors.New("no se pudo escribir")}
	server := pushServer(t, cauce.NewMemoryLog(), applier)

	if resp := postOps(t, server, testOp("op-1", "replica-a", 1000)); resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("push con applier roto = %d, quiere 500", resp.StatusCode)
	}
}

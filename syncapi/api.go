package syncapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/Ranta2025/cauce"
)

const (
	pushPath = "/v1/sync/push"
	pullPath = "/v1/sync/pull"

	// defaultPullLimit is what a replica that asks for no page size gets. It is large enough that a
	// normal backlog syncs in one round trip and small enough that a first sync does not stall on a
	// metered link.
	defaultPullLimit = 100
	// maxPullLimit bounds one response. A limit above it is clamped, not rejected: the cursor is
	// what tells the client what it already has, so progress does not depend on the page size.
	maxPullLimit = 500

	// reasonReplicaMismatch rejects an operation that claims another replica than the batch.
	reasonReplicaMismatch = "replica_mismatch"
	// reasonInvalidOperation rejects an operation this version cannot apply.
	reasonInvalidOperation = "invalid_operation"

	codeUnauthorized     = "unauthorized"
	codeBadRequest       = "bad_request"
	codeNotFound         = "not_found"
	codeMethodNotAllowed = "method_not_allowed"
	codeInternal         = "internal"
)

// TenantFunc tells the API which tenant a request belongs to, or refuses the request.
//
// The host app authenticates with what it already has — session, bearer token, mTLS — and returns
// the tenant it resolved. The tenant is deliberately not part of the wire format: if a caller could
// name its own tenant, tenant isolation would be a header anyone can change.
type TenantFunc func(*http.Request) (string, error)

// errNoTenantFunc is what a handler with no authentication installed answers for every request.
var errNoTenantFunc = errors.New("syncapi: no tenant resolution configured")

// New returns the sync handler over log. The handler owns no state: the log is the authority, so two
// handlers over the same log serve the same tenant consistently.
//
// The returned value is both an http.Handler serving the default paths and a pair of handlers a host
// can mount wherever its own routing puts them (see Push and Pull).
func New(log cauce.Log, tenant TenantFunc, opts ...Option) *Handler {
	if tenant == nil {
		// Fail closed: a host that forgot to wire authentication must not expose the log to anyone
		// who can reach the port.
		tenant = func(*http.Request) (string, error) { return "", errNoTenantFunc }
	}
	h := &Handler{log: log, tenant: tenant}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

// BatchApplier is told which operations a push just stored, so the host can write its
// own tables from them.
//
// It receives only operations that were NEW in this push: a retry of a batch the log
// already has is answered without being applied again. Applying is the host's work
// because only the host knows its schema; the merge already resolved what each entity
// must look like.
type BatchApplier interface {
	ApplyOps(ctx context.Context, tenant string, ops []cauce.Op) error
}

// Option configures a Handler.
type Option func(*Handler)

// WithApplier makes the handler hand each push's new operations to applier.
//
// It is optional on purpose: a host that only wants to accumulate a log (or that
// applies out of band) wires no applier, and the protocol is the same.
func WithApplier(applier BatchApplier) Option {
	return func(h *Handler) { h.applier = applier }
}

// Handler serves the sync protocol. It is safe for concurrent use.
type Handler struct {
	log     cauce.Log
	tenant  TenantFunc
	applier BatchApplier
}

// pushRequest is the body of POST /v1/sync/push.
type pushRequest struct {
	ReplicaID string     `json:"replica_id"`
	Ops       []cauce.Op `json:"ops"`
}

// pushResponse answers one push. accepted and rejected are never null: a client that decodes them
// as arrays must get arrays.
type pushResponse struct {
	Accepted []acceptedOp `json:"accepted"`
	Rejected []rejectedOp `json:"rejected"`
	// Head is how far the tenant log reaches after the push. It is informational only: a client must
	// never pull from it. Using the head as the next `since` would skip every operation another
	// replica stored before this push, which is the one mistake this protocol must not invite.
	Head int64 `json:"head"`
}

type acceptedOp struct {
	OpID string `json:"op_id"`
	Seq  int64  `json:"seq"`
}

type rejectedOp struct {
	OpID   string `json:"op_id"`
	Reason string `json:"reason"`
	Detail string `json:"detail,omitempty"`
}

// pullResponse is the body of GET /v1/sync/pull.
type pullResponse struct {
	Ops []cauce.StoredOp `json:"ops"`
	// Cursor is where the next pull continues from: the sequence of the last operation in this page,
	// or `since` when the page is empty. It is deliberately not the tenant head — a page cut short
	// by the limit would otherwise hand the client a cursor that skips everything it did not receive,
	// silently, and silently losing operations is the whole failure this project exists to remove.
	Cursor int64 `json:"cursor"`
}

type errorEnvelope struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ServeHTTP routes by hand instead of through a ServeMux so that 404 and 405 are JSON like every
// other answer, and so that a wrong method cannot fall through to a handler that assumes one.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case pushPath:
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeError(w, http.StatusMethodNotAllowed, codeMethodNotAllowed, "use POST "+pushPath)
			return
		}
		h.push(w, r)
	case pullPath:
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeError(w, http.StatusMethodNotAllowed, codeMethodNotAllowed, "use GET "+pullPath)
			return
		}
		h.pull(w, r)
	default:
		writeError(w, http.StatusNotFound, codeNotFound, "no such endpoint")
	}
}

// Push is the push handler on its own, for a host that mounts its own route (for example
// /api/v1/salons/:id/sync/push) and keeps its own path, middleware and tenant rule.
func (h *Handler) Push() http.Handler {
	return http.HandlerFunc(h.push)
}

// Pull is the pull handler on its own, for the same reason as Push.
func (h *Handler) Pull() http.Handler {
	return http.HandlerFunc(h.pull)
}

func (h *Handler) push(w http.ResponseWriter, r *http.Request) {
	tenant, ok := h.tenantOf(w, r)
	if !ok {
		return
	}

	var req pushRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, codeBadRequest, "malformed push body: "+err.Error())
		return
	}

	resp := pushResponse{Accepted: []acceptedOp{}, Rejected: []rejectedOp{}}
	// Solo lo nuevo se aplica: un reintento responde con su seq y no vuelve a escribir.
	var fresh []cauce.Op
	for _, op := range req.Ops {
		if op.ReplicaID != req.ReplicaID {
			resp.Rejected = append(resp.Rejected, rejectedOp{OpID: op.OpID, Reason: reasonReplicaMismatch})
			continue
		}
		// Validate here, not only in the log: the batch must answer per operation, and the log
		// refuses the batch as a whole.
		if err := op.Validate(); err != nil {
			resp.Rejected = append(resp.Rejected, rejectedOp{OpID: op.OpID, Reason: reasonInvalidOperation, Detail: err.Error()})
			continue
		}
		stored, isNew, err := h.log.Append(r.Context(), tenant, op)
		if err != nil {
			// A storage failure is not an operation-level rejection: answering 500 is honest, and a
			// client retry is harmless because every op_id already stored returns its sequence.
			writeError(w, http.StatusInternalServerError, codeInternal, "the operation log could not store the batch")
			return
		}
		if isNew {
			fresh = append(fresh, stored.Op)
		}
		resp.Accepted = append(resp.Accepted, acceptedOp{OpID: stored.OpID, Seq: stored.Seq})
	}

	// Aplicar antes de contestar: si el host no pudo escribir sus tablas, el push NO
	// está hecho y el cliente tiene que enterarse. Las operaciones ya están en el log,
	// así que el reintento no las duplica y vuelve a intentar aplicarlas.
	if h.applier != nil && len(fresh) > 0 {
		if err := h.applier.ApplyOps(r.Context(), tenant, fresh); err != nil {
			writeError(w, http.StatusInternalServerError, codeInternal, "las operaciones se guardaron pero el salón no pudo aplicarlas")
			return
		}
	}

	cursor, err := h.log.Cursor(r.Context(), tenant)
	if err != nil {
		writeError(w, http.StatusInternalServerError, codeInternal, "the operation log could not report its cursor")
		return
	}
	resp.Head = cursor
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) pull(w http.ResponseWriter, r *http.Request) {
	tenant, ok := h.tenantOf(w, r)
	if !ok {
		return
	}

	query := r.URL.Query()
	since, err := parseSince(query.Get("since"))
	if err != nil {
		writeError(w, http.StatusBadRequest, codeBadRequest, err.Error())
		return
	}
	limit, err := parseLimit(query.Get("limit"))
	if err != nil {
		writeError(w, http.StatusBadRequest, codeBadRequest, err.Error())
		return
	}

	ops, err := h.log.Since(r.Context(), tenant, since, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, codeInternal, "the operation log could not be read")
		return
	}
	if ops == nil {
		// An empty delta is [] on the wire: a client decoding an array must not have to handle null.
		ops = []cauce.StoredOp{}
	}
	// Continue from the last operation this page actually carried. The page may have been cut short
	// by the limit, so the tenant head would skip the rest.
	next := since
	if len(ops) > 0 {
		next = ops[len(ops)-1].Seq
	}
	writeJSON(w, http.StatusOK, pullResponse{Ops: ops, Cursor: next})
}

// tenantOf resolves the caller's tenant or answers 401. Nothing reads the log before it succeeds.
func (h *Handler) tenantOf(w http.ResponseWriter, r *http.Request) (string, bool) {
	tenant, err := h.tenant(r)
	// An empty tenant is treated as a failed authentication, not as a scope: the log refuses it
	// anyway, and a host that returns "" has a broken session, not a valid empty one.
	if err != nil || tenant == "" {
		writeError(w, http.StatusUnauthorized, codeUnauthorized, "authentication failed")
		return "", false
	}
	return tenant, true
}

// parseSince reads the cursor. Absent means "from the beginning", which is what a replica that never
// synced sends.
func parseSince(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	since, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || since < 0 {
		return 0, errors.New("since must be a non-negative integer")
	}
	return since, nil
}

// parseLimit reads the page size. Above the cap it clamps instead of failing, so a client asking for
// more than the server gives still syncs.
func parseLimit(raw string) (int, error) {
	if raw == "" {
		return defaultPullLimit, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 {
		return 0, errors.New("limit must be a positive integer")
	}
	return min(limit, maxPullLimit), nil
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorEnvelope{Error: errorBody{Code: code, Message: message}})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// The status is already written, so an encode failure cannot be reported to the caller; the
	// values written here are all encodable, so this is a cannot-happen branch.
	_ = json.NewEncoder(w).Encode(body)
}

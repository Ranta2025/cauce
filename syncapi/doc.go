// Package syncapi exposes the Cauce operation log over HTTP: a replica pushes its pending
// operations in a batch and pulls, by cursor, only what it missed.
//
// The handler is a translation layer. Ordering, idempotency and tenant scoping are the log's job;
// the handler decides nothing about an operation except whether this version of the wire format can
// understand it. Keeping the authority there is what lets the same rules be tested without HTTP,
// and what stops the two paths from drifting.
//
// # Endpoints
//
//	POST /v1/sync/push
//	     {"replica_id": "...", "ops": [op, ...]}
//	  -> {"accepted": [{"op_id": "...", "seq": N}], "rejected": [{"op_id": "...", "reason": "...", "detail": "..."}], "head": N}
//
//	GET /v1/sync/pull?since=<seq>&limit=<n>
//	  -> {"ops": [stored op, ...], "cursor": N}
//
// # Push outcomes
//
// Every operation in the batch is answered on its own; one bad operation never fails the batch.
//
//   - accepted with its sequence: a new operation, or an op_id the tenant already stored, which is
//     answered with the original sequence. A retry after a lost response therefore cannot duplicate
//     anything, and the client may resend a whole batch safely.
//   - rejected, reason "replica_mismatch": the operation's replica_id differs from the replica_id
//     of the body. An operation authored by another device would make the hybrid logical clock's
//     tie-breaker point at the wrong replica.
//   - rejected, reason "invalid_operation": the operation fails Op.Validate, and detail says why.
//     Storing bytes the merge cannot interpret would hide them from every replica that pulls them.
//
// A rejected operation consumes no sequence, so a batch with rejections still advances the cursor by
// exactly the number of accepted operations.
//
// # Pull parameters
//
// since is the last sequence the replica already has. It defaults to 0, which returns the whole
// tenant log, and must be a non-negative integer; anything else is 400.
//
// limit bounds the page. It defaults to 100. A limit above 500 is clamped to 500 rather than
// rejected, so a client asking for too much is never locked out of syncing. A limit below 1 is a
// client bug and is answered with 400.
//
// cursor is where the next pull continues from: the sequence of the last operation in the page, or
// since when the page is empty. It is not the tenant head. A page cut short by the limit would
// otherwise hand back a cursor past everything it did not send, and the replica would lose those
// operations without ever reporting an error.
//
// head, in the push response, is informational: it says how far the tenant log reaches. A client
// must never use it as the next since, because it would skip whatever another replica stored before
// that push.
//
// # Tenancy
//
// The tenant comes from the TenantFunc and from nowhere else. A tenant_id in the body, in the query
// or in the path is not read; a caller cannot name someone else's tenant, and a session that cannot
// authenticate, or that resolves to no tenant, gets 401 before the log is touched.
//
// # Errors
//
// Every non-2xx response is JSON: {"error": {"code": "...", "message": "..."}}. Codes are
// "unauthorized" (401), "method_not_allowed" (405), "not_found" (404), "bad_request" (400) and
// "internal" (500).
package syncapi

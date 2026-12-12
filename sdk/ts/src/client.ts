// SyncClient is the HTTP half of the protocol: it moves batches of operations to and from the
// endpoints syncapi serves, and it decides nothing else. Ordering, idempotency and tenant scoping
// are the server's job; a client that second-guessed them would have a second, untested authority.

import { encodeOp } from "./op.ts";
import type { Op, StoredOp } from "./op.ts";

/** Fetch is the subset of the global fetch a SyncClient needs, injected so tests need no server. */
export type Fetch = (url: string, init?: RequestInit) => Promise<Response>;

export interface SyncClientOptions {
  /** Base URL of the backend, for example "https://salon.example.com". */
  baseUrl: string;
  /** This device's replica id. Every operation in a push must carry it. */
  replicaId: string;
  /** The host app's fetch: it owns authentication headers and proxy configuration. */
  fetch: Fetch;
}

/** AcceptedOp is one operation the log stored, with the sequence it was given. */
export interface AcceptedOp {
  op_id: string;
  seq: number;
}

/** RejectedOp is one operation the log refused. Its reason is data the caller decides about. */
export interface RejectedOp {
  op_id: string;
  reason: string;
  detail?: string;
}

/** PushResult answers a push: every operation is answered on its own. */
export interface PushResult {
  accepted: AcceptedOp[];
  rejected: RejectedOp[];
  /** How far the tenant log reaches after the push. Informational: never use it as the next since. */
  head: number;
}

/** PullResult is one page of the delta, plus the cursor the next pull continues from. */
export interface PullResult {
  ops: StoredOp[];
  cursor: number;
}

/** SyncHttpError is a non-2xx answer, carrying the code and message from the server envelope. */
export class SyncHttpError extends Error {
  readonly status: number;
  /** "unauthorized", "bad_request", "not_found", "method_not_allowed" or "internal". */
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.name = "SyncHttpError";
    this.status = status;
    this.code = code;
  }
}

export class SyncClient {
  readonly #baseUrl: string;
  readonly #replicaId: string;
  readonly #fetch: Fetch;

  constructor(options: SyncClientOptions) {
    this.#baseUrl = options.baseUrl;
    this.#replicaId = options.replicaId;
    this.#fetch = options.fetch;
  }

  /**
   * push sends this replica's pending operations and returns what the log did with each one.
   *
   * A rejection is a value, not a failure: the batch was answered, so one unusable operation must
   * not hide the answer for the rest. Only a transport failure or a non-2xx answer throws.
   */
  async push(ops: Op[]): Promise<PushResult> {
    // The body is assembled from encodeOp so the operations travel in the same bytes the Go side
    // produces, instead of whatever key order the caller's object happened to have.
    const body = `{"replica_id":${JSON.stringify(this.#replicaId)},"ops":[${ops.map(encodeOp).join(",")}]}`;

    const response = await this.#fetch(this.#url("/v1/sync/push").toString(), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body,
    });

    return (await this.#read(response)) as PushResult;
  }

  /**
   * pull reads the operations after `since` and returns the server's cursor unchanged.
   *
   * The cursor is deliberately not derived from the operations or from the tenant head: a page cut
   * short by the limit would otherwise advance past operations the client never received, which is
   * the silent loss this protocol exists to avoid.
   */
  async pull(since: number, limit?: number): Promise<PullResult> {
    const url = this.#url("/v1/sync/pull");
    url.searchParams.set("since", String(since));
    if (limit !== undefined) {
      url.searchParams.set("limit", String(limit));
    }

    const response = await this.#fetch(url.toString(), { method: "GET" });

    return (await this.#read(response)) as PullResult;
  }

  #url(path: string): URL {
    return new URL(path, this.#baseUrl);
  }

  // #read turns a non-2xx answer into SyncHttpError before anything is typed as a result, so a
  // caller can never mistake an error envelope for an empty page.
  async #read(response: Response): Promise<unknown> {
    if (response.ok) {
      return await response.json();
    }

    const text = await response.text();
    let code = "";
    let message = "";
    try {
      const envelope = JSON.parse(text) as { error?: { code?: string; message?: string } };
      code = envelope.error?.code ?? "";
      message = envelope.error?.message ?? "";
    } catch {
      // A proxy in front of the backend can answer with HTML; the status is still worth carrying, so
      // the caller gets a SyncHttpError instead of a JSON parse error that hides the status.
    }

    throw new SyncHttpError(
      response.status,
      code,
      message !== "" ? message : `HTTP ${response.status}`,
    );
  }
}

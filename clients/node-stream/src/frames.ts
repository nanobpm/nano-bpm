/**
 * TypeScript mirror of the nanobpmn Falcon wire protocol.
 *
 * These types track `docs/falcon.asyncapi.yaml` and the Rust
 * `ClientFrame` / `ServerFrame` enums in
 * `server/crates/nano-falcon-protocol/src/lib.rs`. The server's
 * `asyncapi_spec_guard` test checks every public frame's field names,
 * optionality and enum values here against the schema derived from those
 * enums, so a field added in Rust fails CI until it is mirrored here. Every
 * frame is a JSON object carried in a WebSocket **text** frame, discriminated by
 * a camelCase `type` field.
 *
 * Wire conventions:
 * - `corr` is a client-chosen non-negative integer correlation id; the server
 *   echoes it on the matching `commandResult` and on the `instanceCompleted` of
 *   an awaited create.
 * - Keys (jobKey, processInstanceKey, ...) are 64-bit values serialized as
 *   decimal **strings**.
 */

/** A client-chosen correlation id (non-negative integer). */
export type Corr = number;

/** A 64-bit nanobpmn key, serialized as a decimal string on the wire. */
export type Key = string;

// ---------------------------------------------------------------- client → server

/** Tenant-scoping strategy of a subscription (REST `TenantFilterEnum`). */
export type TenantFilter = 'PROVIDED' | 'ASSIGNED';

/** Opt into job push for a type, granting an initial credit batch. */
export interface SubscribeFrame {
  type: 'subscribe';
  jobType: string;
  /**
   * Activate pushed jobs under a lease (default false): each pushed job then
   * carries a `jobLeaseToken` that the settling command must echo.
   */
  withLease?: boolean;
  /** Initial job-delivery demand for this type (default 0). */
  jobCredits?: number;
  /** Restrict fetched variables to these names (null/omitted = all). */
  fetchVariable?: string[] | null;
  /**
   * Job activation lock in milliseconds (unsigned). Omitted, null or 0 means the
   * server's 60000 ms default; a negative value makes the server reject the frame.
   */
  timeout?: number | null;
  /** Worker name recorded on activation. */
  worker?: string | null;
  /**
   * Tenants whose jobs this subscription receives (REST `tenantIds`). Omitted
   * or empty means the default tenant; read only under `tenantFilter: 'PROVIDED'`.
   */
  tenantIds?: string[] | null;
  /** Tenant-scoping strategy (REST `tenantFilter`, default `'PROVIDED'`). */
  tenantFilter?: TenantFilter | null;
}

/** Replenish job-push demand for a type. */
export interface JobCreditsFrame {
  type: 'jobCredits';
  jobType: string;
  /** Additional job-delivery credits to grant. */
  n: number;
}

/** Start a process instance (consumes one submission credit). */
export interface CreateInstanceFrame {
  type: 'createInstance';
  corr: Corr;
  /** BPMN process id (one of id/key is required). */
  processDefinitionId?: string | null;
  /** Numeric process definition key as a string. */
  processDefinitionKey?: string | null;
  variables?: Record<string, unknown> | null;
  /**
   * If true, the server emits an `instanceCompleted` frame (correlated by
   * `corr`) when the instance reaches a terminal state, in addition to the
   * immediate `commandResult` ack.
   */
  awaitCompletion?: boolean | null;
  /** Variables to include in the `instanceCompleted` payload. */
  fetchVariables?: string[] | null;
  /** Await timeout in milliseconds. */
  requestTimeout?: number | null;
  /**
   * REST `businessId`. Setting any REST-only field below applies the create
   * through the REST `createProcessInstance` path (#2619).
   */
  businessId?: string;
  /** REST `operationReference`, stamped on every produced record. */
  operationReference?: number;
  /** REST `processDefinitionVersion` (by-id creates). */
  processDefinitionVersion?: number;
  /** REST `processDefinitionVersionTag`. */
  processDefinitionVersionTag?: string;
  /** REST `tags`. */
  tags?: string[];
  /** REST `tenantId`. */
  tenantId?: string;
  /** REST `startInstructions`, decoded by the REST request decoder. */
  startInstructions?: unknown[];
  /** REST `runtimeInstructions`, decoded by the REST request decoder. */
  runtimeInstructions?: unknown[];
}

/** Complete an activated job (unmetered drain). */
export interface CompleteJobFrame {
  type: 'completeJob';
  corr: Corr;
  jobKey: Key;
  /** Lease token from the job activation (canonical Camunda 8.10 spelling). */
  jobLeaseToken?: string | null;
  /** @deprecated Legacy alias of `jobLeaseToken`; send `jobLeaseToken` instead. */
  leaseToken?: string | null;
  variables?: Record<string, unknown> | null;
  /** Camunda `JobResult` for an ad-hoc sub-process (agentic) job. */
  adhocResult?: Record<string, unknown> | null;
  /** Camunda `JobResult` for a user-task-listener job (denial / corrections). */
  taskResult?: Record<string, unknown> | null;
  /** Business id (1-256 chars) to assign to the job's root process instance. */
  businessId?: string | null;
}

/** Fail an activated job (unmetered drain). */
export interface FailJobFrame {
  type: 'failJob';
  corr: Corr;
  jobKey: Key;
  /** Lease token from the job activation (canonical Camunda 8.10 spelling). */
  jobLeaseToken?: string | null;
  /** @deprecated Legacy alias of `jobLeaseToken`; send `jobLeaseToken` instead. */
  leaseToken?: string | null;
  retries?: number | null;
  errorMessage?: string | null;
  /** Back-off in milliseconds before the job becomes activatable again. */
  retryBackOff?: number | null;
  /** Variables set at the local scope of the job's element instance (REST `JobFailRequest.variables`). */
  variables?: Record<string, unknown> | null;
}

/** Throw a BPMN error from an activated job (unmetered drain). */
export interface ThrowErrorFrame {
  type: 'throwError';
  corr: Corr;
  jobKey: Key;
  /** Lease token from the job activation (canonical Camunda 8.10 spelling). */
  jobLeaseToken?: string | null;
  /** @deprecated Legacy alias of `jobLeaseToken`; send `jobLeaseToken` instead. */
  leaseToken?: string | null;
  errorCode: string;
  errorMessage?: string | null;
  /** Variables set at the local scope of the catching error event. */
  variables?: Record<string, unknown> | null;
}

/** Re-subscribe to completion of an already-created instance (recovery / poll). */
export interface AwaitInstanceFrame {
  type: 'awaitInstance';
  corr: Corr;
  processInstanceKey: Key;
  fetchVariables?: string[] | null;
  requestTimeout?: number | null;
}

/** Liveness keep-alive from the client. */
export interface ClientHeartbeatFrame {
  type: 'heartbeat';
}

export type ClientFrame =
  | SubscribeFrame
  | JobCreditsFrame
  | CreateInstanceFrame
  | CompleteJobFrame
  | FailJobFrame
  | ThrowErrorFrame
  | AwaitInstanceFrame
  | ClientHeartbeatFrame;

// ---------------------------------------------------------------- server → client

/** Lower bound on a server-requested client heartbeat cadence (ms). */
export const HEARTBEAT_MIN_MS = 100;
/** Upper bound on a server-requested client heartbeat cadence (ms). */
export const HEARTBEAT_MAX_MS = 10 * 60 * 1000;

/**
 * Bound the `welcome.heartbeatMs` the server asks for before it drives a timer:
 * a non-positive / non-finite value disables heartbeats, anything else is
 * clamped to `[HEARTBEAT_MIN_MS, HEARTBEAT_MAX_MS]` so a hostile or buggy peer
 * cannot spin a near-zero interval or overflow the timer.
 */
export function clampHeartbeatMs(ms: unknown): number {
  const n = Number(ms);
  if (!Number.isFinite(n) || n <= 0) return 0;
  return Math.min(HEARTBEAT_MAX_MS, Math.max(HEARTBEAT_MIN_MS, Math.floor(n)));
}

/** Sent once on connect: initial submission window and heartbeat cadence. */
export interface WelcomeFrame {
  type: 'welcome';
  submissionCredits: number;
  heartbeatMs: number;
}

/** A pushed activated job (consumes one job-delivery credit). */
export interface JobFrame {
  type: 'job';
  /** An activated job, same shape as a REST `ActivatedJobResult`. */
  job: Record<string, unknown>;
}

/** Ack/result for a create/complete/fail/throwError/await, correlated by `corr`. */
export interface CommandResultFrame {
  type: 'commandResult';
  corr: Corr;
  /** HTTP-equivalent status code for the command (e.g. 200, 404). */
  status: number;
  /** Result payload or error body; omitted when there is none. */
  body?: unknown;
}

/** An awaited instance reached a terminal state, routed by the create's `corr`. */
export interface InstanceCompletedFrame {
  type: 'instanceCompleted';
  corr: Corr;
  processInstanceKey: Key;
  /** True if completed normally; false if terminated. */
  processCompleted: boolean;
  /** Fetched output variables (object), or empty if none requested. */
  variables: unknown;
}

/** Grants the client additional submission (create-side) capacity. */
export interface SubmissionCreditsFrame {
  type: 'submissionCredits';
  n: number;
}

/** `red`: create admission is blocked, back off; `green`: pressure cleared. */
export type PressureLevel = 'red' | 'green';

/** Coarse fleet pressure signal. */
export interface PressureFrame {
  type: 'pressure';
  level: PressureLevel;
  /** Suggested backoff in milliseconds before resubmitting creates. */
  retryAfterMs?: number | null;
}

/** Advisory per-worker concurrency target from the server's governor. */
export interface WorkerAdviceFrame {
  type: 'workerAdvice';
  /** Recommended active dispatch width per worker (never 0 on the wire). */
  recommendedConcurrency: number;
}

/** Liveness keep-alive from the server. */
export interface ServerHeartbeatFrame {
  type: 'heartbeat';
}

export type ServerFrame =
  | WelcomeFrame
  | JobFrame
  | CommandResultFrame
  | InstanceCompletedFrame
  | SubmissionCreditsFrame
  | PressureFrame
  | WorkerAdviceFrame
  | ServerHeartbeatFrame;

/** Parses a raw WebSocket text payload into a typed {@link ServerFrame}. */
export function parseServerFrame(data: string): ServerFrame {
  const frame = JSON.parse(data) as ServerFrame;
  if (typeof frame !== 'object' || frame === null || typeof (frame as ServerFrame).type !== 'string') {
    throw new Error(`malformed server frame: ${data.slice(0, 120)}`);
  }
  return frame;
}

/** Serializes a {@link ClientFrame} to a WebSocket text payload. */
export function encodeClientFrame(frame: ClientFrame): string {
  return JSON.stringify(frame);
}

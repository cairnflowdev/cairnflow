// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

/**
 * TypeScript SDK for Cairnflow.
 *
 * ```ts
 * import { service, serve, type Context } from "@cairnflow/sdk";
 *
 * const orders = service("OrderService", {
 *   async submit(ctx: Context, input: { amount: number }) {
 *     const seen = (await ctx.get<number>("count")) ?? 0;
 *     await ctx.sleep(1000);
 *     const receipt = await ctx.run("charge", () => charge(input.amount));
 *     ctx.set("count", seen + 1);
 *     return { receipt };
 *   },
 * }, { type: "VIRTUAL_OBJECT" });
 *
 * await serve({ services: [orders], port: 9080 });
 * ```
 *
 * Three rules for user code (protocol-v1 §8.4), and the SDK can **not** enforce all three:
 *
 * 1. Do not call `Math.random()` — use `ctx.random()`.
 * 2. Do not read `Date.now()` directly — wrap it in `ctx.run`.
 * 3. Do not wrap `ctx` calls in a `try/catch` that swallows the error. The SDK has
 *    a defence (the suspended flag wins, see `handler.ts`) but such wrapping still
 *    makes the code hard to follow.
 */

export {
  ARTIFACT_MAX_BYTES,
  type ArtifactRef,
  type Artifacts,
  type Attrs,
  type CallOptions,
  configureArtifacts,
  Context,
  DurableFuture,
  type DurablePromise,
  type Handler,
  JournalMismatch,
  type Log,
  type LogLevel,
  PauseError,
  type QueueMark,
  RunFailure,
  type RunOptions,
  type ScheduleMark,
  ScopedContext,
  type ServiceContext,
  type ServiceHandler,
  type SharedContext,
  type SharedHandler,
  type Span,
  type Stream,
  Suspend,
  TerminalError,
  type Trace,
  TurnFailed,
} from "./handler.ts";

export {
  type Endpoint,
  type HandlerOptions,
  type OnMaxAttempts,
  type ProtocolMode,
  type RetryPolicy,
  serve,
  service,
  type ServeOptions,
  type ServiceDefinition,
  type ServiceType,
  workflow,
} from "./serve.ts";
export {
  connectWorker,
  type PullWorker,
  PullWorkerError,
  type PullWorkerErrorCode,
  type PullWorkerOptions,
} from "./pull.ts";

export type { ReplayCacheOptions } from "./replay.ts";
export { SegmentedValueError } from "./values.ts";

export {
  AlreadyInvoked,
  AttachTimeout,
  type AwakeableHandle,
  CairnHttpError,
  type CallOptions as ClientCallOptions,
  type CancelAck,
  type Client,
  connect,
  type ConnectOptions,
  type EnqueueAck,
  type EnqueueOptions,
  InvocationFailed,
  type InvocationHandle,
  InvocationPaused,
  type InvocationStatusView,
  type OutputResult,
  type PromiseAck,
  type PromiseHandle,
  type PromiseView,
  type QueueAdvanceAck,
  type QueueDefinition,
  type QueueDeleteAck,
  type QueueHandle,
  type QueueList,
  type QueueMessage,
  type QueuesClient,
  type QueueTarget,
  type QueueView,
  readStream,
  type ReadStreamOptions,
  type ScheduleDefinition,
  type ScheduleLast,
  type ScheduleList,
  type SchedulesClient,
  type ScheduleTarget,
  type ScheduleView,
  type SendOptions as ClientSendOptions,
  type ServiceClient,
  type ServiceLike,
  type SignalAck,
  StreamError,
  type StreamEvent,
  type TargetOptions,
  type WorkflowClient,
} from "./client.ts";
export {
  type IdentityClaims,
  IdentityError,
  IdentityVerifier,
} from "./identity.ts";
export {
  type FetchHandler,
  fetchHandler,
  type FetchHandlerOptions,
  type LambdaHttpEvent,
  type LambdaHttpResult,
  lambdaHandler,
} from "./fetch.ts";
export {
  type Approval,
  approvalIdOf,
  cairnChatTransport,
  type CairnChatTransportOptions,
  cairnMiddleware,
  type CairnMiddlewareOptions,
  cairnOnError,
  cairnTools,
  type CairnToolsOptions,
  CHAT_MAX_ATTEMPTS,
  chatObject,
  type ChatObjectOptions,
  type ChatRequest,
  type ChatTurn,
  type Denied,
  STALE_HISTORY,
  STALE_HISTORY_CODE,
  type StreamPart,
  uiChunks,
  type UIMessageStreamSource,
} from "./vercel.ts";

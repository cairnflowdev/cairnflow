// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
// Queue inspector dialog: configuration overview, fail-closed chunk advance recovery,
// and Virtual DLQ tab (paused & failed invocations for this queue's target with bulk actions).
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { AlertTriangle } from "lucide-react";
import { useState } from "react";
import { actionError, ConfirmDialog } from "@/components/cairn/confirm";
import { QueryError, QueryState } from "@/components/cairn/query-state";
import { RoleGate } from "@/components/cairn/role-gate";
import { Skeleton } from "@/components/cairn/skeleton";
import { StatusBadge } from "@/components/cairn/status-badge";
import { Table, TBody, TD, TH, THead, TRow } from "@/components/cairn/table";
import { TabPanel, Tabs } from "@/components/cairn/tabs";
import { Time } from "@/components/cairn/time";
import { BulkDialog } from "@/components/invocations/bulk";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { useToast } from "@/components/ui/toast";
import { ok, rest } from "@/data/api";
import type { components } from "@/data/api.gen";
import { invocationList, queries } from "@/data/queries";
import { run } from "@/data/run";
import { useCapabilities } from "@/data/session";
import { type BulkOp, fixedPages } from "@/lib/bulk";
import { describePacing, formatQueueBytes, type IngestionQueue } from "@/lib/ingestion-queue";
import { m } from "@/paraglide/messages";
import { getLocale } from "@/paraglide/runtime";

type DetailTab = "overview" | "debounce" | "dlq";
type AdvanceResult = components["schemas"]["QueueAdvanceResponse"];
type DebounceEntry = components["schemas"]["QueueDebounceEntry"];
type SingletonLookup = components["schemas"]["QueueSingletonResponse"];

interface DlqRow {
  id: string;
  class: string;
  key: string | null;
  idempotency_key?: string | null;
  failure_code?: number | null;
  failure_message: string | null;
  created_at: string | number | null;
}

const fmt = (n: number) => new Intl.NumberFormat(getLocale()).format(n);

export function QueueDetailDialog({
  queue,
  onClose,
}: {
  queue: IngestionQueue;
  onClose: () => void;
}) {
  const qc = useQueryClient();
  const toast = useToast();
  const caps = useCapabilities();
  const [tab, setTab] = useState<DetailTab>("overview");
  const [pastChunk, setPastChunk] = useState(String(queue.cursorSeq));
  const [preview, setPreview] = useState<AdvanceResult | null>(null);
  const [bulkOp, setBulkOp] = useState<{ op: BulkOp; ids: string[] } | null>(null);
  const [debounceCursor, setDebounceCursor] = useState<string | undefined>(undefined);
  const [discardKey, setDiscardKey] = useState<string | null>(null);
  const [singletonInput, setSingletonInput] = useState(queue.target.key ?? "");
  const [singletonResult, setSingletonResult] = useState<SingletonLookup | null>(null);

  const debounceMs = queue.debounceMs ?? 0;
  const debounceMaxWaitMs = queue.debounceMaxWaitMs ?? 0;
  const pendingDebounceKeys = queue.pendingDebounceKeys ?? 0;
  const showDebounceTab = debounceMs > 0 || pendingDebounceKeys > 0;
  const activeTab: DetailTab = tab === "debounce" && !showDebounceTab ? "overview" : tab;

  // Scoped or keyed queues stamp `queue/<id>/...` on spawned invocations; unscoped, unkeyed
  // queues leave `idempotency_key` NULL, so we fall back to a read-only target view there.
  const hasExactAttribution = Boolean(queue.scope || queue.target.key);
  const parsedPastChunk = /^\d+$/.test(pastChunk.trim()) ? Number(pastChunk.trim()) : null;
  const validPastChunk = parsedPastChunk !== null && Number.isSafeInteger(parsedPastChunk);

  const dlq = useQuery({
    queryKey: [
      "queue-dlq",
      hasExactAttribution ? "exact" : "target",
      queue.id,
      queue.target.service,
      queue.target.handler,
      queue.scope,
    ],
    queryFn: () =>
      hasExactAttribution
        ? run<DlqRow>(
            queries.queueFailures(queue.id, queue.target.service, queue.target.handler, 100),
          )
        : run<DlqRow>(
            invocationList(
              {
                service: queue.target.service,
                handler: queue.target.handler,
                classes: ["paused", "failed"],
              },
              "created",
              100,
            ),
          ),
    enabled: activeTab === "dlq" && (!hasExactAttribution || Boolean(queue.id)),
    refetchInterval: 5_000,
  });

  const debounceList = useQuery({
    queryKey: ["queue-debounce", queue.scope ?? "", queue.name, debounceCursor ?? ""],
    queryFn: () =>
      queue.scope
        ? ok(
            rest.GET("/scope/{scope}/queues/{name}/debounce", {
              params: {
                path: { scope: queue.scope, name: queue.name },
                query: { limit: 100, ...(debounceCursor ? { cursor: debounceCursor } : {}) },
              },
            }),
          )
        : ok(
            rest.GET("/queues/{name}/debounce", {
              params: {
                path: { name: queue.name },
                query: { limit: 100, ...(debounceCursor ? { cursor: debounceCursor } : {}) },
              },
            }),
          ),
    enabled: activeTab === "debounce" && showDebounceTab,
    refetchInterval: debounceCursor ? false : 5_000,
  });

  const flushDebounce = useMutation({
    mutationFn: (key: string) =>
      queue.scope
        ? ok(
            rest.POST("/scope/{scope}/queues/{name}/debounce/{key}/flush", {
              params: { path: { scope: queue.scope, name: queue.name, key } },
            }),
          )
        : ok(
            rest.POST("/queues/{name}/debounce/{key}/flush", {
              params: { path: { name: queue.name, key } },
            }),
          ),
    onSuccess: async (_res, key) => {
      toast.add({ title: m.queue_debounce_flushed({ key }) });
      await Promise.all([
        qc.invalidateQueries({ queryKey: ["queue-debounce"] }),
        qc.invalidateQueries({ queryKey: ["queues"] }),
      ]);
    },
    onError: (e) =>
      toast.add({ title: m.action_failed(), description: actionError(e), type: "error" }),
  });

  const deleteDebounce = useMutation({
    mutationFn: (key: string) =>
      queue.scope
        ? ok(
            rest.DELETE("/scope/{scope}/queues/{name}/debounce/{key}", {
              params: { path: { scope: queue.scope, name: queue.name, key } },
            }),
          )
        : ok(
            rest.DELETE("/queues/{name}/debounce/{key}", {
              params: { path: { name: queue.name, key } },
            }),
          ),
    onSuccess: async (_res, key) => {
      setDiscardKey(null);
      deleteDebounce.reset();
      toast.add({ title: m.queue_debounce_discarded({ key }) });
      await Promise.all([
        qc.invalidateQueries({ queryKey: ["queue-debounce"] }),
        qc.invalidateQueries({ queryKey: ["queues"] }),
      ]);
    },
  });

  const checkSingleton = useMutation({
    mutationFn: (key: string) => {
      if (!queue.scope) {
        return Promise.reject(new Error("Singleton inspection requires a scoped queue"));
      }
      return ok(
        rest.GET("/scope/{scope}/queues/{name}/singleton/{key}", {
          params: { path: { scope: queue.scope, name: queue.name, key } },
        }),
      );
    },
    onSuccess: (res) => setSingletonResult(res),
    onError: (e) =>
      toast.add({ title: m.action_failed(), description: actionError(e), type: "error" }),
  });

  const rows = dlq.data?.rows ?? [];
  const pausedIds = rows.filter((r) => r.class === "paused").map((r) => r.id);
  const failedIds = rows.filter((r) => r.class === "failed").map((r) => r.id);

  const advance = useMutation({
    mutationFn: (apply: boolean) => {
      if (parsedPastChunk === null || !Number.isSafeInteger(parsedPastChunk)) {
        return Promise.reject(new Error("Enter a valid non-negative integer sequence number"));
      }
      const body = { pastChunk: parsedPastChunk, apply };
      return queue.scope
        ? ok(
            rest.POST("/scope/{scope}/queues/{name}/advance", {
              params: { path: { scope: queue.scope, name: queue.name } },
              body,
            }),
          )
        : ok(rest.POST("/queues/{name}/advance", { params: { path: { name: queue.name } }, body }));
    },
    onSuccess: async (res, apply) => {
      if (apply) {
        setPreview(null);
        toast.add({
          title: m.queue_advance_done({
            start: String(res.startSeq),
            end: String(res.endSeq),
            count: String(res.count),
          }),
        });
        await qc.invalidateQueries({ queryKey: ["queues"] });
      } else {
        setPreview(res);
      }
    },
    onError: (e) =>
      toast.add({ title: m.action_failed(), description: actionError(e), type: "error" }),
  });

  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="sm:max-w-3xl">
        <DialogHeader>
          <DialogTitle className="flex flex-wrap items-center gap-2">
            <span>{queue.name}</span>
            {queue.scope ? (
              <span className="rounded bg-muted px-1.5 py-0.5 text-xs font-normal text-muted-foreground">
                {queue.scope}
              </span>
            ) : null}
            {queue.lastError ? (
              <StatusBadge status="failed" />
            ) : queue.paused ? (
              <StatusBadge status="paused" />
            ) : null}
          </DialogTitle>
        </DialogHeader>

        <Tabs<DetailTab>
          id="queue-detail"
          label={queue.name}
          value={activeTab}
          onChange={setTab}
          options={[
            { value: "overview", label: m.queue_tab_overview() },
            ...(showDebounceTab
              ? [
                  {
                    value: "debounce" as const,
                    label:
                      pendingDebounceKeys > 0
                        ? m.queue_tab_debounce({ n: fmt(pendingDebounceKeys) })
                        : m.queue_tab_debounce_plain(),
                  },
                ]
              : []),
            {
              value: "dlq",
              label:
                dlq.data !== undefined
                  ? m.queue_tab_dlq({ n: String(rows.length) })
                  : m.queue_tab_dlq_plain(),
            },
          ]}
        />

        {activeTab === "overview" ? (
          <TabPanel id="queue-detail" value="overview">
            <div className="flex flex-col gap-4 pt-3">
              <dl className="grid grid-cols-2 gap-3 rounded-md border border-border p-3 text-sm sm:grid-cols-3">
                <div>
                  <dt className="text-xs text-muted-foreground">{m.col_target()}</dt>
                  <dd className="font-mono text-xs">
                    <Link
                      to="/invocations"
                      search={{ service: queue.target.service, handler: queue.target.handler }}
                      className="hover:underline"
                      onClick={onClose}
                    >
                      {queue.target.service}/{queue.target.handler}
                    </Link>
                    {queue.target.key ? ` · ${queue.target.key}` : ""}
                  </dd>
                </div>
                <div>
                  <dt className="text-xs text-muted-foreground">{m.queue_pacing()}</dt>
                  <dd>{describePacing(queue)}</dd>
                </div>
                <div>
                  <dt className="text-xs text-muted-foreground">{m.queue_backlog()}</dt>
                  <dd>
                    {fmt(queue.backlog)} ({m.queue_chunks_n({ n: fmt(queue.chunkCount) })})
                  </dd>
                </div>
                <div>
                  <dt className="text-xs text-muted-foreground">{m.queue_bytes()}</dt>
                  <dd>
                    {formatQueueBytes(queue.backlogBytes)}
                    {queue.maxBacklogBytes > 0
                      ? ` / ${formatQueueBytes(queue.maxBacklogBytes)}`
                      : ""}
                  </dd>
                </div>
                <div>
                  <dt className="text-xs text-muted-foreground">{m.queue_in_flight()}</dt>
                  <dd>
                    {fmt(queue.inFlight)}
                    {queue.maxInFlight > 0 ? ` / ${fmt(queue.maxInFlight)}` : ""}
                  </dd>
                </div>
                <div>
                  <dt className="text-xs text-muted-foreground">{m.queue_cursor_tail()}</dt>
                  <dd className="font-mono text-xs">
                    {fmt(queue.cursorSeq)} / {fmt(queue.tailSeq)}
                  </dd>
                </div>
                {queue.deadLetterQueue ? (
                  <div>
                    <dt className="text-xs text-muted-foreground">{m.queue_dlq_field()}</dt>
                    <dd className="font-mono text-xs">{queue.deadLetterQueue}</dd>
                  </div>
                ) : null}
                {queue.onFailure ? (
                  <div>
                    <dt className="text-xs text-muted-foreground">{m.queue_on_failure_field()}</dt>
                    <dd className="font-mono text-xs">
                      {queue.onFailure.service}/{queue.onFailure.handler}
                      {queue.onFailure.key ? ` · ${queue.onFailure.key}` : ""}
                    </dd>
                  </div>
                ) : null}
                {debounceMs > 0 ? (
                  <div>
                    <dt className="text-xs text-muted-foreground">{m.queue_debounce_field()}</dt>
                    <dd className="font-mono text-xs">
                      {m.queue_debounce_summary({
                        window: fmt(debounceMs),
                        max:
                          debounceMaxWaitMs > 0
                            ? `${fmt(debounceMaxWaitMs)} ms`
                            : m.queue_debounce_auto(),
                      })}
                    </dd>
                  </div>
                ) : null}
                {showDebounceTab ? (
                  <div>
                    <dt className="text-xs text-muted-foreground">{m.queue_debounce_pending()}</dt>
                    <dd>{fmt(pendingDebounceKeys)}</dd>
                  </div>
                ) : null}
                {queue.singletonMode ? (
                  <div>
                    <dt className="text-xs text-muted-foreground">{m.queue_singleton_field()}</dt>
                    <dd>
                      {queue.singletonMode === "cancel"
                        ? m.queue_singleton_cancel()
                        : m.queue_singleton_skip()}
                    </dd>
                  </div>
                ) : null}
              </dl>

              {queue.scope && queue.singletonMode ? (
                <div className="flex flex-col gap-2 rounded-md border border-border p-3">
                  <p className="text-xs font-medium text-muted-foreground">
                    {m.queue_singleton_lookup_title()}
                  </p>
                  <form
                    className="flex flex-wrap items-center gap-2"
                    onSubmit={(e) => {
                      e.preventDefault();
                      const k = singletonInput.trim();
                      if (k) checkSingleton.mutate(k);
                    }}
                  >
                    <Input
                      aria-label={m.queue_singleton_lookup_title()}
                      value={singletonInput}
                      onChange={(e) => setSingletonInput(e.target.value)}
                      placeholder={m.queue_singleton_lookup_placeholder()}
                      className="max-w-xs font-mono text-xs"
                      spellCheck={false}
                    />
                    <Button
                      type="submit"
                      size="sm"
                      variant="outline"
                      disabled={checkSingleton.isPending || singletonInput.trim() === ""}
                    >
                      {m.queue_singleton_lookup_btn()}
                    </Button>
                  </form>
                  {singletonResult ? (
                    <p className="text-xs">
                      {singletonResult.activeInvocationId ? (
                        <>
                          {m.queue_singleton_active({ key: singletonResult.key })}{" "}
                          <Link
                            to="/invocations/$id"
                            params={{ id: singletonResult.activeInvocationId }}
                            className="font-mono text-primary underline-offset-4 hover:underline"
                            onClick={onClose}
                          >
                            {singletonResult.activeInvocationId}
                          </Link>
                        </>
                      ) : (
                        <span className="text-muted-foreground">
                          {m.queue_singleton_idle({ key: singletonResult.key })}
                        </span>
                      )}
                    </p>
                  ) : null}
                </div>
              ) : null}

              {queue.lastError ? (
                <div className="flex flex-col gap-3 rounded-md border border-destructive/40 bg-destructive/5 p-3">
                  <div className="flex items-start gap-2 text-sm text-destructive">
                    <AlertTriangle aria-hidden className="mt-0.5 size-4 shrink-0" />
                    <div>
                      <p className="font-medium">{m.queue_advance_title()}</p>
                      <p className="font-mono text-xs">{queue.lastError}</p>
                    </div>
                  </div>
                  <RoleGate have={caps} need="operate">
                    {(blocked) => (
                      <div className="flex flex-wrap items-end gap-2">
                        <div className="flex flex-col gap-1">
                          <Label htmlFor="adv-seq">{m.queue_advance_past_chunk()}</Label>
                          <Input
                            id="adv-seq"
                            type="number"
                            min={0}
                            value={pastChunk}
                            onChange={(e) => {
                              setPastChunk(e.target.value);
                              setPreview(null);
                            }}
                            className="w-40"
                          />
                        </div>
                        <Button
                          type="button"
                          variant="outline"
                          disabled={!!blocked || advance.isPending || !validPastChunk}
                          onClick={() => advance.mutate(false)}
                        >
                          {m.queue_advance_preview()}
                        </Button>
                        {preview ? (
                          <Button
                            type="button"
                            variant="destructive"
                            disabled={!!blocked || advance.isPending || !validPastChunk}
                            onClick={() => advance.mutate(true)}
                          >
                            {m.queue_advance_apply()}
                          </Button>
                        ) : null}
                      </div>
                    )}
                  </RoleGate>
                  {preview ? (
                    <p className="text-xs text-muted-foreground">
                      {m.queue_advance_preview_msg({
                        start: String(preview.startSeq),
                        end: String(preview.endSeq),
                        count: String(preview.count),
                        next:
                          preview.nextCursorChunkStart === null
                            ? "none"
                            : String(preview.nextCursorChunkStart),
                      })}
                    </p>
                  ) : null}
                </div>
              ) : null}
            </div>
          </TabPanel>
        ) : null}

        {activeTab === "debounce" && showDebounceTab ? (
          <TabPanel id="queue-detail" value="debounce">
            <div className="flex flex-col gap-3 pt-3">
              {debounceList.isPending ? (
                <Skeleton className="h-24 w-full" />
              ) : debounceList.isError ? (
                <QueryError error={debounceList.error} />
              ) : (
                (() => {
                  const data = debounceList.data;
                  const entries: DebounceEntry[] = data.entries;
                  return (
                    <>
                      {entries.length === 0 ? (
                        <p className="py-6 text-center text-sm text-muted-foreground">
                          {m.queue_debounce_empty()}
                        </p>
                      ) : (
                        <div className="max-h-72 overflow-y-auto">
                          <Table>
                            <THead>
                              <TH>{m.queue_debounce_key()}</TH>
                              <TH numeric>{m.queue_debounce_coalesced()}</TH>
                              <TH>{m.queue_debounce_due()}</TH>
                              <TH>{m.queue_debounce_first_seen()}</TH>
                              <TH numeric>{m.queue_bytes()}</TH>
                              <TH>
                                <span className="sr-only">{m.actions()}</span>
                              </TH>
                            </THead>
                            <TBody>
                              {entries.map((item) => (
                                <TRow key={item.key}>
                                  <TD
                                    priority="primary"
                                    className="font-mono text-xs whitespace-nowrap"
                                  >
                                    {item.key}
                                  </TD>
                                  <TD priority="secondary" numeric className="whitespace-nowrap">
                                    {fmt(item.coalescedCount)}
                                  </TD>
                                  <TD priority="secondary" className="text-xs whitespace-nowrap">
                                    <Time ms={item.dueMs} />
                                  </TD>
                                  <TD priority="hidden" className="text-xs whitespace-nowrap">
                                    <Time ms={item.firstSeenMs} />
                                  </TD>
                                  <TD
                                    priority="hidden"
                                    numeric
                                    className="text-xs whitespace-nowrap"
                                  >
                                    {formatQueueBytes(item.encodedBytes)}
                                  </TD>
                                  <TD priority="secondary" className="whitespace-nowrap">
                                    <RoleGate have={caps} need="operate">
                                      {(blocked) => (
                                        <div className="flex items-center justify-end gap-1">
                                          <Button
                                            type="button"
                                            size="sm"
                                            variant="outline"
                                            disabled={!!blocked || flushDebounce.isPending}
                                            title={blocked ?? undefined}
                                            onClick={() => flushDebounce.mutate(item.key)}
                                          >
                                            {m.queue_debounce_flush()}
                                          </Button>
                                          <Button
                                            type="button"
                                            size="sm"
                                            variant="destructive"
                                            disabled={!!blocked || deleteDebounce.isPending}
                                            title={blocked ?? undefined}
                                            onClick={() => {
                                              deleteDebounce.reset();
                                              setDiscardKey(item.key);
                                            }}
                                          >
                                            {m.queue_debounce_discard()}
                                          </Button>
                                        </div>
                                      )}
                                    </RoleGate>
                                  </TD>
                                </TRow>
                              ))}
                            </TBody>
                          </Table>
                        </div>
                      )}
                      {debounceCursor || data.nextCursor ? (
                        <div className="flex items-center justify-end gap-2">
                          {debounceCursor ? (
                            <Button
                              type="button"
                              size="sm"
                              variant="outline"
                              onClick={() => setDebounceCursor(undefined)}
                            >
                              {m.queue_debounce_first_page()}
                            </Button>
                          ) : null}
                          {data.nextCursor ? (
                            <Button
                              type="button"
                              size="sm"
                              variant="outline"
                              onClick={() => setDebounceCursor(data.nextCursor ?? undefined)}
                            >
                              {m.queue_debounce_next_page()}
                            </Button>
                          ) : null}
                        </div>
                      ) : null}
                    </>
                  );
                })()
              )}
            </div>
          </TabPanel>
        ) : null}

        {activeTab === "dlq" ? (
          <TabPanel id="queue-detail" value="dlq">
            <div className="flex flex-col gap-3 pt-3">
              <QueryState q={dlq}>
                {() => (
                  <>
                    {!hasExactAttribution ? (
                      <div
                        role="status"
                        className="flex items-start justify-between gap-2 rounded-md border border-border bg-muted px-3 py-2 text-xs text-muted-foreground"
                      >
                        <p>
                          {m.queue_dlq_target_fallback({
                            target: `${queue.target.service}/${queue.target.handler}`,
                          })}
                        </p>
                        <Link
                          to="/invocations"
                          search={{
                            service: queue.target.service,
                            handler: queue.target.handler,
                          }}
                          className="shrink-0 text-primary underline-offset-4 hover:underline"
                          onClick={onClose}
                        >
                          {m.nav_invocations()}
                        </Link>
                      </div>
                    ) : null}

                    {pausedIds.length > 0 &&
                    (queue.maxInFlight > 0 ||
                      Boolean(queue.target.key) ||
                      Boolean(queue.singletonMode)) ? (
                      <div
                        role="status"
                        className="flex items-start gap-2 rounded-md border border-border bg-muted px-3 py-2 text-xs"
                      >
                        <AlertTriangle aria-hidden className="mt-0.5 size-4 shrink-0" />
                        <p>{m.queue_dlq_lock_warning({ n: String(pausedIds.length) })}</p>
                      </div>
                    ) : null}

                    {hasExactAttribution && rows.length > 0 ? (
                      <RoleGate have={caps} need="operate">
                        {(blocked) => (
                          <div className="flex flex-wrap gap-2">
                            {pausedIds.length > 0 ? (
                              <>
                                <Button
                                  size="sm"
                                  disabled={!!blocked}
                                  onClick={() => setBulkOp({ op: "resume", ids: pausedIds })}
                                >
                                  {m.queue_dlq_resume_all({ n: String(pausedIds.length) })}
                                </Button>
                                <Button
                                  size="sm"
                                  variant="destructive"
                                  disabled={!!blocked}
                                  onClick={() => setBulkOp({ op: "cancel", ids: pausedIds })}
                                >
                                  {m.queue_dlq_cancel_all({ n: String(pausedIds.length) })}
                                </Button>
                              </>
                            ) : null}
                            {failedIds.length > 0 ? (
                              <Button
                                size="sm"
                                variant="outline"
                                disabled={!!blocked}
                                onClick={() => setBulkOp({ op: "restart", ids: failedIds })}
                              >
                                {m.queue_dlq_restart_all({ n: String(failedIds.length) })}
                              </Button>
                            ) : null}
                          </div>
                        )}
                      </RoleGate>
                    ) : null}

                    {rows.length === 0 ? (
                      <div className="flex flex-col items-center gap-2 py-6 text-center text-sm text-muted-foreground">
                        <p>{m.queue_dlq_empty()}</p>
                        <Link
                          to="/invocations"
                          search={{
                            service: queue.target.service,
                            handler: queue.target.handler,
                          }}
                          className="text-xs text-primary underline-offset-4 hover:underline"
                          onClick={onClose}
                        >
                          {m.queue_dlq_open_invocations({
                            target: `${queue.target.service}/${queue.target.handler}`,
                          })}
                        </Link>
                      </div>
                    ) : (
                      <div className="max-h-72 overflow-y-auto">
                        <Table>
                          <THead>
                            <TH>{m.col_id()}</TH>
                            <TH>{m.col_status()}</TH>
                            <TH>{m.col_last_error()}</TH>
                            <TH>{m.col_created()}</TH>
                          </THead>
                          <TBody>
                            {rows.map((r) => (
                              <TRow key={r.id}>
                                <TD
                                  priority="primary"
                                  className="font-mono text-xs whitespace-nowrap"
                                >
                                  <Link
                                    to="/invocations/$id"
                                    params={{ id: r.id }}
                                    className="hover:underline"
                                    onClick={onClose}
                                  >
                                    {r.id.slice(0, 12)}…
                                  </Link>
                                </TD>
                                <TD priority="status">
                                  <StatusBadge
                                    status={r.class === "paused" ? "paused" : "failed"}
                                  />
                                </TD>
                                <TD
                                  priority="secondary"
                                  className="max-w-xs truncate text-xs text-muted-foreground"
                                >
                                  {r.failure_code ? `[${r.failure_code}] ` : ""}
                                  {r.failure_message ?? "—"}
                                </TD>
                                <TD priority="secondary" className="text-xs whitespace-nowrap">
                                  {typeof r.created_at === "number" ? (
                                    <Time ms={r.created_at} />
                                  ) : typeof r.created_at === "string" ? (
                                    <Time ms={Date.parse(r.created_at)} />
                                  ) : (
                                    "—"
                                  )}
                                </TD>
                              </TRow>
                            ))}
                          </TBody>
                        </Table>
                      </div>
                    )}
                  </>
                )}
              </QueryState>
            </div>
          </TabPanel>
        ) : null}
        {discardKey ? (
          <ConfirmDialog
            open
            onOpenChange={(o) => {
              if (!o) {
                setDiscardKey(null);
                deleteDebounce.reset();
              }
            }}
            title={m.queue_debounce_discard_title({ key: discardKey })}
            description={m.queue_debounce_discard_body({ key: discardKey })}
            confirmLabel={m.queue_debounce_discard()}
            destructive
            busy={deleteDebounce.isPending}
            error={deleteDebounce.isError ? actionError(deleteDebounce.error) : null}
            onConfirm={() => deleteDebounce.mutate(discardKey)}
          />
        ) : null}
        {bulkOp ? (
          <BulkDialog
            op={bulkOp.op}
            count={bulkOp.ids.length}
            pages={() => fixedPages(bulkOp.ids)}
            onClose={() => {
              setBulkOp(null);
              void qc.invalidateQueries({ queryKey: ["queue-dlq"] });
              void qc.invalidateQueries({ queryKey: ["queues"] });
            }}
          />
        ) : null}
      </DialogContent>
    </Dialog>
  );
}

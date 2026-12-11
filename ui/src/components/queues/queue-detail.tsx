// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
// Queue inspector dialog: configuration overview, fail-closed chunk advance recovery,
// and Virtual DLQ tab (paused & failed invocations for this queue's target with bulk actions).
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { AlertTriangle } from "lucide-react";
import { useState } from "react";
import { actionError } from "@/components/cairn/confirm";
import { RoleGate } from "@/components/cairn/role-gate";
import { Skeleton } from "@/components/cairn/skeleton";
import { StatusBadge } from "@/components/cairn/status-badge";
import { Table, TBody, TD, TH, THead, TRow } from "@/components/cairn/table";
import { TabPanel, Tabs } from "@/components/cairn/tabs";
import { Time } from "@/components/cairn/time";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { useToast } from "@/components/ui/toast";
import { ok, rest } from "@/data/api";
import type { components } from "@/data/api.gen";
import { run } from "@/data/run";
import { useCapabilities } from "@/data/session";
import { describePacing, formatQueueBytes, type IngestionQueue } from "@/lib/ingestion-queue";
import { m } from "@/paraglide/messages";
import { getLocale } from "@/paraglide/runtime";

type DetailTab = "overview" | "dlq";
type AdvanceResult = components["schemas"]["QueueAdvanceResponse"];

interface DlqRow {
  id: string;
  class: string;
  key: string | null;
  idempotency_key: string | null;
  failure_code: number | null;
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

  const dlq = useQuery({
    queryKey: ["queue-dlq", queue.id, queue.target.service, queue.target.handler, queue.scope],
    queryFn: () =>
      run<DlqRow>({
        sql: `SELECT id, class, key, idempotency_key, failure_code, failure_message, created_at
              FROM sys_invocation
              WHERE service = $1 AND handler = $2 AND class IN ('paused', 'failed')
              ORDER BY created_at DESC
              LIMIT 100`,
        params: [queue.target.service, queue.target.handler],
        questions: [],
      }),
    refetchInterval: 5_000,
  });

  // Prefer invocations explicitly spawned by this queue (`queue/<id>/...`); for workflow
  // targets whose idempotency key is the workflow key, fall back to all matching target rows.
  const allRows = dlq.data?.rows ?? [];
  const exactPrefix = queue.id ? `queue/${queue.id}/` : null;
  const matched = exactPrefix
    ? allRows.filter((r) => r.idempotency_key?.startsWith(exactPrefix))
    : [];
  const rows = matched.length > 0 ? matched : allRows;
  const pausedIds = rows.filter((r) => r.class === "paused").map((r) => r.id);
  const failedIds = rows.filter((r) => r.class === "failed").map((r) => r.id);

  const advance = useMutation({
    mutationFn: (apply: boolean) => {
      const body = { pastChunk: Number(pastChunk) || 0, apply };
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

  const bulk = useMutation({
    mutationFn: ({ op, ids }: { op: "resume" | "restart" | "cancel"; ids: string[] }) =>
      ok(rest.POST("/invocations/batch/{op}", { params: { path: { op } }, body: { ids } })),
    onSuccess: async (res, { op }) => {
      const okCount = res.results.filter((r) => r.ok).length;
      const failCount = res.results.length - okCount;
      toast.add({
        title: m.queue_dlq_bulk_done({ op, ok: String(okCount), failed: String(failCount) }),
      });
      await qc.invalidateQueries({ queryKey: ["queue-dlq"] });
      await qc.invalidateQueries({ queryKey: ["queues"] });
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
          value={tab}
          onChange={setTab}
          options={[
            { value: "overview", label: m.queue_tab_overview() },
            { value: "dlq", label: m.queue_tab_dlq({ n: String(rows.length) }) },
          ]}
        />

        {tab === "overview" ? (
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
                    {fmt(queue.backlog)} ({fmt(queue.chunkCount)} chunks)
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
              </dl>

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
                            onChange={(e) => setPastChunk(e.target.value)}
                            className="w-40"
                          />
                        </div>
                        <Button
                          type="button"
                          variant="outline"
                          disabled={!!blocked || advance.isPending}
                          onClick={() => advance.mutate(false)}
                        >
                          {m.queue_advance_preview()}
                        </Button>
                        {preview ? (
                          <Button
                            type="button"
                            variant="destructive"
                            disabled={!!blocked || advance.isPending}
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

        {tab === "dlq" ? (
          <TabPanel id="queue-detail" value="dlq">
            <div className="flex flex-col gap-3 pt-3">
              {pausedIds.length > 0 && (queue.maxInFlight > 0 || queue.target.key) ? (
                <div
                  role="status"
                  className="flex items-start gap-2 rounded-md border border-border bg-muted px-3 py-2 text-xs"
                >
                  <AlertTriangle aria-hidden className="mt-0.5 size-4 shrink-0" />
                  <p>{m.queue_dlq_lock_warning({ n: String(pausedIds.length) })}</p>
                </div>
              ) : null}

              {rows.length > 0 ? (
                <RoleGate have={caps} need="operate">
                  {(blocked) => (
                    <div className="flex flex-wrap gap-2">
                      {pausedIds.length > 0 ? (
                        <>
                          <Button
                            size="sm"
                            disabled={!!blocked || bulk.isPending}
                            onClick={() => bulk.mutate({ op: "resume", ids: pausedIds })}
                          >
                            {m.queue_dlq_resume_all({ n: String(pausedIds.length) })}
                          </Button>
                          <Button
                            size="sm"
                            variant="outline"
                            disabled={!!blocked || bulk.isPending}
                            onClick={() => bulk.mutate({ op: "cancel", ids: pausedIds })}
                          >
                            {m.queue_dlq_cancel_all({ n: String(pausedIds.length) })}
                          </Button>
                        </>
                      ) : null}
                      {failedIds.length > 0 ? (
                        <Button
                          size="sm"
                          variant="outline"
                          disabled={!!blocked || bulk.isPending}
                          onClick={() => bulk.mutate({ op: "restart", ids: failedIds })}
                        >
                          {m.queue_dlq_restart_all({ n: String(failedIds.length) })}
                        </Button>
                      ) : null}
                    </div>
                  )}
                </RoleGate>
              ) : null}

              {dlq.isPending ? (
                <Skeleton className="h-24 w-full" />
              ) : rows.length === 0 ? (
                <p className="py-6 text-center text-sm text-muted-foreground">
                  {m.queue_dlq_empty()}
                </p>
              ) : (
                <div className="max-h-72 overflow-y-auto">
                  <Table>
                    <THead>
                      <TH>ID</TH>
                      <TH>Status</TH>
                      <TH>Error</TH>
                      <TH>Created</TH>
                    </THead>
                    <TBody>
                      {rows.map((r) => (
                        <TRow key={r.id}>
                          <TD priority="primary" className="font-mono text-xs whitespace-nowrap">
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
                            <StatusBadge status={r.class === "paused" ? "paused" : "failed"} />
                          </TD>
                          <TD className="max-w-xs truncate text-xs text-muted-foreground">
                            {r.failure_code ? `[${r.failure_code}] ` : ""}
                            {r.failure_message ?? "—"}
                          </TD>
                          <TD className="text-xs whitespace-nowrap">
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
            </div>
          </TabPanel>
        ) : null}
      </DialogContent>
    </Dialog>
  );
}

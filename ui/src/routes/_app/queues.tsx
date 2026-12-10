// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
// Durable ingestion queues: list, backlog, in-flight, chunks, backlog bytes, fail-closed errors;
// pause/resume (toast), delete (type the name).
// Reading: `read` or `invoke`; mutations need `operate` — a `view` or `invoke` key sees the list read-only.
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { createFileRoute, Link } from "@tanstack/react-router";
import { ListOrdered } from "lucide-react";
import { useState } from "react";
import { actionError, ConfirmDialog } from "@/components/cairn/confirm";
import { EmptyState } from "@/components/cairn/empty-state";
import { QueryError } from "@/components/cairn/query-state";
import { RoleGate } from "@/components/cairn/role-gate";
import { RowActions, RowButton, RowDelete, rowActionsCell } from "@/components/cairn/row-actions";
import { Skeleton } from "@/components/cairn/skeleton";
import { StatusBadge } from "@/components/cairn/status-badge";
import { Table, TBody, TD, TH, THead, TRow } from "@/components/cairn/table";
import { useToast } from "@/components/ui/toast";
import { ok, rest } from "@/data/api";
import { useCapabilities } from "@/data/session";
import {
  describePacing,
  formatQueueBytes,
  type IngestionQueue,
  queueRowKey,
} from "@/lib/ingestion-queue";
import { cn } from "@/lib/utils";
import { m } from "@/paraglide/messages";
import { getLocale } from "@/paraglide/runtime";

const fmt = (n: number) => new Intl.NumberFormat(getLocale()).format(n);

export const Route = createFileRoute("/_app/queues")({ component: Queues });

function Queues() {
  const qc = useQueryClient();
  const toast = useToast();
  const caps = useCapabilities();
  const list = useQuery({
    queryKey: ["queues"],
    queryFn: () => ok(rest.GET("/queues")),
    refetchInterval: 5_000,
  });
  const [confirmDelete, setConfirmDelete] = useState<IngestionQueue | null>(null);
  const done = async () => qc.invalidateQueries({ queryKey: ["queues"] });

  const togglePause = useMutation({
    mutationFn: (q: IngestionQueue) => {
      if (q.scope) {
        return q.paused
          ? ok(
              rest.POST("/scope/{scope}/queues/{name}/resume", {
                params: { path: { scope: q.scope, name: q.name } },
              }),
            )
          : ok(
              rest.POST("/scope/{scope}/queues/{name}/pause", {
                params: { path: { scope: q.scope, name: q.name } },
              }),
            );
      }
      return q.paused
        ? ok(rest.POST("/queues/{name}/resume", { params: { path: { name: q.name } } }))
        : ok(rest.POST("/queues/{name}/pause", { params: { path: { name: q.name } } }));
    },
    onSuccess: async (q) => {
      toast.add({
        title: q.paused ? m.queue_paused({ name: q.name }) : m.queue_resumed({ name: q.name }),
      });
      await done();
    },
    onError: (e) =>
      toast.add({ title: m.action_failed(), description: actionError(e), type: "error" }),
  });

  const del = useMutation({
    mutationFn: (q: IngestionQueue) =>
      q.scope
        ? ok(
            rest.DELETE("/scope/{scope}/queues/{name}", {
              params: { path: { scope: q.scope, name: q.name } },
            }),
          )
        : ok(rest.DELETE("/queues/{name}", { params: { path: { name: q.name } } })),
    onSuccess: async (_out, q) => {
      setConfirmDelete(null);
      toast.add({ title: m.queue_deleted({ name: q.name }) });
      await done();
    },
  });

  return (
    <div className="flex flex-col gap-4 p-6">
      <div className="flex items-baseline justify-between">
        <h1 className="text-xl font-semibold">{m.nav_queues()}</h1>
      </div>
      {list.isPending ? (
        <Skeleton className="h-32 w-full" />
      ) : list.isError ? (
        <QueryError error={list.error} />
      ) : list.data.queues.length === 0 ? (
        <EmptyState icon={<ListOrdered />} title={m.queues_empty()}>
          {m.queues_empty_body()}
        </EmptyState>
      ) : (
        <>
          {list.data.partial ? (
            <p role="status" className="rounded-md border border-input bg-muted px-3 py-2">
              {m.queues_partial({ nodes: list.data.missing.join(", ") })}
            </p>
          ) : null}
          <Table>
            <THead>
              <TH>{m.queue_name()}</TH>
              <TH>{m.col_target()}</TH>
              <TH>{m.queue_pacing()}</TH>
              <TH numeric>{m.queue_backlog()}</TH>
              <TH numeric>{m.queue_in_flight()}</TH>
              <TH numeric>{m.queue_bytes()}</TH>
              <TH>
                <span className="sr-only">{m.actions()}</span>
              </TH>
            </THead>
            <TBody>
              {list.data.queues.map((q) => (
                <TRow
                  key={queueRowKey(q)}
                  className={cn((q.paused || q.deleting) && "text-muted-foreground")}
                >
                  <TD priority="primary" className="font-medium whitespace-nowrap">
                    <div className="flex flex-col gap-0.5">
                      <span className="inline-flex items-center gap-2">
                        {q.name}
                        {q.scope ? (
                          <span className="rounded bg-muted px-1.5 py-0.5 text-xs font-normal text-muted-foreground">
                            {q.scope}
                          </span>
                        ) : null}
                        {q.deleting ? (
                          <StatusBadge status="cancelling" />
                        ) : q.lastError ? (
                          <StatusBadge status="failed" />
                        ) : q.paused ? (
                          <StatusBadge status="paused" />
                        ) : null}
                      </span>
                      {q.lastError ? (
                        <span className="text-xs font-normal text-destructive">{q.lastError}</span>
                      ) : null}
                    </div>
                  </TD>
                  <TD className="whitespace-nowrap">
                    <Link
                      to="/invocations"
                      search={{ service: q.target.service, handler: q.target.handler }}
                      className="hover:underline"
                    >
                      {q.target.service}/{q.target.handler}
                    </Link>
                    {q.target.key ? (
                      <span className="text-muted-foreground"> · {q.target.key}</span>
                    ) : null}
                  </TD>
                  <TD className="whitespace-nowrap text-muted-foreground">{describePacing(q)}</TD>
                  <TD numeric className="whitespace-nowrap">
                    {fmt(q.backlog)}
                    {q.chunkCount > 0 ? (
                      <span className="ml-2 text-xs text-muted-foreground">
                        {m.queue_chunks_n({ n: fmt(q.chunkCount) })}
                      </span>
                    ) : null}
                  </TD>
                  <TD priority="hidden" numeric className="whitespace-nowrap">
                    {fmt(q.inFlight)}
                    {q.maxInFlight > 0 ? (
                      <span className="text-muted-foreground"> / {fmt(q.maxInFlight)}</span>
                    ) : null}
                  </TD>
                  <TD priority="hidden" numeric className="whitespace-nowrap">
                    {formatQueueBytes(q.backlogBytes)}
                  </TD>
                  <TD priority="status" className={rowActionsCell}>
                    <RoleGate have={caps} need="operate">
                      {(blocked) =>
                        blocked ? (
                          <RowActions>
                            <span className="px-2 text-xs text-muted-foreground">{blocked}</span>
                          </RowActions>
                        ) : (
                          <RowActions>
                            <RowButton
                              onClick={() => togglePause.mutate(q)}
                              disabled={togglePause.isPending || q.deleting}
                            >
                              {q.paused ? m.queue_resume() : m.queue_pause()}
                            </RowButton>
                            <RowDelete
                              label={`${m.queue_delete()} ${q.name}`}
                              title={m.queue_delete()}
                              onClick={() => setConfirmDelete(q)}
                            />
                          </RowActions>
                        )
                      }
                    </RoleGate>
                  </TD>
                </TRow>
              ))}
            </TBody>
          </Table>
        </>
      )}
      {confirmDelete ? (
        <ConfirmDialog
          open
          onOpenChange={(o) => {
            if (!o) {
              setConfirmDelete(null);
              del.reset();
            }
          }}
          title={m.queue_delete()}
          description={m.queue_delete_body({ name: confirmDelete.name })}
          confirmLabel={m.queue_delete()}
          destructive
          typeToConfirm={confirmDelete.name}
          busy={del.isPending}
          error={del.isError ? actionError(del.error) : null}
          onConfirm={() => del.mutate(confirmDelete)}
        />
      ) : null}
    </div>
  );
}

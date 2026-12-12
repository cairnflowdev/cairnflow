// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
// Test-enqueue dialog for a durable ingestion queue: JSON editor with localStorage recall
// plus live-synced TypeScript SDK and cURL snippet tabs.
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { actionError } from "@/components/cairn/confirm";
import { CopyButton } from "@/components/cairn/copy-button";
import { TabPanel, Tabs } from "@/components/cairn/tabs";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Textarea } from "@/components/ui/textarea";
import { useToast } from "@/components/ui/toast";
import { ok, rest } from "@/data/api";
import type { components } from "@/data/api.gen";
import {
  buildEnqueueCurlSnippet,
  buildEnqueueSdkSnippet,
  type IngestionQueue,
  parseHeaderLines,
} from "@/lib/ingestion-queue";
import { m } from "@/paraglide/messages";

type QueueMessage = components["schemas"]["QueueMessage"];
type EnqueueTab = "json" | "sdk" | "curl";

function storageKey(q: IngestionQueue): string {
  return `cairn:queue-enqueue:${q.scope ?? ""}/${q.name}`;
}

export function QueueEnqueueDialog({
  queue,
  onClose,
}: {
  queue: IngestionQueue;
  onClose: () => void;
}) {
  const qc = useQueryClient();
  const toast = useToast();
  const [tab, setTab] = useState<EnqueueTab>("json");
  const [rawBody, setRawBody] = useState(() => {
    try {
      return localStorage.getItem(storageKey(queue)) ?? '{\n  "example": true\n}';
    } catch {
      return '{\n  "example": true\n}';
    }
  });
  const [itemKey, setItemKey] = useState(queue.target.key ?? "");
  const [headersRaw, setHeadersRaw] = useState("");
  const [idempotencyKey, setIdempotencyKey] = useState("");
  const [parseErr, setParseErr] = useState<string | null>(null);

  const parsedPreview = useMemo<{ messages: QueueMessage[]; error: string | null }>(() => {
    try {
      const parsed = JSON.parse(rawBody);
      const headers = parseHeaderLines(headersRaw);
      const hasHeaders = Object.keys(headers).length > 0;
      const items = Array.isArray(parsed) ? parsed : [parsed];
      const messages: QueueMessage[] = items.map((body) => ({
        body,
        ...(itemKey.trim() ? { key: itemKey.trim() } : {}),
        ...(hasHeaders ? { headers } : {}),
      }));
      return { messages, error: null };
    } catch (e) {
      return { messages: [], error: (e as Error).message };
    }
  }, [rawBody, itemKey, headersRaw]);

  const sdkSnippet = useMemo(
    () =>
      buildEnqueueSdkSnippet({
        name: queue.name,
        scope: queue.scope,
        messages: parsedPreview.messages,
        idempotencyKey: idempotencyKey.trim() || undefined,
      }),
    [queue.name, queue.scope, parsedPreview.messages, idempotencyKey],
  );

  const curlSnippet = useMemo(
    () =>
      buildEnqueueCurlSnippet({
        name: queue.name,
        scope: queue.scope,
        messages: parsedPreview.messages,
        idempotencyKey: idempotencyKey.trim() || undefined,
      }),
    [queue.name, queue.scope, parsedPreview.messages, idempotencyKey],
  );

  const send = useMutation({
    mutationFn: (messages: QueueMessage[]) => {
      const idemp = idempotencyKey.trim() || undefined;
      const body = { messages, ...(idemp ? { idempotencyKey: idemp } : {}) };
      const header = idemp ? { "Idempotency-Key": idemp } : undefined;
      return queue.scope
        ? ok(
            rest.POST("/scope/{scope}/queues/{name}/messages", {
              params: { path: { scope: queue.scope, name: queue.name }, header },
              body,
            }),
          )
        : ok(
            rest.POST("/queues/{name}/messages", {
              params: { path: { name: queue.name }, header },
              body,
            }),
          );
    },
    onSuccess: async (ack) => {
      try {
        localStorage.setItem(storageKey(queue), rawBody);
      } catch {
        // Ignore storage quota / private mode failures.
      }
      toast.add({
        title: m.queue_enqueued({
          start: String(ack.startSeq),
          end: String(ack.endSeq),
          tail: String(ack.tailSeq),
        }),
      });
      await qc.invalidateQueries({ queryKey: ["queues"] });
      onClose();
    },
  });

  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>{m.queue_enqueue_title({ name: queue.name })}</DialogTitle>
        </DialogHeader>

        <Tabs<EnqueueTab>
          id="queue-enqueue"
          label={m.queue_enqueue()}
          value={tab}
          onChange={setTab}
          options={[
            { value: "json", label: m.queue_tab_json() },
            { value: "sdk", label: m.queue_tab_sdk() },
            { value: "curl", label: m.queue_tab_curl() },
          ]}
        />

        {tab === "json" ? (
          <TabPanel id="queue-enqueue" value="json">
            <form
              id="queue-enqueue-form"
              className="flex flex-col gap-3 pt-3"
              onSubmit={(e) => {
                e.preventDefault();
                if (parsedPreview.error || parsedPreview.messages.length === 0) {
                  setParseErr(parsedPreview.error ?? "Provide at least one JSON item");
                  return;
                }
                setParseErr(null);
                send.mutate(parsedPreview.messages);
              }}
            >
              <div className="flex flex-col gap-1">
                <Label htmlFor="qe-body">{m.queue_enqueue_body()}</Label>
                <Textarea
                  id="qe-body"
                  rows={7}
                  className="font-mono text-xs"
                  value={rawBody}
                  onChange={(e) => setRawBody(e.target.value)}
                  spellCheck={false}
                />
              </div>

              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <div className="flex flex-col gap-1">
                  <Label htmlFor="qe-key">{m.schedule_key()}</Label>
                  <Input
                    id="qe-key"
                    value={itemKey}
                    onChange={(e) => setItemKey(e.target.value)}
                    required={
                      ((queue.debounceMs ?? 0) > 0 || Boolean(queue.singletonMode)) &&
                      !queue.target.key
                    }
                    placeholder={
                      ((queue.debounceMs ?? 0) > 0 || Boolean(queue.singletonMode)) &&
                      !queue.target.key
                        ? "doc-42 (required)"
                        : "optional"
                    }
                    spellCheck={false}
                  />
                  {((queue.debounceMs ?? 0) > 0 || Boolean(queue.singletonMode)) &&
                  !queue.target.key ? (
                    <p className="text-xs text-muted-foreground">
                      {m.queue_enqueue_key_required()}
                    </p>
                  ) : null}
                </div>
                <div className="flex flex-col gap-1">
                  <Label htmlFor="qe-idemp">{m.queue_enqueue_idemp()}</Label>
                  <Input
                    id="qe-idemp"
                    value={idempotencyKey}
                    onChange={(e) => setIdempotencyKey(e.target.value)}
                    placeholder="optional — provide to deduplicate retries"
                    spellCheck={false}
                  />
                </div>
              </div>

              <div className="flex flex-col gap-1">
                <Label htmlFor="qe-headers">{m.queue_enqueue_headers()}</Label>
                <Textarea
                  id="qe-headers"
                  rows={2}
                  className="font-mono text-xs"
                  value={headersRaw}
                  onChange={(e) => setHeadersRaw(e.target.value)}
                  placeholder="x-source: console"
                  spellCheck={false}
                />
              </div>

              {parseErr ? (
                <p role="alert" className="text-sm text-destructive">
                  {parseErr}
                </p>
              ) : null}
              {send.isError ? (
                <p role="alert" className="text-sm text-destructive">
                  {actionError(send.error)}
                </p>
              ) : null}
            </form>
          </TabPanel>
        ) : null}

        {tab === "sdk" ? (
          <TabPanel id="queue-enqueue" value="sdk">
            <div className="flex flex-col gap-2 pt-3">
              <div className="flex justify-end">
                <CopyButton value={sdkSnippet} label="SDK snippet" />
              </div>
              <pre className="overflow-x-auto rounded-md border border-border bg-muted p-3 font-mono text-xs">
                {sdkSnippet}
              </pre>
            </div>
          </TabPanel>
        ) : null}

        {tab === "curl" ? (
          <TabPanel id="queue-enqueue" value="curl">
            <div className="flex flex-col gap-2 pt-3">
              <div className="flex justify-end">
                <CopyButton value={curlSnippet} label="cURL command" />
              </div>
              <pre className="overflow-x-auto rounded-md border border-border bg-muted p-3 font-mono text-xs">
                {curlSnippet}
              </pre>
            </div>
          </TabPanel>
        ) : null}

        <DialogFooter>
          <Button type="button" variant="outline" onClick={onClose}>
            {tab === "json" ? m.confirm_cancel() : m.bulk_close()}
          </Button>
          {tab === "json" ? (
            <Button
              type="submit"
              form="queue-enqueue-form"
              disabled={
                send.isPending || !!parsedPreview.error || parsedPreview.messages.length === 0
              }
            >
              {m.queue_enqueue_send()}
            </Button>
          ) : null}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

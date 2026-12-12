// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
// Create / edit a durable ingestion queue (`PUT [/scope/{scope}]/queues/{name}`)
// with one-click pacing presets and scoped maxInFlight guidance.
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { Checkbox } from "@/components/cairn/checkbox";
import { actionError } from "@/components/cairn/confirm";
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
import { NativeSelect } from "@/components/ui/native-select";
import { useToast } from "@/components/ui/toast";
import { ok, rest } from "@/data/api";
import type { components } from "@/data/api.gen";
import { type IngestionQueue, QUEUE_PRESETS } from "@/lib/ingestion-queue";
import { m } from "@/paraglide/messages";

type QueueSpec = components["schemas"]["QueueSpec"];

export function QueueForm({ initial, onClose }: { initial?: IngestionQueue; onClose: () => void }) {
  const qc = useQueryClient();
  const toast = useToast();
  const services = useQuery({
    queryKey: ["services"],
    queryFn: () => ok(rest.GET("/services")),
    retry: false,
  });

  const [name, setName] = useState(initial?.name ?? "");
  const [scope, setScope] = useState(initial?.scope ?? "");
  const [service, setService] = useState(initial?.target.service ?? "");
  const [handler, setHandler] = useState(initial?.target.handler ?? "");
  const [key, setKey] = useState(initial?.target.key ?? "");
  const [ratePerSec, setRatePerSec] = useState(String(initial?.ratePerSec ?? 0));
  const [burst, setBurst] = useState(String(initial?.burst ?? 0));
  const [rateUnit, setRateUnit] = useState<"invocations" | "messages">(
    initial?.rateUnit ?? "invocations",
  );
  const [batchSize, setBatchSize] = useState(String(initial?.batchSize ?? 1));
  const [batchWindowMs, setBatchWindowMs] = useState(String(initial?.batchWindowMs ?? 0));
  const [maxInFlight, setMaxInFlight] = useState(String(initial?.maxInFlight ?? 0));
  const [maxBacklogMib, setMaxBacklogMib] = useState(
    initial && initial.maxBacklogBytes > 0
      ? String(Number((initial.maxBacklogBytes / (1024 * 1024)).toFixed(4)))
      : "0",
  );
  const [maxBacklogDirty, setMaxBacklogDirty] = useState(false);
  const [debounceMs, setDebounceMs] = useState(String(initial?.debounceMs ?? 0));
  const [debounceMaxWaitMs, setDebounceMaxWaitMs] = useState(
    String(initial?.debounceMaxWaitMs ?? 0),
  );
  const [singletonMode, setSingletonMode] = useState<"" | "skip" | "cancel">(
    initial?.singletonMode ?? "",
  );
  const [limitKey, setLimitKey] = useState(initial?.limitKey ?? "");
  const [deadLetterQueue, setDeadLetterQueue] = useState(initial?.deadLetterQueue ?? "");
  const [onFailure, setOnFailure] = useState(() => {
    const t = initial?.onFailure;
    if (!t) return "";
    return t.key ? `${t.service}/${t.handler}:${t.key}` : `${t.service}/${t.handler}`;
  });
  const [onFailureErr, setOnFailureErr] = useState<string | null>(null);
  const [paused, setPaused] = useState(false);

  const list = services.data ?? [];
  const svc = list.find((s) => s.name === service);
  const handlers = svc?.handlers.map((h) => h.name) ?? [];
  const keyed = svc ? svc.ty !== "service" : key !== "";

  const applyPreset = (preset: keyof typeof QUEUE_PRESETS) => {
    const p = QUEUE_PRESETS[preset];
    setRatePerSec(p.ratePerSec);
    setBurst(p.burst);
    setRateUnit(p.rateUnit);
    setBatchSize(p.batchSize);
    setBatchWindowMs(p.batchWindowMs);
    setDebounceMs(p.debounceMs);
    setDebounceMaxWaitMs(p.debounceMaxWaitMs);
    if (Number(p.batchSize) > 1) {
      setSingletonMode("");
    }
  };

  const save = useMutation({
    mutationFn: ({ qName, qScope, spec }: { qName: string; qScope: string; spec: QueueSpec }) =>
      qScope
        ? ok(
            rest.PUT("/scope/{scope}/queues/{name}", {
              params: { path: { scope: qScope, name: qName } },
              body: spec,
            }),
          )
        : ok(rest.PUT("/queues/{name}", { params: { path: { name: qName } }, body: spec })),
    onSuccess: async () => {
      toast.add({ title: m.queue_saved({ name: name.trim() }) });
      await qc.invalidateQueries({ queryKey: ["queues"] });
      onClose();
    },
  });

  const parsedMaxInFlight = Math.max(0, Math.floor(Number(maxInFlight) || 0));
  const parsedBatchSize = Math.max(1, Math.min(1000, Math.floor(Number(batchSize) || 1)));
  const parsedBatchWindow = Math.max(0, Math.floor(Number(batchWindowMs) || 0));
  const parsedDebounceMs = Math.max(0, Math.floor(Number(debounceMs) || 0));
  const parsedDebounceMaxWait = Math.max(0, Math.floor(Number(debounceMaxWaitMs) || 0));
  const maxDebounceMs = 86_400_000;
  const scopeMissing = (parsedMaxInFlight > 0 || singletonMode !== "") && scope.trim() === "";
  const debounceRangeErr =
    parsedDebounceMs > 0 && (parsedDebounceMs < 100 || parsedDebounceMs > maxDebounceMs);
  const debounceMaxWaitErr =
    parsedDebounceMs > 0 &&
    parsedDebounceMaxWait > 0 &&
    (parsedDebounceMaxWait < parsedDebounceMs || parsedDebounceMaxWait > maxDebounceMs);
  const coalesceBatchErr =
    ((parsedDebounceMs > 0 || singletonMode !== "") && parsedBatchSize > 1) ||
    (parsedDebounceMs > 0 && parsedBatchWindow > 0);
  const cancelInFlightErr = singletonMode === "cancel" && parsedMaxInFlight > 0;
  const hasValidationErr =
    scopeMissing || debounceRangeErr || debounceMaxWaitErr || coalesceBatchErr || cancelInFlightErr;

  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>
            {initial ? m.queue_edit({ name: initial.name }) : m.queue_new()}
          </DialogTitle>
        </DialogHeader>

        <div className="flex flex-wrap items-center gap-2 border-b border-border pb-3">
          <span className="text-xs font-medium text-muted-foreground">{m.queue_presets()}:</span>
          <Button type="button" size="sm" variant="outline" onClick={() => applyPreset("llm")}>
            {m.queue_preset_llm()}
          </Button>
          <Button type="button" size="sm" variant="outline" onClick={() => applyPreset("batch")}>
            {m.queue_preset_batch()}
          </Button>
          <Button type="button" size="sm" variant="outline" onClick={() => applyPreset("webhook")}>
            {m.queue_preset_webhook()}
          </Button>
          <Button type="button" size="sm" variant="outline" onClick={() => applyPreset("debounce")}>
            {m.queue_preset_debounce()}
          </Button>
        </div>

        <form
          className="grid grid-cols-[10rem_minmax(0,1fr)] items-start gap-x-3 gap-y-3 [&>label]:min-h-8"
          onSubmit={(e) => {
            e.preventDefault();
            if (hasValidationErr) return;
            const qName = name.trim();
            const qScope = scope.trim();
            const rate = Math.max(0, Math.floor(Number(ratePerSec) || 0));
            const b = Math.max(0, Math.floor(Number(burst) || 0));
            const bs = Math.max(1, Math.min(1000, Math.floor(Number(batchSize) || 1)));
            const bw = Math.max(0, Math.floor(Number(batchWindowMs) || 0));
            const mif = Math.max(0, Math.floor(Number(maxInFlight) || 0));
            const mbb =
              initial && !maxBacklogDirty
                ? initial.maxBacklogBytes
                : Math.max(0, Math.round((Number(maxBacklogMib) || 0) * 1024 * 1024));
            const dlq = deadLetterQueue.trim();
            const rawOnFailure = onFailure.trim();
            let parsedOnFailure: QueueSpec["onFailure"];
            if (rawOnFailure) {
              const slash = rawOnFailure.indexOf("/");
              const svcPart = slash > 0 ? rawOnFailure.slice(0, slash) : "";
              const restPart = slash > 0 ? rawOnFailure.slice(slash + 1) : "";
              const colon = restPart.indexOf(":");
              const hPart = colon >= 0 ? restPart.slice(0, colon) : restPart;
              const kPart = colon >= 0 ? restPart.slice(colon + 1) : "";
              if (!svcPart || !hPart || hPart.includes("/") || (colon >= 0 && !kPart)) {
                setOnFailureErr(m.queue_on_failure_invalid());
                return;
              }
              parsedOnFailure = {
                service: svcPart,
                handler: hPart,
                ...(kPart ? { key: kPart } : {}),
              };
            }
            setOnFailureErr(null);
            const spec: QueueSpec = {
              target: {
                service: service.trim(),
                handler: handler.trim(),
                ...(key.trim() ? { key: key.trim() } : {}),
              },
              ratePerSec: rate,
              ...(b > 0 ? { burst: b } : {}),
              rateUnit,
              batchSize: bs,
              batchWindowMs: bw,
              maxInFlight: mif,
              maxBacklogBytes: mbb,
              debounceMs: parsedDebounceMs,
              debounceMaxWaitMs: parsedDebounceMs > 0 ? parsedDebounceMaxWait : 0,
              ...(singletonMode ? { singletonMode } : {}),
              ...(limitKey.trim() ? { limitKey: limitKey.trim() } : {}),
              ...(dlq ? { deadLetterQueue: dlq } : {}),
              ...(parsedOnFailure ? { onFailure: parsedOnFailure } : {}),
              ...(!initial && paused ? { paused: true } : {}),
            };
            save.mutate({ qName, qScope, spec });
          }}
        >
          <Label htmlFor="q-name">{m.queue_name()}</Label>
          <Input
            id="q-name"
            value={name}
            onChange={(e) => setName(e.target.value)}
            disabled={!!initial}
            required
            placeholder="enrich-docs"
            spellCheck={false}
          />

          <Label htmlFor="q-scope">{m.queue_scope()}</Label>
          <div className="flex flex-col gap-1">
            <Input
              id="q-scope"
              value={scope}
              onChange={(e) => setScope(e.target.value)}
              disabled={!!initial}
              placeholder="llm"
              spellCheck={false}
            />
            <p className="text-xs text-muted-foreground">{m.queue_scope_hint()}</p>
          </div>

          <Label htmlFor="q-service">{m.col_service()}</Label>
          <NativeSelect
            id="q-service"
            value={service}
            onChange={(e) => {
              setService(e.target.value);
              setHandler(list.find((x) => x.name === e.target.value)?.handlers[0]?.name ?? "");
            }}
            required
          >
            <option value="" disabled>
              {m.schedule_choose_service()}
            </option>
            {service && !svc ? <option value={service}>{service}</option> : null}
            {list.map((x) => (
              <option key={x.name} value={x.name}>
                {x.name}
              </option>
            ))}
          </NativeSelect>

          <Label htmlFor="q-handler">{m.filter_handler()}</Label>
          <NativeSelect
            id="q-handler"
            value={handler}
            onChange={(e) => setHandler(e.target.value)}
            disabled={!service}
            required
          >
            {handler && !handlers.includes(handler) ? (
              <option value={handler}>{handler}</option>
            ) : null}
            {handlers.map((h) => (
              <option key={h} value={h}>
                {h}
              </option>
            ))}
          </NativeSelect>

          {keyed ? (
            <>
              <Label htmlFor="q-key">{m.schedule_key()}</Label>
              <Input
                id="q-key"
                value={key}
                onChange={(e) => setKey(e.target.value)}
                placeholder="default-key (optional per-item override)"
                spellCheck={false}
              />
            </>
          ) : null}

          <Label htmlFor="q-rate">{m.queue_rate()}</Label>
          <div className="grid grid-cols-3 gap-2">
            <Input
              id="q-rate"
              type="number"
              min={0}
              value={ratePerSec}
              onChange={(e) => setRatePerSec(e.target.value)}
            />
            <Input
              aria-label={m.queue_burst()}
              type="number"
              min={0}
              value={burst}
              onChange={(e) => setBurst(e.target.value)}
              placeholder={m.queue_burst()}
            />
            <NativeSelect
              aria-label={m.queue_rate_unit()}
              value={rateUnit}
              onChange={(e) => setRateUnit(e.target.value as "invocations" | "messages")}
            >
              <option value="invocations">{m.queue_unit_invocations()}</option>
              <option value="messages">{m.queue_unit_messages()}</option>
            </NativeSelect>
          </div>

          <Label htmlFor="q-batch">{m.queue_batch_size()}</Label>
          <div className="grid grid-cols-2 gap-2">
            <Input
              id="q-batch"
              type="number"
              min={1}
              max={1000}
              value={batchSize}
              onChange={(e) => setBatchSize(e.target.value)}
            />
            <Input
              aria-label={m.queue_batch_window()}
              type="number"
              min={0}
              value={batchWindowMs}
              onChange={(e) => setBatchWindowMs(e.target.value)}
              placeholder={m.queue_batch_window()}
            />
          </div>

          <Label htmlFor="q-inflight">{m.queue_max_in_flight()}</Label>
          <div className="flex flex-col gap-1">
            <div className="grid grid-cols-2 gap-2">
              <Input
                id="q-inflight"
                type="number"
                min={0}
                value={maxInFlight}
                onChange={(e) => setMaxInFlight(e.target.value)}
              />
              <Input
                aria-label={m.queue_max_backlog_mib()}
                type="number"
                min={0}
                step="any"
                value={maxBacklogMib}
                onChange={(e) => {
                  setMaxBacklogMib(e.target.value);
                  setMaxBacklogDirty(true);
                }}
                placeholder={m.queue_max_backlog_mib()}
              />
            </div>
            {parsedMaxInFlight > 0 && scope.trim() === "" ? (
              <p role="alert" className="text-xs text-destructive">
                {m.queue_scope_hint()}
              </p>
            ) : null}
          </div>

          <Label htmlFor="q-debounce">{m.queue_debounce_field()}</Label>
          <div className="flex flex-col gap-1">
            <div className="grid grid-cols-2 gap-2">
              <Input
                id="q-debounce"
                type="number"
                min={0}
                max={maxDebounceMs}
                value={debounceMs}
                onChange={(e) => {
                  const v = e.target.value;
                  setDebounceMs(v);
                  if (Math.max(0, Math.floor(Number(v) || 0)) === 0) {
                    setDebounceMaxWaitMs("0");
                  }
                }}
                placeholder="0"
              />
              <Input
                aria-label={m.queue_debounce_max_wait()}
                type="number"
                min={0}
                max={maxDebounceMs}
                value={debounceMaxWaitMs}
                disabled={parsedDebounceMs === 0}
                onChange={(e) => setDebounceMaxWaitMs(e.target.value)}
                placeholder={`${m.queue_debounce_max_wait()} (${m.queue_debounce_auto()})`}
              />
            </div>
            {debounceRangeErr ? (
              <p role="alert" className="text-xs text-destructive">
                {m.queue_debounce_min_err()}
              </p>
            ) : null}
            {debounceMaxWaitErr ? (
              <p role="alert" className="text-xs text-destructive">
                {m.queue_debounce_max_wait_err()}
              </p>
            ) : null}
            {coalesceBatchErr ? (
              <p role="alert" className="text-xs text-destructive">
                {m.queue_coalesce_batch_err()}
              </p>
            ) : null}
          </div>

          <Label htmlFor="q-singleton">{m.queue_singleton_field()}</Label>
          <div className="flex flex-col gap-1">
            <NativeSelect
              id="q-singleton"
              value={singletonMode}
              onChange={(e) => setSingletonMode(e.target.value as "" | "skip" | "cancel")}
            >
              <option value="">{m.queue_singleton_off()}</option>
              <option value="skip">{m.queue_singleton_skip()}</option>
              <option value="cancel">{m.queue_singleton_cancel()}</option>
            </NativeSelect>
            {singletonMode !== "" && scope.trim() === "" ? (
              <p role="alert" className="text-xs text-destructive">
                {m.queue_singleton_scope_err()}
              </p>
            ) : null}
            {cancelInFlightErr ? (
              <p role="alert" className="text-xs text-destructive">
                {m.queue_singleton_cancel_inflight_err()}
              </p>
            ) : null}
          </div>

          <Label htmlFor="q-limit-key">{m.queue_limit_key()}</Label>
          <Input
            id="q-limit-key"
            value={limitKey}
            onChange={(e) => setLimitKey(e.target.value)}
            placeholder="optional"
            spellCheck={false}
          />

          <Label htmlFor="q-dlq">{m.queue_dlq_field()}</Label>
          <Input
            id="q-dlq"
            value={deadLetterQueue}
            onChange={(e) => setDeadLetterQueue(e.target.value)}
            placeholder="orders-dlq (optional)"
            spellCheck={false}
          />

          <Label htmlFor="q-on-failure">{m.queue_on_failure_field()}</Label>
          <div className="flex flex-col gap-1">
            <Input
              id="q-on-failure"
              value={onFailure}
              onChange={(e) => {
                setOnFailure(e.target.value);
                setOnFailureErr(null);
              }}
              placeholder="Alerts/onFailed or Alerts/onFailed:key (optional)"
              spellCheck={false}
            />
            {onFailureErr ? (
              <p role="alert" className="text-xs text-destructive">
                {onFailureErr}
              </p>
            ) : null}
          </div>

          {!initial ? (
            <>
              <span />
              <Checkbox checked={paused} onCheckedChange={setPaused}>
                {m.queue_start_paused()}
              </Checkbox>
            </>
          ) : null}

          {save.isError ? (
            <p role="alert" className="col-span-2 text-sm text-destructive">
              {actionError(save.error)}
            </p>
          ) : null}

          <DialogFooter className="col-span-2 mt-2">
            <Button type="button" variant="outline" onClick={onClose}>
              {m.confirm_cancel()}
            </Button>
            <Button type="submit" disabled={save.isPending || hasValidationErr}>
              {m.schedule_save()}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

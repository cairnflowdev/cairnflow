// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
import { describe, expect, it } from "vitest";
import {
  buildEnqueueCurlSnippet,
  buildEnqueueSdkSnippet,
  describePacing,
  formatQueueBytes,
  parseHeaderLines,
  queueRowKey,
} from "./ingestion-queue";

describe("ingestion-queue helpers", () => {
  it("formats byte counts cleanly", () => {
    expect(formatQueueBytes(0)).toBe("0 B");
    expect(formatQueueBytes(512)).toBe("512 B");
    expect(formatQueueBytes(2048)).toBe("2.0 KiB");
    expect(formatQueueBytes(10 * 1024 * 1024)).toBe("10.0 MiB");
    expect(formatQueueBytes(1024 ** 3)).toBe("1.0 GiB");
  });

  it("summarizes rate, batch size, and maxInFlight", () => {
    expect(
      describePacing({ ratePerSec: 0, rateUnit: "invocations", batchSize: 1, maxInFlight: 0 }),
    ).toBe("unlimited");
    expect(
      describePacing({ ratePerSec: 50, rateUnit: "invocations", batchSize: 25, maxInFlight: 10 }),
    ).toBe("50 inv/s · batch 25 · max 10 in-flight");
    expect(
      describePacing({ ratePerSec: 500, rateUnit: "messages", batchSize: 1, maxInFlight: 0 }),
    ).toBe("500 msg/s");
    expect(
      describePacing({
        ratePerSec: 0,
        rateUnit: "invocations",
        batchSize: 1,
        maxInFlight: 0,
        debounceMs: 2000,
        singletonMode: "cancel",
      }),
    ).toBe("unlimited · debounce 2s · singleton cancel");
    expect(
      describePacing({
        ratePerSec: 10,
        rateUnit: "invocations",
        batchSize: 1,
        maxInFlight: 0,
        debounceMs: 250,
        singletonMode: "skip",
      }),
    ).toBe("10 inv/s · debounce 250ms · singleton skip");
  });

  it("builds unique row keys", () => {
    expect(queueRowKey({ id: "abc", name: "jobs" })).toBe("abc");
    expect(queueRowKey({ id: "", name: "jobs", scope: "s1" })).toBe("s1/jobs");
  });

  it("parses header lines and rejects malformed input", () => {
    expect(parseHeaderLines("x-source: github\nx-env=prod\n")).toEqual({
      "x-source": "github",
      "x-env": "prod",
    });
    expect(parseHeaderLines("")).toEqual({});
    expect(() => parseHeaderLines("bad-line")).toThrow();
  });

  it("generates live SDK and cURL enqueue snippets", () => {
    const sdk = buildEnqueueSdkSnippet({
      name: "enrich",
      scope: "llm",
      messages: [{ body: { id: 1 } }],
      idempotencyKey: "req-1",
    });
    expect(sdk).toContain('c.queue("enrich", { scope: "llm" })');
    expect(sdk).toContain('idempotencyKey: "req-1"');

    const curl = buildEnqueueCurlSnippet({
      name: "enrich",
      scope: "llm",
      messages: [{ body: { id: 1 } }],
      idempotencyKey: "req-1",
    });
    expect(curl).toContain("/scope/llm/queues/enrich/messages");
    expect(curl).toContain("Idempotency-Key: req-1");
  });
});

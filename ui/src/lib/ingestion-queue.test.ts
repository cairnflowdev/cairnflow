// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
import { describe, expect, it } from "vitest";
import { describePacing, formatQueueBytes, queueRowKey } from "./ingestion-queue";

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
  });

  it("builds unique row keys", () => {
    expect(queueRowKey({ id: "abc", name: "jobs" })).toBe("abc");
    expect(queueRowKey({ id: "", name: "jobs", scope: "s1" })).toBe("s1/jobs");
  });
});

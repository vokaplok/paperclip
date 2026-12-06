import { describe, expect, it } from "vitest";
import {
  planAgentWaitExtension,
  reconcileAgentWaitStatus,
  resolveGatewayRunTimeoutSeconds,
  resolveSessionKey,
} from "./execute.js";

describe("reconcileAgentWaitStatus", () => {
  it("treats OpenClaw's observed error/completed wait payload as successful", () => {
    expect(
      reconcileAgentWaitStatus({
        runId: "run-123",
        status: "error",
        error: "completed",
      }),
    ).toBe("ok");
  });

  it("normalizes completion reason casing and whitespace", () => {
    expect(reconcileAgentWaitStatus({ status: "ERROR", error: " Completed " })).toBe("ok");
  });

  it("preserves genuine wait errors", () => {
    expect(
      reconcileAgentWaitStatus({
        status: "error",
        error: "Transcript compaction timed out",
      }),
    ).toBe("error");
  });

  it("does not infer success from completed text on a timeout", () => {
    expect(reconcileAgentWaitStatus({ status: "timeout", error: "completed" })).toBe(
      "timeout",
    );
  });
});

describe("planAgentWaitExtension", () => {
  const base = { waitTimeoutMs: 1_200_000, maxWaitTimeoutMs: 3_600_000 };

  it("extends when the run emitted events during the window", () => {
    expect(planAgentWaitExtension({ ...base, runEventsInWindow: 4, requestedWaitMs: 1_200_000 })).toEqual({
      extend: true,
      nextWaitMs: 1_200_000,
    });
  });

  it("stops when no run event arrived during the window", () => {
    expect(planAgentWaitExtension({ ...base, runEventsInWindow: 0, requestedWaitMs: 1_200_000 })).toEqual({
      extend: false,
      reason: "no_run_activity",
    });
  });

  it("caps the next wait at the remaining budget and stops at the ceiling", () => {
    expect(planAgentWaitExtension({ ...base, runEventsInWindow: 1, requestedWaitMs: 3_000_000 })).toEqual({
      extend: true,
      nextWaitMs: 600_000,
    });
    expect(planAgentWaitExtension({ ...base, runEventsInWindow: 1, requestedWaitMs: 3_600_000 })).toEqual({
      extend: false,
      reason: "max_wait_reached",
    });
  });
});

describe("resolveSessionKey", () => {
  it("prefixes run-scoped session keys with the configured agent", () => {
    expect(
      resolveSessionKey({
        strategy: "run",
        configuredSessionKey: null,
        agentId: "meridian",
        runId: "run-123",
        issueId: null,
      }),
    ).toBe("agent:meridian:paperclip:run:run-123");
  });

  it("prefixes issue-scoped session keys with the configured agent", () => {
    expect(
      resolveSessionKey({
        strategy: "issue",
        configuredSessionKey: null,
        agentId: "meridian",
        runId: "run-123",
        issueId: "issue-456",
      }),
    ).toBe("agent:meridian:paperclip:issue:issue-456");
  });

  it("prefixes fixed session keys with the configured agent", () => {
    expect(
      resolveSessionKey({
        strategy: "fixed",
        configuredSessionKey: "paperclip",
        agentId: "meridian",
        runId: "run-123",
        issueId: null,
      }),
    ).toBe("agent:meridian:paperclip");
  });

  it("does not double-prefix an already-routed session key", () => {
    expect(
      resolveSessionKey({
        strategy: "fixed",
        configuredSessionKey: "agent:meridian:paperclip",
        agentId: "meridian",
        runId: "run-123",
        issueId: null,
      }),
    ).toBe("agent:meridian:paperclip");
  });
});

describe("resolveGatewayRunTimeoutSeconds", () => {
  it("sends the gateway run timeout in seconds, a minute past the wait ceiling", () => {
    expect(resolveGatewayRunTimeoutSeconds(3_600_000)).toBe(3660);
    expect(resolveGatewayRunTimeoutSeconds(1_200_000)).toBe(1260);
  });

  it("rounds a sub-second ceiling up instead of down", () => {
    expect(resolveGatewayRunTimeoutSeconds(1_500)).toBe(62);
  });
});

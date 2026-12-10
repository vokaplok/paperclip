import { describe, expect, it } from "vitest";
import {
  buildWakeText,
  planAgentWaitExtension,
  reconcileAgentWaitStatus,
  resolveGatewayRunTimeoutSeconds,
  resolvePaperclipApiKeyEnvVar,
  resolveSessionKey,
  scrubSecretFromText,
  type WakePayload,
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

  it("extends a silent window while a tool call is still running (OPE-1375)", () => {
    expect(
      planAgentWaitExtension({ ...base, runEventsInWindow: 0, openToolCalls: 1, requestedWaitMs: 1_200_000 }),
    ).toEqual({ extend: true, nextWaitMs: 1_200_000 });
    expect(
      planAgentWaitExtension({ ...base, runEventsInWindow: 0, openToolCalls: 0, requestedWaitMs: 1_200_000 }),
    ).toEqual({ extend: false, reason: "no_run_activity" });
  });

  it("stops at the ceiling even with a tool call still running (OPE-1375)", () => {
    expect(
      planAgentWaitExtension({ ...base, runEventsInWindow: 0, openToolCalls: 2, requestedWaitMs: 3_600_000 }),
    ).toEqual({ extend: false, reason: "max_wait_reached" });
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

describe("wake text API key delivery (OPE-1330)", () => {
  const key = "pcp_0123456789abcdef0123456789abcdef0123456789abcdef";
  const payload: WakePayload = {
    runId: "run-1",
    agentId: "agent-1",
    companyId: "company-1",
    taskId: "issue-1",
    issueId: "issue-1",
    wakeReason: "issue_assigned",
    wakeCommentId: null,
    approvalId: null,
    approvalStatus: null,
    issueIds: [],
  };
  const env = {
    PAPERCLIP_RUN_ID: "run-1",
    PAPERCLIP_AGENT_ID: "agent-1",
    PAPERCLIP_COMPANY_ID: "company-1",
    PAPERCLIP_API_URL: "http://127.0.0.1:3100/",
    PAPERCLIP_API_KEY: key,
    PAPERCLIP_TASK_ID: "issue-1",
  };

  it("never writes the key value and names the per-agent env var", () => {
    const text = buildWakeText(payload, env, "", { mode: "env", envVar: "PAPERCLIP_API_KEY_OPS_ENGINEER" });
    expect(text).not.toContain("pcp_");
    expect(text).not.toMatch(/^PAPERCLIP_API_KEY=/m);
    expect(text).toContain('export PAPERCLIP_API_KEY="${PAPERCLIP_API_KEY_OPS_ENGINEER:-$PAPERCLIP_API_KEY}"');
    expect(text).toContain("PAPERCLIP_RUN_ID=run-1");
    expect(text).not.toContain("the token you saved after claim-api-key");
  });

  it("defaults to env delivery when no delivery is passed", () => {
    const text = buildWakeText(payload, env, "");
    expect(text).not.toContain(key);
    expect(text).toContain("PAPERCLIP_API_KEY is already in your shell environment");
    expect(text).not.toContain("export PAPERCLIP_API_KEY=");
  });

  it("writes the key only on the explicit inline escape hatch", () => {
    const text = buildWakeText(payload, env, "", { mode: "inline" });
    expect(text).toContain(`PAPERCLIP_API_KEY=${key}`);
  });

  it("keeps the claimed-key instructions when no key is configured", () => {
    const { PAPERCLIP_API_KEY: _omit, ...noKey } = env;
    const text = buildWakeText(payload, noKey, "", { mode: "env", envVar: "PAPERCLIP_API_KEY_X" });
    expect(text).toContain("PAPERCLIP_API_KEY=<token from ~/.openclaw/workspace/paperclip-claimed-api-key.json>");
    expect(text).toContain("Load PAPERCLIP_API_KEY from");
    expect(text).not.toContain("PAPERCLIP_API_KEY_X");
  });

  it("derives the env var from the OpenClaw agent id and rejects unsafe overrides", () => {
    expect(resolvePaperclipApiKeyEnvVar({ agentId: "ops-engineer" })).toBe("PAPERCLIP_API_KEY_OPS_ENGINEER");
    expect(resolvePaperclipApiKeyEnvVar({ agentId: "seo-tech-auditor" })).toBe("PAPERCLIP_API_KEY_SEO_TECH_AUDITOR");
    expect(resolvePaperclipApiKeyEnvVar({ agentId: "ops", paperclipApiKeyEnvVar: "MY_KEY" })).toBe("MY_KEY");
    expect(resolvePaperclipApiKeyEnvVar({ agentId: "ops", paperclipApiKeyEnvVar: "X}; rm -rf /" })).toBeNull();
    expect(resolvePaperclipApiKeyEnvVar({})).toBeNull();
  });

  it("redacts a key that reaches the message another way", () => {
    expect(scrubSecretFromText(`template ${key} and ${key}`, key)).toBe("template [redacted] and [redacted]");
    expect(scrubSecretFromText("nothing here", key)).toBe("nothing here");
    expect(scrubSecretFromText("nothing here", undefined)).toBe("nothing here");
  });
});

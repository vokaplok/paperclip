import { afterEach, describe, expect, it } from "vitest";
import { createServer } from "node:http";
import { WebSocketServer } from "ws";
import { execute, testEnvironment } from "@paperclipai/adapter-openclaw-gateway/server";
import {
  buildOpenClawGatewayConfig,
  parseOpenClawGatewayStdoutLine,
} from "@paperclipai/adapter-openclaw-gateway/ui";
import type { AdapterExecutionContext } from "@paperclipai/adapter-utils";

function buildContext(
  config: Record<string, unknown>,
  overrides?: Partial<AdapterExecutionContext>,
): AdapterExecutionContext {
  return {
    runId: "run-123",
    agent: {
      id: "agent-123",
      companyId: "company-123",
      name: "OpenClaw Gateway Agent",
      adapterType: "openclaw_gateway",
      adapterConfig: {},
    },
    runtime: {
      sessionId: null,
      sessionParams: null,
      sessionDisplayId: null,
      taskKey: null,
    },
    config: {
      agentId: "dev-engineer",
      ...config,
    },
    context: {
      taskId: "task-123",
      issueId: "issue-123",
      wakeReason: "issue_assigned",
      issueIds: ["issue-123"],
    },
    onLog: async () => {},
    authToken: "run-bound-agent-jwt",
    ...overrides,
  };
}

async function createMockGatewayServer(options?: {
  waitPayload?: Record<string, unknown>;
  // Sequential agent.wait responses; the last one repeats. `eventsBefore`
  // agent events are emitted for the run before the response is sent.
  waitSequence?: Array<{
    payload: Record<string, unknown>;
    eventsBefore?: number;
    // `stream: "tool"` event data sent before the response. Like the real
    // gateway, only to a connection whose connect caps include "tool-events".
    toolEventsBefore?: Array<Record<string, unknown>>;
  }>;
  acceptedRunId?: string;
  port?: number;
  deferListen?: boolean;
  agentAcceptDelayMs?: number;
  // How the gateway answers a second `agent` request whose idempotencyKey it
  // has already seen. "in_flight" is the real gateway's cached answer while the
  // first request is still being accepted. Any other payload is sent as-is;
  // "hang" never answers and "error" answers with ok:false.
  agentResend?: "in_flight" | "hang" | "error" | Record<string, unknown>;
}) {
  const server = createServer();
  const wss = new WebSocketServer({ server });

  let agentPayload: Record<string, unknown> | null = null;
  const agentRequests: Array<Record<string, unknown>> = [];
  const seenIdempotencyKeys = new Set<string>();
  const waitRequests: Array<Record<string, unknown>> = [];
  const connectRequests: Array<Record<string, unknown>> = [];
  const paperclipRunEnvRequests: Array<Record<string, unknown>> = [];

  wss.on("connection", (socket) => {
    let wantsToolEvents = false;
    socket.send(
      JSON.stringify({
        type: "event",
        event: "connect.challenge",
        payload: { nonce: "nonce-123" },
      }),
    );

    socket.on("message", async (raw) => {
      const text = Buffer.isBuffer(raw) ? raw.toString("utf8") : String(raw);
      const frame = JSON.parse(text) as {
        type: string;
        id: string;
        method: string;
        params?: Record<string, unknown>;
      };

      if (frame.type !== "req") return;

      if (frame.method === "connect") {
        connectRequests.push(frame.params ?? {});
        const caps = frame.params?.caps;
        wantsToolEvents = Array.isArray(caps) && caps.includes("tool-events");
        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: {
              type: "hello-ok",
              protocol: 3,
              server: { version: "test", connId: "conn-1" },
              features: { methods: ["connect", "agent", "agent.wait"], events: ["agent"] },
              snapshot: { version: 1, ts: Date.now() },
              policy: { maxPayload: 1_000_000, maxBufferedBytes: 1_000_000, tickIntervalMs: 30_000 },
            },
          }),
        );
        return;
      }

      if (frame.method === "paperclip.runEnv.set") {
        paperclipRunEnvRequests.push(frame.params ?? {});
        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: { ok: true, runId: frame.params?.runId },
          }),
        );
        return;
      }

      if (frame.method === "agent") {
        agentPayload = frame.params ?? null;
        agentRequests.push(frame.params ?? {});
        const runId = options?.acceptedRunId ??
          (typeof frame.params?.idempotencyKey === "string"
            ? frame.params.idempotencyKey
            : "run-123");

        const idempotencyKey = String(frame.params?.idempotencyKey ?? "");
        if (seenIdempotencyKeys.has(idempotencyKey)) {
          const resend = options?.agentResend ?? "in_flight";
          if (resend === "hang") return;
          socket.send(
            JSON.stringify(
              resend === "error"
                ? {
                    type: "res",
                    id: frame.id,
                    ok: false,
                    error: { code: "UNAVAILABLE", message: "gateway busy" },
                  }
                : {
                    type: "res",
                    id: frame.id,
                    ok: true,
                    payload: resend === "in_flight" ? { runId, status: "in_flight" } : resend,
                  },
            ),
          );
          return;
        }
        seenIdempotencyKeys.add(idempotencyKey);

        const acceptDelayMs = options?.agentAcceptDelayMs ?? 0;
        if (acceptDelayMs > 0) {
          await new Promise((resolve) => setTimeout(resolve, acceptDelayMs));
          if (socket.readyState !== socket.OPEN) return;
        }

        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: {
              runId,
              status: "accepted",
              acceptedAt: Date.now(),
            },
          }),
        );

        socket.send(
          JSON.stringify({
            type: "event",
            event: "agent",
            payload: {
              runId,
              seq: 1,
              stream: "assistant",
              ts: Date.now(),
              data: { delta: "cha" },
            },
          }),
        );
        socket.send(
          JSON.stringify({
            type: "event",
            event: "agent",
            payload: {
              runId,
              seq: 2,
              stream: "assistant",
              ts: Date.now(),
              data: { delta: "chacha" },
            },
          }),
        );
        return;
      }

      if (frame.method === "agent.wait") {
        waitRequests.push(frame.params ?? {});
        const sequence = options?.waitSequence;
        const step = sequence?.length
          ? sequence[Math.min(waitRequests.length - 1, sequence.length - 1)]
          : null;
        if (wantsToolEvents) {
          for (const [i, data] of (step?.toolEventsBefore ?? []).entries()) {
            socket.send(
              JSON.stringify({
                type: "event",
                event: "agent",
                payload: {
                  runId: frame.params?.runId,
                  seq: 500 + waitRequests.length * 10 + i,
                  stream: "tool",
                  ts: Date.now(),
                  data,
                },
              }),
            );
          }
        }
        for (let i = 0; i < (step?.eventsBefore ?? 0); i += 1) {
          socket.send(
            JSON.stringify({
              type: "event",
              event: "agent",
              payload: {
                runId: frame.params?.runId,
                seq: 100 + waitRequests.length * 10 + i,
                stream: "thinking",
                ts: Date.now(),
                data: { text: "still working" },
              },
            }),
          );
        }
        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: step?.payload ?? options?.waitPayload ?? {
              runId: frame.params?.runId,
              status: "ok",
              startedAt: 1,
              endedAt: 2,
            },
          }),
        );
      }
    });
  });

  const listenOnce = (p: number) =>
    new Promise<void>((resolve) => {
      server.listen(p, "127.0.0.1", () => resolve());
    });

  let resolvedPort = options?.port ?? 0;
  if (!options?.deferListen) {
    await listenOnce(resolvedPort);
    const address = server.address();
    if (!address || typeof address === "string") {
      throw new Error("Failed to resolve test server address");
    }
    resolvedPort = address.port;
  }

  return {
    url: `ws://127.0.0.1:${resolvedPort}`,
    getAgentPayload: () => agentPayload,
    getAgentRequests: () => agentRequests,
    getWaitRequests: () => waitRequests,
    getConnectRequests: () => connectRequests,
    getPaperclipRunEnvRequests: () => paperclipRunEnvRequests,
    listen: async () => {
      await listenOnce(resolvedPort);
    },
    close: async () => {
      await new Promise<void>((resolve) => wss.close(() => resolve()));
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

async function reserveFreePort(): Promise<number> {
  const srv = createServer();
  await new Promise<void>((resolve) => srv.listen(0, "127.0.0.1", () => resolve()));
  const addr = srv.address();
  const port = typeof addr === "object" && addr ? addr.port : 0;
  await new Promise<void>((resolve) => srv.close(() => resolve()));
  if (!port) throw new Error("Failed to reserve a free port");
  return port;
}

async function createMockGatewayServerWithPairing() {
  const server = createServer();
  const wss = new WebSocketServer({ server });

  let agentPayload: Record<string, unknown> | null = null;
  let approved = false;
  let pendingRequestId = "req-1";
  let lastSeenDeviceId: string | null = null;

  wss.on("connection", (socket) => {
    socket.send(
      JSON.stringify({
        type: "event",
        event: "connect.challenge",
        payload: { nonce: "nonce-123" },
      }),
    );

    socket.on("message", (raw) => {
      const text = Buffer.isBuffer(raw) ? raw.toString("utf8") : String(raw);
      const frame = JSON.parse(text) as {
        type: string;
        id: string;
        method: string;
        params?: Record<string, unknown>;
      };

      if (frame.type !== "req") return;

      if (frame.method === "connect") {
        const device = frame.params?.device as Record<string, unknown> | undefined;
        const deviceId = typeof device?.id === "string" ? device.id : null;
        if (deviceId) {
          lastSeenDeviceId = deviceId;
        }

        if (deviceId && !approved) {
          socket.send(
            JSON.stringify({
              type: "res",
              id: frame.id,
              ok: false,
              error: {
                code: "NOT_PAIRED",
                message: "pairing required",
                details: {
                  code: "PAIRING_REQUIRED",
                  requestId: pendingRequestId,
                  reason: "not-paired",
                },
              },
            }),
          );
          socket.close(1008, "pairing required");
          return;
        }

        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: {
              type: "hello-ok",
              protocol: 3,
              server: { version: "test", connId: "conn-1" },
              features: {
                methods: ["connect", "agent", "agent.wait", "device.pair.list", "device.pair.approve"],
                events: ["agent"],
              },
              snapshot: { version: 1, ts: Date.now() },
              policy: { maxPayload: 1_000_000, maxBufferedBytes: 1_000_000, tickIntervalMs: 30_000 },
            },
          }),
        );
        return;
      }

      if (frame.method === "device.pair.list") {
        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: {
              pending: approved
                ? []
                : [
                    {
                      requestId: pendingRequestId,
                      deviceId: lastSeenDeviceId ?? "device-unknown",
                    },
                  ],
              paired: approved && lastSeenDeviceId ? [{ deviceId: lastSeenDeviceId }] : [],
            },
          }),
        );
        return;
      }

      if (frame.method === "device.pair.approve") {
        const requestId = frame.params?.requestId;
        if (requestId !== pendingRequestId) {
          socket.send(
            JSON.stringify({
              type: "res",
              id: frame.id,
              ok: false,
              error: { code: "INVALID_REQUEST", message: "unknown requestId" },
            }),
          );
          return;
        }
        approved = true;
        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: {
              requestId: pendingRequestId,
              device: {
                deviceId: lastSeenDeviceId ?? "device-unknown",
              },
            },
          }),
        );
        return;
      }

      if (frame.method === "paperclip.runEnv.set") {
        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: { ok: true, runId: frame.params?.runId },
          }),
        );
        return;
      }

      if (frame.method === "agent") {
        agentPayload = frame.params ?? null;
        const runId =
          typeof frame.params?.idempotencyKey === "string"
            ? frame.params.idempotencyKey
            : "run-123";

        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: {
              runId,
              status: "accepted",
              acceptedAt: Date.now(),
            },
          }),
        );
        socket.send(
          JSON.stringify({
            type: "event",
            event: "agent",
            payload: {
              runId,
              seq: 1,
              stream: "assistant",
              ts: Date.now(),
              data: { delta: "ok" },
            },
          }),
        );
        return;
      }

      if (frame.method === "agent.wait") {
        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: {
              runId: frame.params?.runId,
              status: "ok",
              startedAt: 1,
              endedAt: 2,
            },
          }),
        );
      }
    });
  });

  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });

  const address = server.address();
  if (!address || typeof address === "string") {
    throw new Error("Failed to resolve test server address");
  }

  return {
    url: `ws://127.0.0.1:${address.port}`,
    getAgentPayload: () => agentPayload,
    close: async () => {
      await new Promise<void>((resolve) => wss.close(() => resolve()));
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

afterEach(() => {
  // no global mocks
});

describe("openclaw gateway ui stdout parser", () => {
  it("parses assistant deltas from gateway event lines", () => {
    const ts = "2026-03-06T15:00:00.000Z";
    const line =
      '[openclaw-gateway:event] run=run-1 stream=assistant data={"delta":"hello"}';

    expect(parseOpenClawGatewayStdoutLine(line, ts)).toEqual([
      {
        kind: "assistant",
        ts,
        text: "hello",
        delta: true,
      },
    ]);
  });
});

describe("openclaw gateway adapter execute", () => {
  it.each([
    ["assignment/recovery", { wakeReason: "issue_assignment_recovery", source: "issue.continuation_recovery" }],
    ["monitor", { wakeReason: "issue_monitor_due", source: "issue.monitor" }],
  ])("fails closed before launch when a %s wake lacks run-bound auth", async (_family, context) => {
    const result = await execute(buildContext({ url: "ws://127.0.0.1:1" }, { authToken: undefined, context }));

    expect(result).toMatchObject({
      exitCode: 1,
      timedOut: false,
      errorCode: "openclaw_gateway_paperclip_auth_missing",
    });
    expect(JSON.stringify(result)).not.toContain("pcp_");
  });

  it("registers the OpenClaw-assigned run id before waiting for completion", async () => {
    const externalRunId = "subagent-b6f1ebfd-1787302380";
    const gateway = await createMockGatewayServer({ acceptedRunId: externalRunId });
    const registered: string[] = [];

    try {
      const result = await execute(buildContext({
        url: gateway.url,
        headers: { "x-openclaw-token": "gateway-token" },
        waitTimeoutMs: 2000,
      }, {
        onExternalRunId: async (runId) => {
          registered.push(runId);
        },
      }));

      expect(result.exitCode).toBe(0);
      expect(registered).toEqual([externalRunId]);
    } finally {
      await gateway.close();
    }
  });

  it("runs connect -> agent -> agent.wait and forwards wake payload", async () => {
    const gateway = await createMockGatewayServer();
    const logs: string[] = [];

    try {
      const result = await execute(
        buildContext(
          {
            url: gateway.url,
            headers: {
              "x-openclaw-token": "gateway-token",
            },
            payloadTemplate: {
              message: "wake now",
            },
            waitTimeoutMs: 2000,
          },
          {
            onLog: async (_stream, chunk) => {
              logs.push(chunk);
            },
            context: {
              taskId: "task-123",
              issueId: "issue-123",
              wakeReason: "issue_assigned",
              issueIds: ["issue-123"],
              paperclipWorkspace: {
                cwd: "/tmp/worktrees/pap-123",
                strategy: "git_worktree",
                branchName: "pap-123-test",
              },
              paperclipWorkspaces: [
                {
                  id: "workspace-1",
                  cwd: "/tmp/project",
                },
              ],
              paperclipRuntimeServiceIntents: [
                {
                  name: "preview",
                  lifecycle: "ephemeral",
                },
              ],
              paperclipWake: {
                reason: "issue_commented",
                issue: {
                  id: "issue-123",
                  identifier: "PAP-874",
                  title: "chat-speed issues",
                  status: "in_progress",
                  priority: "medium",
                },
                commentIds: ["comment-1", "comment-2"],
                latestCommentId: "comment-2",
                comments: [
                  {
                    id: "comment-1",
                    issueId: "issue-123",
                    body: "First comment",
                    bodyTruncated: false,
                    createdAt: "2026-03-28T14:35:00.000Z",
                    author: { type: "user", id: "user-1" },
                  },
                  {
                    id: "comment-2",
                    issueId: "issue-123",
                    body: "Second comment",
                    bodyTruncated: false,
                    createdAt: "2026-03-28T14:35:10.000Z",
                    author: { type: "user", id: "user-1" },
                  },
                ],
                commentWindow: {
                  requestedCount: 2,
                  includedCount: 2,
                  missingCount: 0,
                },
                truncated: false,
                fallbackFetchNeeded: false,
              },
            },
          },
        ),
      );

      expect(result.exitCode).toBe(0);
      expect(result.timedOut).toBe(false);
      expect(result.summary).toContain("chachacha");
      expect(result.provider).toBe("openclaw");

      const runEnvRequests = gateway.getPaperclipRunEnvRequests();
      expect(runEnvRequests).toEqual([
        {
          runId: "run-123",
          sessionKey: "agent:dev-engineer:paperclip:issue:issue-123",
          openclawAgentId: "dev-engineer",
          paperclipAgentId: "agent-123",
          apiKey: "run-bound-agent-jwt",
          allowedHosts: ["gateway"],
        },
      ]);

      const payload = gateway.getAgentPayload();
      expect(payload).toBeTruthy();
      expect(payload?.idempotencyKey).toBe("run-123");
      expect(payload?.sessionKey).toBe("agent:dev-engineer:paperclip:issue:issue-123");
      expect(String(payload?.message ?? "")).toContain("wake now");
      expect(String(payload?.message ?? "")).toContain("PAPERCLIP_RUN_ID=run-123");
      expect(String(payload?.message ?? "")).toContain("PAPERCLIP_TASK_ID=task-123");
      expect(String(payload?.message ?? "")).toContain("## Paperclip Wake Payload");
      expect(String(payload?.message ?? "")).toContain(
        "Treat this wake payload as the highest-priority change for the current heartbeat.",
      );
      expect(String(payload?.message ?? "")).toContain(
        "Do not switch to another issue until you have handled this wake.",
      );
      expect(String(payload?.message ?? "")).toContain("First comment");
      expect(String(payload?.message ?? "")).toContain("\"commentIds\":[\"comment-1\",\"comment-2\"]");
      // Local PILOT patch (execute.ts): the structured paperclip block is
      // deliberately NOT forwarded to the legacy gateway — wake context travels
      // in the rendered message instead. Guard the strip so it isn't undone.
      expect(payload?.paperclip).toBeUndefined();
      expect(JSON.stringify(payload)).not.toContain("run-bound-agent-jwt");
      expect(logs.join("\n")).not.toContain("run-bound-agent-jwt");

      expect(logs.some((entry) => entry.includes("[openclaw-gateway:event] run=run-123 stream=assistant"))).toBe(true);
    } finally {
      await gateway.close();
    }
  });

  it("keeps the configured Paperclip API key out of the agent message (OPE-1330)", async () => {
    const key = "pcp_0123456789abcdef0123456789abcdef0123456789abcdef";
    const gateway = await createMockGatewayServer();
    const logs: string[] = [];

    try {
      const result = await execute(
        buildContext(
          {
            url: gateway.url,
            headers: { "x-openclaw-token": "gateway-token" },
            agentId: "ops-engineer",
            paperclipApiKey: key,
            payloadTemplate: { message: `template that leaks ${key}` },
            waitTimeoutMs: 2000,
          },
          {
            onLog: async (_stream, chunk) => {
              logs.push(chunk);
            },
          },
        ),
      );

      expect(result.exitCode).toBe(0);
      const message = String(gateway.getAgentPayload()?.message ?? "");
      expect(message).not.toContain("pcp_");
      expect(message).toContain("template that leaks [redacted]");
      expect(message).not.toContain("PAPERCLIP_API_KEY_OPS_ENGINEER");
      expect(message).toContain("PAPERCLIP_API_KEY is already in your shell environment");
      expect(message).toContain("PAPERCLIP_RUN_ID=run-123");
      expect(logs.some((entry) => entry.includes("Paperclip API key appeared in the outbound message"))).toBe(true);
      expect(logs.some((entry) => entry.includes(key))).toBe(false);
    } finally {
      await gateway.close();
    }
  });

  it("never writes a run-bound key inline even when the legacy inline option is set", async () => {
    const key = "pcp_0123456789abcdef0123456789abcdef0123456789abcdef";
    const gateway = await createMockGatewayServer();

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          agentId: "ops-engineer",
          paperclipApiKey: key,
          paperclipApiKeyInWakeText: true,
          waitTimeoutMs: 2000,
        }),
      );

      expect(result.exitCode).toBe(0);
      const message = String(gateway.getAgentPayload()?.message ?? "");
      expect(message).not.toContain(key);
      expect(message).not.toContain("run-bound-agent-jwt");
    } finally {
      await gateway.close();
    }
  });

  it("reconnects across a transient gateway bounce instead of failing the run", async () => {
    // Simulate a gateway restart: nothing is listening when the run starts, so
    // the first connect is refused. The adapter must back off and reconnect
    // once the gateway is back, completing the run instead of failing it.
    const port = await reserveFreePort();
    const gateway = await createMockGatewayServer({ port, deferListen: true });
    const logs: string[] = [];

    try {
      const exec = execute(
        buildContext(
          {
            url: gateway.url,
            headers: { "x-openclaw-token": "gateway-token" },
            payloadTemplate: { message: "wake now" },
            waitTimeoutMs: 2000,
            connectMaxRetries: 6,
          },
          {
            onLog: async (_stream, chunk) => {
              logs.push(chunk);
            },
          },
        ),
      );

      // Bring the gateway up after the first refused connect + backoff window.
      const lateStart = setTimeout(() => {
        void gateway.listen();
      }, 1500);

      const result = await exec;
      clearTimeout(lateStart);

      expect(result.exitCode).toBe(0);
      expect(result.timedOut).toBe(false);
      expect(logs.some((entry) => entry.includes("reconnect attempt"))).toBe(true);
    } finally {
      await gateway.close();
    }
  }, 20_000);

  it("fails fast when url is missing", async () => {
    const result = await execute(buildContext({}));
    expect(result.exitCode).toBe(1);
    expect(result.errorCode).toBe("openclaw_gateway_url_missing");
  });

  it("returns adapter-managed runtime services from gateway result meta", async () => {
    const gateway = await createMockGatewayServer({
      waitPayload: {
        runId: "run-123",
        status: "ok",
        startedAt: 1,
        endedAt: 2,
        meta: {
          runtimeServices: [
            {
              name: "preview",
              scopeType: "run",
              url: "https://preview.example/run-123",
              providerRef: "sandbox-123",
              lifecycle: "ephemeral",
            },
          ],
        },
      },
    });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: {
            "x-openclaw-token": "gateway-token",
          },
          waitTimeoutMs: 2000,
        }),
      );

      expect(result.exitCode).toBe(0);
      expect(result.runtimeServices).toEqual([
        expect.objectContaining({
          serviceName: "preview",
          scopeType: "run",
          url: "https://preview.example/run-123",
          providerRef: "sandbox-123",
          lifecycle: "ephemeral",
          status: "running",
        }),
      ]);
    } finally {
      await gateway.close();
    }
  });

  it("waits again while the run keeps emitting events instead of reporting a timeout", async () => {
    const gateway = await createMockGatewayServer({
      waitSequence: [
        { payload: { runId: "run-123", status: "timeout" }, eventsBefore: 2 },
        { payload: { runId: "run-123", status: "ok", startedAt: 1, endedAt: 2 } },
      ],
    });
    const logs: string[] = [];

    try {
      const result = await execute(
        buildContext(
          {
            url: gateway.url,
            headers: { "x-openclaw-token": "gateway-token" },
            waitTimeoutMs: 2000,
          },
          { onLog: async (_stream, chunk) => { logs.push(chunk); } },
        ),
      );

      expect(result.exitCode).toBe(0);
      expect(result.timedOut).toBe(false);
      expect(gateway.getWaitRequests()).toHaveLength(2);
      expect(logs.join("")).toContain("run is still emitting events; waiting again");
    } finally {
      await gateway.close();
    }
  });

  it("reports the timeout when a wait window passes with no run events", async () => {
    const gateway = await createMockGatewayServer({
      waitSequence: [
        { payload: { runId: "run-123", status: "timeout" }, eventsBefore: 1 },
        { payload: { runId: "run-123", status: "timeout" } },
      ],
    });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 2000,
        }),
      );

      expect(result.timedOut).toBe(true);
      expect(result.errorCode).toBe("openclaw_gateway_wait_timeout");
      expect(result.errorMessage).toContain("agent.wait extended 1x");
      expect(gateway.getWaitRequests()).toHaveLength(2);
    } finally {
      await gateway.close();
    }
  });

  it("bounds re-waits by the requested-wait budget even when every wait returns early", async () => {
    const gateway = await createMockGatewayServer({
      waitSequence: [{ payload: { runId: "run-123", status: "timeout" }, eventsBefore: 2 }],
    });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 2000,
          maxWaitTimeoutMs: 5000,
        }),
      );

      expect(result.timedOut).toBe(true);
      expect(result.errorMessage).toContain("agent.wait extended 2x");
      expect(gateway.getWaitRequests().map((req) => req.timeoutMs)).toEqual([2000, 2000, 1000]);
    } finally {
      await gateway.close();
    }
  });

  it("does not extend agent.wait when maxWaitTimeoutMs equals waitTimeoutMs", async () => {
    const gateway = await createMockGatewayServer({
      waitSequence: [{ payload: { runId: "run-123", status: "timeout" }, eventsBefore: 3 }],
    });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 2000,
          maxWaitTimeoutMs: 2000,
        }),
      );

      expect(result.timedOut).toBe(true);
      expect(result.errorMessage).toBe("OpenClaw gateway run timed out after 2000ms");
      expect(gateway.getWaitRequests()).toHaveLength(1);
    } finally {
      await gateway.close();
    }
  });

  it("advertises the tool-events cap on connect, unless toolEvents is false (OPE-1375)", async () => {
    const gateway = await createMockGatewayServer();
    try {
      const config = { url: gateway.url, headers: { "x-openclaw-token": "gateway-token" } };
      expect((await execute(buildContext(config))).exitCode).toBe(0);
      expect((await execute(buildContext({ ...config, toolEvents: false }))).exitCode).toBe(0);
      const [withCap, withoutCap] = gateway.getConnectRequests();
      expect(withCap?.caps).toEqual(["tool-events"]);
      expect(withoutCap).not.toHaveProperty("caps");
    } finally {
      await gateway.close();
    }
  });

  it("counts a window of tool events only as run activity and keeps args and results out of the log (OPE-1375)", async () => {
    const toolWindow = [
      { phase: "start", name: "Bash", toolCallId: "toolu_1", args: { command: "echo ARGS-SECRET" } },
      { phase: "update", name: "Bash", toolCallId: "toolu_1", partialResult: "PARTIAL-SECRET" },
      { phase: "result", name: "Bash", toolCallId: "toolu_1", isError: false, result: "RESULT-SECRET" },
    ];
    const gateway = await createMockGatewayServer({
      waitSequence: [
        { payload: { runId: "run-123", status: "timeout" }, toolEventsBefore: toolWindow },
        { payload: { runId: "run-123", status: "ok", startedAt: 1, endedAt: 2 } },
      ],
    });
    const logs: string[] = [];

    try {
      const result = await execute(
        buildContext(
          { url: gateway.url, headers: { "x-openclaw-token": "gateway-token" }, waitTimeoutMs: 2000 },
          { onLog: async (_stream, chunk) => { logs.push(chunk); } },
        ),
      );

      expect(result.exitCode).toBe(0);
      expect(result.timedOut).toBe(false);
      expect(gateway.getWaitRequests()).toHaveLength(2);
      const log = logs.join("");
      expect(log).toContain("run is still emitting events; waiting again");
      expect(log).toContain('stream=tool data={"phase":"start","name":"Bash","toolCallId":"toolu_1"}');
      expect(log).toContain('stream=tool data={"phase":"result","name":"Bash","toolCallId":"toolu_1","isError":false}');
      expect(log).not.toContain("ARGS-SECRET");
      expect(log).not.toContain("PARTIAL-SECRET");
      expect(log).not.toContain("RESULT-SECRET");
      expect(log.match(/stream=tool/g)).toHaveLength(2);
    } finally {
      await gateway.close();
    }
  });

  it("keeps waiting through a silent window while a tool call is still running (OPE-1375)", async () => {
    const gateway = await createMockGatewayServer({
      waitSequence: [
        {
          payload: { runId: "run-123", status: "timeout" },
          toolEventsBefore: [{ phase: "start", name: "Bash", toolCallId: "toolu_long" }],
        },
        // A whole window with no event at all: the tool is still running.
        { payload: { runId: "run-123", status: "timeout" } },
        {
          payload: { runId: "run-123", status: "ok", startedAt: 1, endedAt: 2 },
          toolEventsBefore: [{ phase: "result", name: "Bash", toolCallId: "toolu_long", isError: false }],
        },
      ],
    });
    const logs: string[] = [];

    try {
      const result = await execute(
        buildContext(
          { url: gateway.url, headers: { "x-openclaw-token": "gateway-token" }, waitTimeoutMs: 2000 },
          { onLog: async (_stream, chunk) => { logs.push(chunk); } },
        ),
      );

      expect(result.exitCode).toBe(0);
      expect(result.timedOut).toBe(false);
      expect(gateway.getWaitRequests()).toHaveLength(3);
      expect(logs.join("")).toContain("run has 1 tool call(s) still running; waiting again");
    } finally {
      await gateway.close();
    }
  });

  it("times out a tool-only run as before when tool events are switched off (OPE-1375)", async () => {
    const gateway = await createMockGatewayServer({
      waitSequence: [
        {
          payload: { runId: "run-123", status: "timeout" },
          toolEventsBefore: [{ phase: "start", name: "Bash", toolCallId: "toolu_long" }],
        },
        { payload: { runId: "run-123", status: "ok", startedAt: 1, endedAt: 2 } },
      ],
    });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 2000,
          toolEvents: false,
        }),
      );

      expect(result.timedOut).toBe(true);
      expect(result.errorMessage).toBe("OpenClaw gateway run timed out after 2000ms");
      expect(gateway.getWaitRequests()).toHaveLength(1);
    } finally {
      await gateway.close();
    }
  });

  it("still stops at the wait ceiling while a tool call never returns (OPE-1375)", async () => {
    const gateway = await createMockGatewayServer({
      waitSequence: [
        {
          payload: { runId: "run-123", status: "timeout" },
          toolEventsBefore: [{ phase: "start", name: "Bash", toolCallId: "toolu_stuck" }],
        },
        { payload: { runId: "run-123", status: "timeout" } },
      ],
    });
    const logs: string[] = [];

    try {
      const result = await execute(
        buildContext(
          {
            url: gateway.url,
            headers: { "x-openclaw-token": "gateway-token" },
            waitTimeoutMs: 2000,
            maxWaitTimeoutMs: 5000,
          },
          { onLog: async (_stream, chunk) => { logs.push(chunk); } },
        ),
      );

      expect(result.timedOut).toBe(true);
      expect(result.errorCode).toBe("openclaw_gateway_wait_timeout");
      expect(result.errorMessage).toContain("agent.wait extended 2x");
      expect(gateway.getWaitRequests().map((req) => req.timeoutMs)).toEqual([2000, 2000, 1000]);
      expect(logs.join("")).toContain("reason=max_wait_reached");
    } finally {
      await gateway.close();
    }
  });

  it("sends the gateway run timeout in seconds, matched to the wait ceiling", async () => {
    const gateway = await createMockGatewayServer();

    try {
      await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 1_200_000,
        }),
      );

      // Default ceiling is 3x waitTimeoutMs = 3600 s, plus 60 s grace. Before
      // OPE-180 this was 1200000, which the gateway reads as ~13.9 days.
      expect(gateway.getAgentPayload()?.timeout).toBe(3660);
    } finally {
      await gateway.close();
    }
  });

  it("keeps an explicit payloadTemplate timeout as-is", async () => {
    const gateway = await createMockGatewayServer();

    try {
      await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 1_200_000,
          payloadTemplate: { timeout: 900 },
        }),
      );

      expect(gateway.getAgentPayload()?.timeout).toBe(900);
    } finally {
      await gateway.close();
    }
  });

  it("classifies model rate-limit wait errors as transient_upstream", async () => {
    const gateway = await createMockGatewayServer({
      waitPayload: {
        runId: "run-123",
        status: "error",
        error: "⚠️ API rate limit reached. Please try again later.",
      },
    });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 2000,
        }),
      );

      expect(result.exitCode).toBe(1);
      expect(result.errorCode).toBe("openclaw_gateway_wait_error");
      expect(result.errorFamily).toBe("transient_upstream");
    } finally {
      await gateway.close();
    }
  });

  it("classifies session-lock contention wait errors as transient_upstream", async () => {
    const gateway = await createMockGatewayServer({
      waitPayload: {
        runId: "run-123",
        status: "error",
        error:
          "SessionWriteLockTimeoutError: session file locked (timeout 60000ms): path/to/session.jsonl",
      },
    });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 2000,
        }),
      );

      expect(result.exitCode).toBe(1);
      expect(result.errorCode).toBe("openclaw_gateway_wait_error");
      expect(result.errorFamily).toBe("transient_upstream");
    } finally {
      await gateway.close();
    }
  });

  it("does not mark deterministic wait errors as transient", async () => {
    const gateway = await createMockGatewayServer({
      waitPayload: {
        runId: "run-123",
        status: "error",
        error: "EmbeddedAttemptSessionTakeoverError: session file changed while embedded run active",
      },
    });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 2000,
        }),
      );

      expect(result.exitCode).toBe(1);
      expect(result.errorCode).toBe("openclaw_gateway_wait_error");
      expect(result.errorFamily ?? null).toBeNull();
    } finally {
      await gateway.close();
    }
  });

  it("waits past the connect timeout for a slow agent accept", async () => {
    // A busy gateway can take longer than the 15s connect cap to answer the
    // `agent` request while still accepting the run. Timing out here strands
    // a run that the gateway goes on to execute.
    const gateway = await createMockGatewayServer({ agentAcceptDelayMs: 1500 });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          timeoutSec: 1,
          waitTimeoutMs: 2000,
        }),
      );

      expect(result.exitCode).toBe(0);
      expect(result.timedOut).toBe(false);
    } finally {
      await gateway.close();
    }
  }, 20_000);

  it("adopts a late agent accept by re-sending the same idempotencyKey, then waits on the run", async () => {
    // debug-034: the gateway reserves the run under idempotencyKey before its
    // slow session-store write, so it runs the work even after the adapter gave
    // up on the accept. The re-send gets the cached in_flight answer at once.
    const gateway = await createMockGatewayServer({ agentAcceptDelayMs: 1500 });
    const logs: string[] = [];

    try {
      const result = await execute(
        buildContext(
          {
            url: gateway.url,
            headers: { "x-openclaw-token": "gateway-token" },
            waitTimeoutMs: 2000,
            acceptTimeoutMs: 500,
          },
          { onLog: async (_stream, chunk) => void logs.push(chunk) },
        ),
      );

      expect(result.exitCode).toBe(0);
      expect(result.timedOut).toBe(false);
      expect(result.errorMessage).toBeUndefined();

      const agentRequests = gateway.getAgentRequests();
      expect(agentRequests).toHaveLength(2);
      expect(agentRequests[1]).toEqual(agentRequests[0]);
      expect(agentRequests[1]?.idempotencyKey).toBe("run-123");

      const waitRequests = gateway.getWaitRequests();
      expect(waitRequests).toHaveLength(1);
      expect(waitRequests[0]?.runId).toBe("run-123");
      expect(logs.join("")).toContain("[openclaw-gateway] late accept adopted runId=run-123 status=in_flight");
    } finally {
      await gateway.close();
    }
  }, 20_000);

  it("keeps the accept timeout when the late-accept re-send is not answered", async () => {
    const gateway = await createMockGatewayServer({ agentAcceptDelayMs: 1500, agentResend: "hang" });
    const logs: string[] = [];

    try {
      const result = await execute(
        buildContext(
          {
            url: gateway.url,
            headers: { "x-openclaw-token": "gateway-token" },
            waitTimeoutMs: 2000,
            acceptTimeoutMs: 500,
            acceptAdoptTimeoutMs: 300,
          },
          { onLog: async (_stream, chunk) => void logs.push(chunk) },
        ),
      );

      expect(result.exitCode).toBe(1);
      expect(result.timedOut).toBe(true);
      expect(result.errorCode).toBe("openclaw_gateway_timeout");
      expect(result.errorMessage).toContain("gateway request timeout (agent)");
      expect(gateway.getAgentRequests()).toHaveLength(2);
      expect(gateway.getWaitRequests()).toHaveLength(0);
      expect(logs.join("")).toContain("may still start run run-123 untracked");
    } finally {
      await gateway.close();
    }
  }, 20_000);

  it("keeps the accept timeout when the gateway rejects the late-accept re-send", async () => {
    const gateway = await createMockGatewayServer({ agentAcceptDelayMs: 1500, agentResend: "error" });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 2000,
          acceptTimeoutMs: 500,
        }),
      );

      expect(result.exitCode).toBe(1);
      expect(result.timedOut).toBe(true);
      expect(result.errorMessage).toContain("gateway request timeout (agent)");
      expect(gateway.getWaitRequests()).toHaveLength(0);
    } finally {
      await gateway.close();
    }
  }, 20_000);

  it("handles a terminal error answer to the late-accept re-send like an accepted error", async () => {
    const gateway = await createMockGatewayServer({
      agentAcceptDelayMs: 1500,
      agentResend: { runId: "run-123", status: "error", summary: "session unavailable" },
    });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 2000,
          acceptTimeoutMs: 500,
        }),
      );

      expect(result.exitCode).toBe(1);
      expect(result.timedOut).toBe(false);
      expect(result.errorCode).toBe("openclaw_gateway_agent_error");
      expect(result.errorMessage).toBe("session unavailable");
      expect(gateway.getWaitRequests()).toHaveLength(0);
    } finally {
      await gateway.close();
    }
  }, 20_000);

  it("finishes without agent.wait when the late-accept re-send returns a finished run", async () => {
    const gateway = await createMockGatewayServer({
      agentAcceptDelayMs: 1500,
      agentResend: { runId: "run-123", status: "ok", result: { payloads: [{ text: "done already" }] } },
    });

    try {
      const result = await execute(
        buildContext({
          url: gateway.url,
          headers: { "x-openclaw-token": "gateway-token" },
          waitTimeoutMs: 2000,
          acceptTimeoutMs: 500,
        }),
      );

      expect(result.exitCode).toBe(0);
      expect(result.timedOut).toBe(false);
      expect(gateway.getWaitRequests()).toHaveLength(0);
    } finally {
      await gateway.close();
    }
  }, 20_000);

  it("classifies an unreachable gateway (no run accepted) as transient_upstream", async () => {
    // Nothing listens on the reserved port and reconnect budget is exhausted:
    // the wake never reached the gateway, so an automatic retry is safe.
    const port = await reserveFreePort();

    const result = await execute(
      buildContext({
        url: `ws://127.0.0.1:${port}`,
        headers: { "x-openclaw-token": "gateway-token" },
        waitTimeoutMs: 2000,
        connectMaxRetries: 1,
      }),
    );

    expect(result.exitCode).toBe(1);
    expect(result.errorCode).toBe("openclaw_gateway_request_failed");
    expect(result.errorFamily).toBe("transient_upstream");
  }, 20_000);

  it("auto-approves pairing once and retries the run", async () => {
    const gateway = await createMockGatewayServerWithPairing();
    const logs: string[] = [];

    try {
      const result = await execute(
        buildContext(
          {
            url: gateway.url,
            headers: {
              "x-openclaw-token": "gateway-token",
            },
            payloadTemplate: {
              message: "wake now",
            },
            waitTimeoutMs: 2000,
          },
          {
            onLog: async (_stream, chunk) => {
              logs.push(chunk);
            },
          },
        ),
      );

      expect(result.exitCode).toBe(0);
      expect(result.summary).toContain("ok");
      expect(logs.some((entry) => entry.includes("pairing required; attempting automatic pairing approval"))).toBe(
        true,
      );
      expect(logs.some((entry) => entry.includes("auto-approved pairing request"))).toBe(true);
      expect(gateway.getAgentPayload()).toBeTruthy();
    } finally {
      await gateway.close();
    }
  });
});

describe("openclaw gateway ui build config", () => {
  it("parses payload template and runtime services json", () => {
    const config = buildOpenClawGatewayConfig({
      adapterType: "openclaw_gateway",
      cwd: "",
      promptTemplate: "",
      model: "",
      thinkingEffort: "",
      chrome: false,
      dangerouslySkipPermissions: false,
      search: false,
      dangerouslyBypassSandbox: false,
      command: "",
      args: "",
      extraArgs: "",
      envVars: "",
      envBindings: {},
      url: "wss://gateway.example/ws",
      payloadTemplateJson: JSON.stringify({
        agentId: "remote-agent-123",
        metadata: { team: "platform" },
      }),
      runtimeServicesJson: JSON.stringify({
        services: [
          {
            name: "preview",
            lifecycle: "shared",
          },
        ],
      }),
      bootstrapPrompt: "",
      maxTurnsPerRun: 0,
      heartbeatEnabled: true,
      intervalSec: 300,
    });

    expect(config).toEqual(
      expect.objectContaining({
        url: "wss://gateway.example/ws",
        payloadTemplate: {
          agentId: "remote-agent-123",
          metadata: { team: "platform" },
        },
        workspaceRuntime: {
          services: [
            {
              name: "preview",
              lifecycle: "shared",
            },
          ],
        },
      }),
    );
  });
});

describe("openclaw gateway testEnvironment", () => {
  it("reports missing url as failure", async () => {
    const result = await testEnvironment({
      companyId: "company-123",
      adapterType: "openclaw_gateway",
      config: {},
    });

    expect(result.status).toBe("fail");
    expect(result.checks.some((check) => check.code === "openclaw_gateway_url_missing")).toBe(true);
  });
});

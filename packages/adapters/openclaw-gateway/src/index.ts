export const type = "openclaw_gateway";
export const label = "OpenClaw Gateway";

export const models: { id: string; label: string }[] = [];

export const agentConfigurationDoc = `# openclaw_gateway agent configuration

Adapter: openclaw_gateway

Use when:
- You want Paperclip to invoke OpenClaw over the Gateway WebSocket protocol.
- You want native gateway auth/connect semantics instead of HTTP /v1/responses or /hooks/*.

Don't use when:
- You only expose OpenClaw HTTP endpoints.
- Your deployment does not permit outbound WebSocket access from the Paperclip server.

Core fields:
- url (string, required): OpenClaw gateway WebSocket URL (ws:// or wss://)
- headers (object, optional): handshake headers; supports x-openclaw-token / x-openclaw-auth
- authToken (string, optional): shared gateway token override
- password (string, optional): gateway shared password, if configured

Gateway connect identity fields:
- clientId (string, optional): gateway client id (default gateway-client)
- clientMode (string, optional): gateway client mode (default backend)
- clientVersion (string, optional): client version string
- role (string, optional): gateway role (default operator)
- scopes (string[] | comma string, optional): gateway scopes (default ["operator.admin"])
- disableDeviceAuth (boolean, optional): disable signed device payload in connect params (default false)
- toolEvents (boolean, optional): advertise the "tool-events" connect cap so the gateway streams tool start/result events for the run; they count as run activity for the agent.wait extension and are logged without args or results (default true)

Request behavior fields:
- payloadTemplate (object, optional): additional fields merged into gateway agent params
- workspaceRuntime (object, optional): reserved workspace runtime metadata; workspace runtime services are manually controlled from the workspace UI and are not auto-started by heartbeats
- timeoutSec (number, optional): adapter timeout in seconds (default 120)
- waitTimeoutMs (number, optional): agent.wait timeout override (default timeoutSec * 1000)
- maxWaitTimeoutMs (number, optional): total agent.wait budget while the run keeps emitting events; agent.wait is re-issued after each timed-out window that saw run events or ended with a tool call still running (default waitTimeoutMs * 3; set equal to waitTimeoutMs to disable)
- acceptTimeoutMs (number, optional): how long to wait for the gateway to accept the agent request (default 90000)
- acceptAdoptTimeoutMs (number, optional): after an accept timeout, the agent request is re-sent with the same idempotencyKey to adopt a run the gateway accepted late; this bounds that re-send (default: the connect cap, 15000 at most)
- autoPairOnFirstConnect (boolean, optional): on first "pairing required", attempt device.pair.list/device.pair.approve via shared auth, then retry once (default true)
- paperclipApiUrl (string, optional): absolute Paperclip base URL advertised in wake text
- claimedApiKeyPath (string, optional): path to the claimed API key JSON file read by the agent at wake time (default ~/.openclaw/workspace/paperclip-claimed-api-key.json)
- paperclipApiKey (string, optional): the agent's Paperclip API key. Never written into the wake text: the agent reads it from its runtime env, and any copy found in the outbound message is redacted
- paperclipApiKeyEnvVar (string, optional): env var holding the key in the agent's shell, named in the wake text (default PAPERCLIP_API_KEY_<AGENT_ID>, from agentId upper-cased with non-alphanumerics as _)
- paperclipApiKeyInWakeText (boolean, optional): legacy escape hatch that writes paperclipApiKey into the wake text in plaintext; every session transcript then stores the key (default false)

Session routing fields:
- sessionKeyStrategy (string, optional): issue (default), fixed, or run
- sessionKey (string, optional): fixed session key when strategy=fixed (default paperclip)

Standard outbound payload additions:
- paperclip (object): standardized Paperclip context added to every gateway agent request
- paperclip.workspace (object, optional): resolved execution workspace for this run
- paperclip.workspaces (array, optional): additional workspace hints Paperclip exposed to the run
- paperclip.workspaceRuntime (object, optional): reserved workspace runtime metadata when explicitly supplied outside normal heartbeat execution

Standard result metadata supported:
- meta.runtimeServices (array, optional): normalized adapter-managed runtime service reports
- meta.previewUrl (string, optional): shorthand single preview URL
- meta.previewUrls (string[], optional): shorthand multiple preview URLs
`;

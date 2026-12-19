# Tunnel

Reach systems behind a customer's firewall with **no inbound ports**. The customer runs a small agent that holds one outbound WebSocket connection to your platform, and your platform sends requests down it.

Use it to talk to an on-premises ERP or database gateway that the customer will not expose to the internet.

## Install

```bash
dotnet add package Abderrelmsd.Tunnel
```

## Gateway (your side)

```csharp
services.AddCipher(); services.AddMesh(); services.AddKeep();     // tunnel credentials live in Keep
services.AddTunnel();                   // plus AddTunnelBedrockData() for durable tunnel records
app.UseWebSockets();
app.MapTunnel();                        // /tunnel/connect, authenticated by the tunnel credential itself

var issued = await tunnels.CreateAsync("Paris office");         // issued.Credential is shown once
var res = await tunnelClient.SendAsync(issued.Tunnel.Id, new TunnelRequest("GET", "/api/orders?open=1"));
using var http = tunnelClient.CreateHttpClient(issued.Tunnel.Id);       // an ordinary HttpClient that goes through the tunnel
```

## Agent (customer side)

Run `apps/Tunnel.Agent` (a console or worker app), or call `services.AddTunnelAgent(...)` in your own host.

```json
{ "Tunnel": { "Agent": {
  "ServerUrl": "wss://tunnel.example.com/tunnel/connect",
  "Credential": "qtn1.tn_....",
  "TargetBaseUrl": "http://erp.internal:8080/",
  "AllowedPathPrefixes": ["/api/"] } } }
```

Manage tunnels with `ITunnelAdmin` (rotate, disable, delete). Live agents are dropped at once. Events on Mesh: `tunnel.connected` and `tunnel.disconnected`.

## Protocol

One outbound WebSocket carries JSON frames, one per text message, with bodies in base64: `hello` (agent to gateway), `request` (gateway to agent), `response` or `error` (agent to gateway), and `cancel` (gateway to agent). Requests are multiplexed by id, so a slow call never blocks others. WebSocket was chosen over a gRPC stream because it passes through the widest range of customer proxies and firewalls (a plain HTTPS upgrade).

Not supported in v1: streaming or bidirectional bodies (gRPC streams, SSE, WebSocket-through-tunnel). Bodies are capped at 5 MB each way by default.

## Security model

**Credentials.** Creating a tunnel generates 32 random bytes, stores them in Keep (`tunnel/{tenant}/{tunnelId}`), grants only the gateway principal read access, and returns `qtn1.{tunnelId}.{secret}` **once**. The gateway checks the `Authorization: Bearer` header by fetching the secret from Keep and comparing in constant time. An unknown tunnel, a wrong secret and a disabled tunnel all produce the same bare `401`. Rotation and revocation are Keep operations, and the gateway drops the live agent immediately on whichever instance holds it.

**A confined agent.** The agent is a relay, not a general proxy. It only reaches its `TargetBaseUrl`. Paths must be relative with a single slash; `//host`, `://`, backslashes and `.` or `..` (including percent-encoded forms) are refused; and paths must stay inside the base path and, optionally, `AllowedPathPrefixes`. Methods are on an allow-list (no CONNECT or TRACE), hop-by-hop and `Host` headers are dropped, redirects are not followed, response size and per-request time are capped, and concurrency is bounded.

**Tenant safety.** The gateway remembers each session's tenant, and `ITunnelClient` acts only on the ambient tenant. Another tenant's tunnel id looks exactly like a non-existent one (`TunnelNotFoundException`). Only agent authentication reads across tenants.

## Connection behaviour

- **Resilience.** Connection attempts go through Wire (bounded retries with backoff and jitter, and a circuit breaker per gateway host). After Wire gives up, the agent sleeps with a growing, jittered delay and starts a new round.
- **Terminal auth failure.** A 401 or 403 stops the agent (exit code 2 in the console app) instead of retrying forever against a revoked credential.
- **One session per tunnel, last connection wins.** A new valid connection replaces the previous one, which is typical after a network flap. Keep-alive pings reap dead sockets.
- **Errors for callers.** An offline agent, or one that drops mid-request, gives `TunnelUnavailableException`. No answer in time gives `TunnelTimeoutException`, and a `cancel` frame makes the agent abort the local call. An agent refusal or local failure gives `TunnelRelayException`.

## Several gateway instances

A session lives on the gateway instance that accepted the socket. With multiple instances you need connection affinity (route by tunnel id) or a broker in front; forwarding between instances is not implemented. The connect and disconnect events let other components track presence.

## Configuration

Gateway, section `Tunnel`:

| Option | Default | Meaning |
|---|---|---|
| `GatewayPrincipal` | `tunnel-gateway` | Keep principal used to read credentials |
| `RequestTimeout` | `30 s` | Time to wait for an agent's answer |
| `MaxBodyBytes` | `5 MB` | Largest request or response body |
| `KeepAliveInterval` / `KeepAliveTimeout` | `15 s` / `45 s` | Ping cadence and dead-socket timeout |
| `HelloTimeout` | `10 s` | Time an agent has to send `hello` after connecting |

Agent, section `Tunnel:Agent`:

| Option | Default | Meaning |
|---|---|---|
| `ServerUrl`, `Credential`, `TargetBaseUrl` | (required) | Where to connect, how to authenticate, what to reach |
| `AllowedPathPrefixes` | empty | Restrict reachable paths |
| `MaxConcurrentRequests` | `32` | Simultaneous local calls |
| `MaxBodyBytes` | `5 MB` | Body cap |
| `RequestTimeout` | `25 s` | Local call timeout |
| `ReconnectDelay` / `MaxReconnectDelay` | `2 s` / `1 min` | Reconnect backoff bounds |
| `Connect` | 4 retries | Wire policy for connecting |

## Depends on

Wire, Keep (and, through it, Cipher), Bedrock and Mesh. The gateway and the agent runtime share this one package, which references the ASP.NET shared framework.

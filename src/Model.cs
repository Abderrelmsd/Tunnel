using Mesh;

namespace Tunnel;

public sealed record TunnelInfo(string Id, string TenantId, string Name, bool Disabled, DateTimeOffset CreatedAt, DateTimeOffset? LastConnectedAt);

/// <summary>A request relayed to the customer's network. Paths are relative to the agent's configured local target (e.g. <c>/api/orders?id=1</c>).</summary>
public sealed record TunnelRequest(string Method, string Path, IReadOnlyDictionary<string, string[]>? Headers = null, byte[]? Body = null);

public sealed record TunnelResponse(int StatusCode, IReadOnlyDictionary<string, string[]> Headers, byte[] Body);

[EventName("tunnel.connected")]
public sealed record TunnelConnected(string TunnelId, string TenantId, string? AgentVersion);

[EventName("tunnel.disconnected")]
public sealed record TunnelDisconnected(string TunnelId, string TenantId, string Reason);

public class TunnelException(string message, Exception? inner = null) : Exception(message, inner);
public sealed class TunnelNotFoundException(string id) : TunnelException($"No tunnel '{id}' in this tenant.");
/// <summary>The agent for this tunnel is not connected (or dropped while the request was in flight).</summary>
public sealed class TunnelUnavailableException(string id, string reason = "The agent is not connected.") : TunnelException($"Tunnel '{id}' is unavailable: {reason}");
public sealed class TunnelTimeoutException(string id, TimeSpan timeout) : TunnelException($"Tunnel '{id}' did not answer within {timeout}.");
/// <summary>The agent refused or failed the relayed request (blocked path, local target error…).</summary>
public sealed class TunnelRelayException(string message) : TunnelException(message);
/// <summary>The server rejected the agent's credential. Retrying will not help until the credential is replaced.</summary>
public sealed class TunnelAuthException(string message) : TunnelException(message);

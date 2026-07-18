using System.Collections.Concurrent;
using System.Net;
using System.Net.WebSockets;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Bedrock;
using Keep;
using Mesh;

namespace Tunnel;

/// <summary>Sends requests through connected agents. Acts on the ambient tenant: a tenant can only reach its own tunnels.</summary>
public interface ITunnelClient
{
    bool IsConnected(string tunnelId);

    /// <exception cref="TunnelNotFoundException">No such tunnel in this tenant.</exception>
    /// <exception cref="TunnelUnavailableException">The agent is offline or dropped mid-request.</exception>
    /// <exception cref="TunnelTimeoutException"/>
    /// <exception cref="TunnelRelayException">The agent refused the request or the local target failed.</exception>
    Task<TunnelResponse> SendAsync(string tunnelId, TunnelRequest request, TimeSpan? timeout = null, CancellationToken cancellationToken = default);

    /// <summary>An <see cref="HttpClient"/> whose requests travel through the tunnel (use relative URLs; the host is ignored). Bind it to one tenant's calls — it captures nothing, the tenant is read when each request is sent.</summary>
    HttpClient CreateHttpClient(string tunnelId, TimeSpan? timeout = null);
}

internal sealed class TunnelGateway : ITunnelClient
{
    private readonly ConcurrentDictionary<string, TunnelSession> _sessions = new(StringComparer.Ordinal);
    private readonly ITunnelStore _store;
    private readonly ISecretVault _vault;
    private readonly IEventBus _bus;
    private readonly ITenantContext _tenant;
    private readonly TunnelServerOptions _o;
    private readonly TimeProvider _time;
    private readonly ILogger<TunnelGateway> _logger;

    public TunnelGateway(ITunnelStore store, ISecretVault vault, IEventBus bus, ITenantContext tenant, IOptions<TunnelServerOptions> options, TimeProvider time, ILogger<TunnelGateway> logger)
    {
        (_store, _vault, _bus, _tenant, _o, _time, _logger) = (store, vault, bus, tenant, options.Value, time, logger);
        // a rotated or revoked credential must drop the live agent, on whichever instance holds it
        _bus.Subscribe<SecretRotated>((e, _, ct) => OnSecretChanged(e.Ref));
        _bus.Subscribe<SecretRevoked>((e, _, ct) => OnSecretChanged(e.Ref));
    }

    private Task OnSecretChanged(string secretRef)
        => secretRef.StartsWith("tunnel/", StringComparison.Ordinal) && secretRef.Split('/') is [_, _, { Length: > 0 } id] ? DisconnectAsync(id, "credential changed") : Task.CompletedTask;

    public bool IsConnected(string tunnelId) => _sessions.ContainsKey(tunnelId);

    public async Task DisconnectAsync(string tunnelId, string reason)
    {
        if (_sessions.TryGetValue(tunnelId, out var s)) await s.CloseAsync(reason);
    }

    public async Task<TunnelResponse> SendAsync(string tunnelId, TunnelRequest request, TimeSpan? timeout = null, CancellationToken ct = default)
    {
        if (!_tenant.IsSystem) _ = _tenant.RequireTenantId();
        if (!_sessions.TryGetValue(tunnelId, out var session) || (!_tenant.IsSystem && session.TenantId != _tenant.TenantId))
        {
            // distinguish "not yours / doesn't exist" from "yours but offline" without leaking other tenants' tunnels
            if (await _store.GetAsync(tunnelId, ct) is null) throw new TunnelNotFoundException(tunnelId);
            throw new TunnelUnavailableException(tunnelId);
        }
        return await session.RequestAsync(request, timeout ?? _o.RequestTimeout, _o.MaxBodyBytes, ct);
    }

    public HttpClient CreateHttpClient(string tunnelId, TimeSpan? timeout = null)
        => new(new TunnelHttpHandler(this, tunnelId, timeout)) { BaseAddress = new Uri("http://tunnel.invalid/"), Timeout = Timeout.InfiniteTimeSpan };

    // ---- the agent-facing endpoint ------------------------------------------------------------------------

    public async Task HandleConnectionAsync(HttpContext http)
    {
        if (!http.WebSockets.IsWebSocketRequest)
        {
            http.Response.StatusCode = StatusCodes.Status400BadRequest;
            await http.Response.WriteAsync("A WebSocket upgrade is required (is app.UseWebSockets() in the pipeline?).", http.RequestAborted);
            return;
        }

        var tunnel = await AuthenticateAsync(http.Request.Headers.Authorization.ToString(), http.RequestAborted);
        if (tunnel is null)
        {
            http.Response.StatusCode = StatusCodes.Status401Unauthorized;     // identical for unknown, disabled and wrong-secret: no oracle
            return;
        }

        using var ws = await http.WebSockets.AcceptWebSocketAsync(new WebSocketAcceptContext { KeepAliveInterval = _o.KeepAliveInterval, KeepAliveTimeout = _o.KeepAliveTimeout });

        TunnelFrame? hello;
        using (var helloCts = CancellationTokenSource.CreateLinkedTokenSource(http.RequestAborted))
        {
            helloCts.CancelAfter(_o.HelloTimeout);
            try { hello = await FrameIO.ReadAsync(ws, 8 * 1024, helloCts.Token); }
            catch (OperationCanceledException) { hello = null; }
        }
        if (hello is not { Type: "hello", Protocol: TunnelFrame.ProtocolVersion })
        {
            await FrameIO.CloseAsync(ws, WebSocketCloseStatus.ProtocolError, "Expected a hello frame with a supported protocol version.");
            return;
        }

        using var session = new TunnelSession(tunnel.Id, tunnel.TenantId, ws, _o, _logger);
        if (_sessions.TryGetValue(tunnel.Id, out var previous)) await previous.CloseAsync("replaced by a newer connection");
        _sessions[tunnel.Id] = session;

        _logger.LogInformation("Tunnel {Tunnel} connected (agent {Agent})", tunnel.Id, hello.AgentVersion);
        await Safe(() => _store.TouchConnectedAsync(tunnel.Id, _time.GetUtcNow(), CancellationToken.None));
        await Safe(() => _bus.PublishAsync(new TunnelConnected(tunnel.Id, tunnel.TenantId, hello.AgentVersion), new PublishOptions { TenantId = tunnel.TenantId }));

        string reason;
        try { reason = await session.RunAsync(http.RequestAborted); }
        finally { _sessions.TryRemove(new KeyValuePair<string, TunnelSession>(tunnel.Id, session)); }

        _logger.LogInformation("Tunnel {Tunnel} disconnected: {Reason}", tunnel.Id, reason);
        await Safe(() => _bus.PublishAsync(new TunnelDisconnected(tunnel.Id, tunnel.TenantId, reason), new PublishOptions { TenantId = tunnel.TenantId }));
    }

    private async Task<TunnelInfo?> AuthenticateAsync(string authorization, CancellationToken ct)
    {
        const string scheme = "Bearer ";
        if (!authorization.StartsWith(scheme, StringComparison.OrdinalIgnoreCase) || !TunnelCredential.TryParse(authorization[scheme.Length..].Trim(), out var id, out var presented)) return null;
        var tunnel = await _store.FindAnyAsync(id, ct);
        if (tunnel is null) return null;
        try
        {
            var stored = (await _vault.GetAsync(_o.GatewayPrincipal, TunnelCredential.SecretRef(tunnel.TenantId, id), ct)).Value;
            return TunnelCredential.SecretsEqual(stored, presented) && !tunnel.Disabled ? tunnel : null;
        }
        catch (KeepException) { return null; }     // revoked, missing or not granted
    }

    private async Task Safe(Func<Task> action)
    {
        try { await action(); }
        catch (Exception ex) when (ex is not OperationCanceledException) { _logger.LogWarning(ex, "Tunnel bookkeeping failed"); }
    }
}

/// <summary>One connected agent: correlates requests with responses over the socket.</summary>
internal sealed class TunnelSession(string id, string tenantId, WebSocket ws, TunnelServerOptions options, ILogger logger) : IDisposable
{
    private readonly ConcurrentDictionary<string, TaskCompletionSource<TunnelFrame>> _pending = new();
    private readonly SemaphoreSlim _send = new(1, 1);
    private readonly CancellationTokenSource _stop = new();
    private string _closeReason = "connection closed";

    public string TenantId { get; } = tenantId;

    /// <summary>Reads frames until the agent goes away. Returns why.</summary>
    public async Task<string> RunAsync(CancellationToken ct)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, _stop.Token);
        try
        {
            while (!linked.IsCancellationRequested)
            {
                var frame = await FrameIO.ReadAsync(ws, options.MaxFrameBytes, linked.Token);
                if (frame is null) break;
                if (frame.Type is "response" or "error" && frame.Id is { } fid && _pending.TryRemove(fid, out var tcs)) tcs.TrySetResult(frame);
                else logger.LogDebug("Tunnel {Tunnel}: ignoring frame '{Type}'", id, frame.Type);
            }
        }
        catch (OperationCanceledException) { }
        catch (WebSocketException ex) { _closeReason = ex.Message; }
        finally
        {
            foreach (var kv in _pending) if (_pending.TryRemove(kv.Key, out var tcs)) tcs.TrySetException(new TunnelUnavailableException(id, "The agent disconnected."));
        }
        return _closeReason;
    }

    public async Task<TunnelResponse> RequestAsync(TunnelRequest req, TimeSpan timeout, int maxBody, CancellationToken ct)
    {
        if (req.Body is { Length: var n } && n > maxBody) throw new TunnelRelayException($"Request body of {n} bytes exceeds the {maxBody}-byte limit.");
        var requestId = Guid.NewGuid().ToString("N");
        var tcs = new TaskCompletionSource<TunnelFrame>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pending[requestId] = tcs;
        try
        {
            await SendFrameAsync(new TunnelFrame
            {
                Type = "request", Id = requestId, Method = req.Method, Path = req.Path, Body = req.Body,
                Headers = req.Headers?.ToDictionary(k => k.Key, k => k.Value),
            }, ct);

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(timeout);
            TunnelFrame reply;
            try { reply = await tcs.Task.WaitAsync(timeoutCts.Token); }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                await CancelAsync(requestId);
                throw new TunnelTimeoutException(id, timeout);
            }
            catch (OperationCanceledException) { await CancelAsync(requestId); throw; }

            if (reply.Type == "error") throw new TunnelRelayException(reply.Message ?? "The agent reported an error.");
            if (reply.Body is { Length: var rn } && rn > maxBody) throw new TunnelRelayException($"Response body of {rn} bytes exceeds the {maxBody}-byte limit.");
            return new TunnelResponse(reply.Status ?? 502, reply.Headers?.ToDictionary(k => k.Key, k => k.Value) ?? [], reply.Body ?? []);
        }
        catch (WebSocketException ex) { throw new TunnelUnavailableException(id, ex.Message); }
        catch (ObjectDisposedException) { throw new TunnelUnavailableException(id, "The agent disconnected."); }
        finally { _pending.TryRemove(requestId, out _); }
    }

    private async Task CancelAsync(string requestId)
    {
        _pending.TryRemove(requestId, out _);
        try { await SendFrameAsync(new TunnelFrame { Type = "cancel", Id = requestId }, CancellationToken.None); } catch (Exception ex) when (ex is WebSocketException or ObjectDisposedException or InvalidOperationException) { }
    }

    private async Task SendFrameAsync(TunnelFrame frame, CancellationToken ct)
    {
        await _send.WaitAsync(ct);
        try
        {
            if (ws.State != WebSocketState.Open) throw new TunnelUnavailableException(id, "The agent disconnected.");
            await FrameIO.SendAsync(ws, frame, ct);
        }
        finally { _send.Release(); }
    }

    public async Task CloseAsync(string reason)
    {
        _closeReason = reason;
        await FrameIO.CloseAsync(ws, WebSocketCloseStatus.PolicyViolation, reason);
        try { await _stop.CancelAsync(); } catch (ObjectDisposedException) { }
    }

    public void Dispose() { _stop.Dispose(); _send.Dispose(); }
}

internal sealed class TunnelHttpHandler(ITunnelClient client, string tunnelId, TimeSpan? timeout) : HttpMessageHandler
{
    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
    {
        var headers = new Dictionary<string, string[]>(StringComparer.OrdinalIgnoreCase);
        foreach (var h in request.Headers) headers[h.Key] = [.. h.Value];
        byte[]? body = null;
        if (request.Content is not null)
        {
            body = await request.Content.ReadAsByteArrayAsync(ct);
            foreach (var h in request.Content.Headers) headers[h.Key] = [.. h.Value];
        }
        var uri = request.RequestUri ?? throw new InvalidOperationException("A relative or absolute request URI is required.");
        TunnelResponse r;
        try { r = await client.SendAsync(tunnelId, new TunnelRequest(request.Method.Method, uri.PathAndQuery, headers, body), timeout, ct); }
        catch (TunnelException ex) { throw new HttpRequestException(ex.Message, ex); }

        var response = new HttpResponseMessage((HttpStatusCode)r.StatusCode) { RequestMessage = request, Content = new ByteArrayContent(r.Body) };
        foreach (var (k, v) in r.Headers)
            if (!response.Headers.TryAddWithoutValidation(k, v)) response.Content.Headers.TryAddWithoutValidation(k, v);
        return response;
    }
}

/// <summary>Forces the gateway (and so its Mesh subscriptions) to exist from startup, so revocations are never missed.</summary>
internal sealed class TunnelGatewayHost(TunnelGateway gateway) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken) { _ = gateway; return Task.CompletedTask; }
    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

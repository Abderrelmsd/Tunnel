using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Net.WebSockets;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Wire;
using Wire.Resilience;

namespace Tunnel;

/// <summary>Opens the outbound WebSocket. Replaceable for tests; the default is a <see cref="ClientWebSocket"/> sending the credential as a bearer token.</summary>
public interface ITunnelConnector
{
    /// <exception cref="TunnelAuthException">The server rejected the credential (HTTP 401/403). Not retried.</exception>
    Task<WebSocket> ConnectAsync(Uri serverUrl, string credential, CancellationToken cancellationToken);
}

internal sealed class ClientWebSocketConnector : ITunnelConnector
{
    public async Task<WebSocket> ConnectAsync(Uri serverUrl, string credential, CancellationToken ct)
    {
        var ws = new ClientWebSocket();
        ws.Options.SetRequestHeader("Authorization", "Bearer " + credential);
        ws.Options.KeepAliveInterval = TimeSpan.FromSeconds(15);
        try { await ws.ConnectAsync(serverUrl, ct); return ws; }
        catch (WebSocketException) when (ws.HttpStatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
        {
            ws.Dispose();
            throw new TunnelAuthException("The tunnel gateway rejected this agent's credential.");
        }
        catch { ws.Dispose(); throw; }
    }
}

/// <summary>
/// The customer-side agent: holds one outbound WebSocket to the gateway and relays each request it receives to the configured local target.
/// No inbound port is ever opened. Connection attempts go through Wire's resilience executor (retries with backoff + circuit breaker).
/// </summary>
public sealed class TunnelAgent(ITunnelConnector connector, IResilienceExecutor resilience, IHttpClientFactory httpFactory, IOptions<TunnelAgentOptions> options, TimeProvider time, ILogger<TunnelAgent> logger)
    : BackgroundService
{
    public const string HttpClientName = "tunnel-target";
    private static readonly HashSet<string> Methods = new(StringComparer.OrdinalIgnoreCase) { "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS" };
    private static readonly HashSet<string> HopByHop = new(StringComparer.OrdinalIgnoreCase)
    {
        "Host", "Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "TE", "Trailer", "Transfer-Encoding", "Upgrade", "Content-Length",
    };

    private readonly TunnelAgentOptions _o = options.Value;
    private readonly Uri _server = new(options.Value.ServerUrl);
    private readonly Uri _target = new(options.Value.TargetBaseUrl.EndsWith('/') ? options.Value.TargetBaseUrl : options.Value.TargetBaseUrl + "/");

    /// <summary>True once connected and until the connection drops.</summary>
    public bool IsConnected { get; private set; }
    /// <summary>Set when the gateway rejected the credential; the agent stops (retrying would just hammer the gateway).</summary>
    public bool CredentialRejected { get; private set; }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var delay = _o.ReconnectDelay;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var ws = await ConnectAsync(stoppingToken);
                delay = _o.ReconnectDelay;
                await ServeAsync(ws, stoppingToken);
                logger.LogWarning("Tunnel connection closed; reconnecting");
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (TunnelAuthException ex) { CredentialRejected = true; logger.LogCritical("{Message} The agent will not retry; issue a new credential.", ex.Message); return; }
            catch (Exception ex) { logger.LogWarning(ex, "Could not reach the tunnel gateway; next attempt in {Delay}", delay); }
            finally { IsConnected = false; }

            try { await Task.Delay(Jitter(delay), time, stoppingToken); } catch (OperationCanceledException) { break; }
            delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, _o.MaxReconnectDelay.Ticks));
        }
    }

    private Task<WebSocket> ConnectAsync(CancellationToken ct)
        => resilience.ExecuteAsync(new WireOperation("tunnel-connect", "tunnel:" + _server.Authority, _o.Connect),
            token => connector.ConnectAsync(_server, _o.Credential, token),
            isTransient: ex => ex is not TunnelAuthException and not OperationCanceledException,
            cancellationToken: ct);

    private static TimeSpan Jitter(TimeSpan d) => d + TimeSpan.FromMilliseconds(Random.Shared.NextDouble() * d.TotalMilliseconds * 0.2);

    /// <summary>Serves one connection until it drops. Public so hosts and tests can drive a single session.</summary>
    public async Task ServeAsync(WebSocket ws, CancellationToken ct)
    {
        using var _ = ws;
        var inflight = new Dictionary<string, CancellationTokenSource>();
        var gate = new SemaphoreSlim(_o.MaxConcurrentRequests);
        var send = new SemaphoreSlim(1, 1);
        var tasks = new List<Task>();

        async Task Send(TunnelFrame f)
        {
            await send.WaitAsync(CancellationToken.None);
            try { if (ws.State == WebSocketState.Open) await FrameIO.SendAsync(ws, f, CancellationToken.None); }
            catch (WebSocketException) { /* the read loop notices the drop */ }
            finally { send.Release(); }
        }

        await Send(new TunnelFrame { Type = "hello", Protocol = TunnelFrame.ProtocolVersion, AgentVersion = _o.AgentVersion });
        IsConnected = true;
        logger.LogInformation("Tunnel connected to {Server}, relaying to {Target}", _server.GetLeftPart(UriPartial.Path), _target);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var frame = await FrameIO.ReadAsync(ws, _o.MaxFrameBytes, ct);
                if (frame is null) break;

                if (frame.Type == "cancel" && frame.Id is { } cid) { lock (inflight) if (inflight.TryGetValue(cid, out var c)) c.Cancel(); continue; }
                if (frame.Type != "request" || frame.Id is not { } id) continue;

                await gate.WaitAsync(ct);                                          // back-pressure: at most MaxConcurrentRequests in flight
                var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                lock (inflight) inflight[id] = cts;
                tasks.Add(Task.Run(async () =>
                {
                    try { await Send(await RelayAsync(frame, cts.Token)); }
                    finally { lock (inflight) inflight.Remove(id); cts.Dispose(); gate.Release(); }
                }, CancellationToken.None));
                tasks.RemoveAll(t => t.IsCompleted);
            }
        }
        catch (OperationCanceledException) { }
        catch (WebSocketException ex) { logger.LogDebug(ex, "Tunnel socket dropped"); }
        finally
        {
            IsConnected = false;
            lock (inflight) foreach (var c in inflight.Values) c.Cancel();
            await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(5)).ContinueWith(_ => { });
            await FrameIO.CloseAsync(ws, WebSocketCloseStatus.NormalClosure, "agent stopping");
        }
    }

    internal async Task<TunnelFrame> RelayAsync(TunnelFrame req, CancellationToken ct)
    {
        TunnelFrame Error(string m) => new() { Type = "error", Id = req.Id, Message = m };
        if (!TryResolve(req.Method, req.Path, out var uri, out var refusal)) { logger.LogWarning("Refused relayed request {Method} {Path}: {Reason}", req.Method, req.Path, refusal); return Error(refusal); }

        try
        {
            using var message = new HttpRequestMessage(new HttpMethod(req.Method!.ToUpperInvariant()), uri);
            if (req.Body is { Length: > 0 } body)
            {
                if (body.Length > _o.MaxBodyBytes) return Error($"Request body exceeds {_o.MaxBodyBytes} bytes.");
                message.Content = new ByteArrayContent(body);
            }
            foreach (var (k, v) in req.Headers ?? [])
            {
                if (HopByHop.Contains(k)) continue;
                if (!message.Headers.TryAddWithoutValidation(k, v)) (message.Content ??= new ByteArrayContent([])).Headers.TryAddWithoutValidation(k, v);
            }

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(_o.RequestTimeout);
            using var response = await httpFactory.CreateClient(HttpClientName).SendAsync(message, HttpCompletionOption.ResponseHeadersRead, timeout.Token);

            var bytes = await ReadCappedAsync(response.Content, _o.MaxBodyBytes, timeout.Token);
            if (bytes is null) return Error($"Local response exceeds {_o.MaxBodyBytes} bytes.");

            var headers = new Dictionary<string, string[]>(StringComparer.OrdinalIgnoreCase);
            foreach (var h in response.Headers.Concat(response.Content.Headers)) if (!HopByHop.Contains(h.Key)) headers[h.Key] = [.. h.Value];
            return new TunnelFrame { Type = "response", Id = req.Id, Status = (int)response.StatusCode, Headers = headers, Body = bytes };
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { return Error("Cancelled."); }
        catch (OperationCanceledException) { return Error($"The local target did not answer within {_o.RequestTimeout}."); }
        catch (Exception ex) when (ex is HttpRequestException or SocketException or IOException)
        {
            logger.LogWarning(ex, "Local target failed for {Method} {Path}", req.Method, req.Path);
            return Error("The local target could not be reached: " + (ex.InnerException?.Message ?? ex.Message));
        }
    }

    private static async Task<byte[]?> ReadCappedAsync(HttpContent content, int max, CancellationToken ct)
    {
        if (content.Headers.ContentLength is { } len && len > max) return null;
        await using var stream = await content.ReadAsStreamAsync(ct);
        using var ms = new MemoryStream();
        var buffer = new byte[16 * 1024];
        int n;
        while ((n = await stream.ReadAsync(buffer, ct)) > 0)
        {
            if (ms.Length + n > max) return null;
            ms.Write(buffer, 0, n);
        }
        return ms.ToArray();
    }

    /// <summary>The relay only ever reaches the configured target: relative path, no traversal, same host, inside the base path, and (optionally) an allowed prefix.</summary>
    internal bool TryResolve(string? method, string? path, out Uri uri, out string refusal)
    {
        uri = _target; refusal = "";
        if (method is null || !Methods.Contains(method)) { refusal = "Method not allowed."; return false; }
        var raw = (path ?? "").Split('?', 2)[0];
        if (string.IsNullOrEmpty(path) || path[0] != '/' || path.StartsWith("//", StringComparison.Ordinal) || raw.Contains('\\') || raw.Contains("://", StringComparison.Ordinal)) { refusal = "Path must be a single-slash-rooted relative path."; return false; }

        var decoded = Uri.UnescapeDataString(raw);
        if (decoded.Split('/').Any(s => s is ".." or ".") || decoded.Contains('\0')) { refusal = "Path traversal is not allowed."; return false; }
        if (_o.AllowedPathPrefixes.Count > 0 && !_o.AllowedPathPrefixes.Any(p => decoded.StartsWith(p, StringComparison.Ordinal))) { refusal = "Path is not in the allowed list."; return false; }

        if (!Uri.TryCreate(_target, path[1..], out var candidate) || candidate.Authority != _target.Authority || candidate.Scheme != _target.Scheme
            || !candidate.AbsolutePath.StartsWith(_target.AbsolutePath, StringComparison.Ordinal)) { refusal = "Path escapes the configured target."; return false; }
        uri = candidate;
        return true;
    }
}

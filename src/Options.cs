using Microsoft.Extensions.Options;

namespace Tunnel;

/// <summary>Gateway (server) side.</summary>
public sealed class TunnelServerOptions
{
    public const string SectionName = "Tunnel";
    /// <summary>The Keep principal the gateway reads tunnel secrets as. Grants are created per tunnel for exactly this principal.</summary>
    public string GatewayPrincipal { get; set; } = "tunnel-gateway";
    public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(30);
    /// <summary>Largest request or response body relayed (each direction).</summary>
    public int MaxBodyBytes { get; set; } = 5 * 1024 * 1024;
    public TimeSpan KeepAliveInterval { get; set; } = TimeSpan.FromSeconds(15);
    /// <summary>Drop an agent that stops answering pings for this long, freeing its slot for a reconnect.</summary>
    public TimeSpan KeepAliveTimeout { get; set; } = TimeSpan.FromSeconds(45);
    /// <summary>How long an agent has after the upgrade to send its hello frame.</summary>
    public TimeSpan HelloTimeout { get; set; } = TimeSpan.FromSeconds(10);
    /// <summary>Applied on top of MaxBodyBytes (base64 + JSON envelope).</summary>
    internal int MaxFrameBytes => (int)Math.Min(int.MaxValue, MaxBodyBytes * 4L / 3 + 64 * 1024);
}

internal sealed class TunnelServerOptionsValidator : IValidateOptions<TunnelServerOptions>
{
    public ValidateOptionsResult Validate(string? name, TunnelServerOptions o)
    {
        var errors = new List<string>();
        if (string.IsNullOrWhiteSpace(o.GatewayPrincipal)) errors.Add("GatewayPrincipal is required.");
        if (o.RequestTimeout <= TimeSpan.Zero) errors.Add("RequestTimeout must be positive.");
        if (o.MaxBodyBytes < 1024) errors.Add("MaxBodyBytes must be at least 1024.");
        if (o.KeepAliveInterval <= TimeSpan.Zero || o.KeepAliveTimeout <= o.KeepAliveInterval) errors.Add("KeepAliveTimeout must exceed a positive KeepAliveInterval.");
        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }
}

/// <summary>Agent (customer network) side.</summary>
public sealed class TunnelAgentOptions
{
    public const string SectionName = "Tunnel:Agent";
    /// <summary>The gateway's tunnel endpoint, e.g. <c>wss://tunnel.example.com/tunnel/connect</c>.</summary>
    public string ServerUrl { get; set; } = "";
    /// <summary>The credential issued when the tunnel was created (<c>qtn1.…</c>). Keep it in a secret store, not in source control.</summary>
    public string Credential { get; set; } = "";
    /// <summary>The only place requests are relayed to, e.g. <c>http://erp.internal:8080/</c>. Requests can't escape its host, and (if set) its path prefix.</summary>
    public string TargetBaseUrl { get; set; } = "";
    /// <summary>When set, relayed paths must start with one of these (e.g. <c>/api/</c>).</summary>
    public List<string> AllowedPathPrefixes { get; set; } = [];
    public int MaxConcurrentRequests { get; set; } = 32;
    public int MaxBodyBytes { get; set; } = 5 * 1024 * 1024;
    public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(25);
    /// <summary>Pause between reconnect rounds after Wire's own connect retries are exhausted (or its circuit is open); doubles up to <see cref="MaxReconnectDelay"/>.</summary>
    public TimeSpan ReconnectDelay { get; set; } = TimeSpan.FromSeconds(2);
    public TimeSpan MaxReconnectDelay { get; set; } = TimeSpan.FromMinutes(1);
    public string AgentVersion { get; set; } = typeof(TunnelAgentOptions).Assembly.GetName().Version?.ToString() ?? "0";
    /// <summary>Wire resilience policy for establishing the connection (retries with backoff, circuit breaker).</summary>
    public Wire.ResiliencePolicy Connect { get; set; } = new() { MaxRetries = 4, BaseDelay = TimeSpan.FromSeconds(1), MaxDelay = TimeSpan.FromSeconds(15), AttemptTimeout = TimeSpan.FromSeconds(20) };
    internal int MaxFrameBytes => (int)Math.Min(int.MaxValue, MaxBodyBytes * 4L / 3 + 64 * 1024);
}

internal sealed class TunnelAgentOptionsValidator : IValidateOptions<TunnelAgentOptions>
{
    public ValidateOptionsResult Validate(string? name, TunnelAgentOptions o)
    {
        var errors = new List<string>();
        if (!Uri.TryCreate(o.ServerUrl, UriKind.Absolute, out var s) || s.Scheme is not ("ws" or "wss")) errors.Add("ServerUrl must be an absolute ws:// or wss:// URL.");
        if (!TunnelCredential.TryParse(o.Credential, out _, out _)) errors.Add("Credential is missing or malformed.");
        if (!Uri.TryCreate(o.TargetBaseUrl, UriKind.Absolute, out var t) || t.Scheme is not ("http" or "https")) errors.Add("TargetBaseUrl must be an absolute http(s) URL.");
        if (o.MaxConcurrentRequests < 1) errors.Add("MaxConcurrentRequests must be >= 1.");
        if (o.MaxBodyBytes < 1024) errors.Add("MaxBodyBytes must be at least 1024.");
        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }
}

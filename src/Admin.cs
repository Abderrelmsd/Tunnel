using Microsoft.Extensions.Logging;
using Bedrock;
using Keep;

namespace Tunnel;

/// <summary>A newly issued credential. <see cref="Credential"/> is shown here and nowhere else — store it in the agent's secret store.</summary>
public sealed record IssuedTunnel(TunnelInfo Tunnel, string Credential);

/// <summary>Management of a tenant's tunnels. All calls act on the ambient tenant.</summary>
public interface ITunnelAdmin
{
    Task<IssuedTunnel> CreateAsync(string name, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<TunnelInfo>> ListAsync(CancellationToken cancellationToken = default);
    Task<TunnelInfo> GetAsync(string tunnelId, CancellationToken cancellationToken = default);
    Task<bool> IsConnectedAsync(string tunnelId, CancellationToken cancellationToken = default);
    /// <summary>Issues a new credential; the old one stops working at once and a connected agent is dropped.</summary>
    Task<IssuedTunnel> RotateCredentialAsync(string tunnelId, CancellationToken cancellationToken = default);
    /// <summary>Disabled tunnels refuse connections; a connected agent is dropped.</summary>
    Task SetDisabledAsync(string tunnelId, bool disabled, CancellationToken cancellationToken = default);
    /// <summary>Removes the tunnel, destroys its secret in Keep and drops the agent.</summary>
    Task DeleteAsync(string tunnelId, CancellationToken cancellationToken = default);
}

internal sealed class TunnelAdmin(ITunnelStore store, ISecretAdmin keep, ITenantContext tenant, TunnelGateway gateway, TimeProvider time, Microsoft.Extensions.Options.IOptions<TunnelServerOptions> options,
    ILogger<TunnelAdmin> logger) : ITunnelAdmin
{
    public async Task<IssuedTunnel> CreateAsync(string name, CancellationToken ct = default)
    {
        var tenantId = tenant.RequireTenantId();
        if (string.IsNullOrWhiteSpace(name) || name.Length > 200) throw new ArgumentException("Name is required (max 200 characters).", nameof(name));

        var info = new TunnelInfo(TunnelCredential.NewTunnelId(), tenantId, name.Trim(), false, time.GetUtcNow(), null);
        var secret = TunnelCredential.NewSecret();
        var secretRef = TunnelCredential.SecretRef(tenantId, info.Id);
        await keep.PutAsync(secretRef, secret, ct);
        await keep.GrantAsync(options.Value.GatewayPrincipal, secretRef, ct);
        try { await store.AddAsync(info, ct); }
        catch { await keep.RevokeAsync(secretRef, CancellationToken.None); throw; }
        logger.LogInformation("Tunnel {Tunnel} created for tenant {Tenant}", info.Id, tenantId);
        return new IssuedTunnel(info, TunnelCredential.Format(info.Id, secret));
    }

    public Task<IReadOnlyList<TunnelInfo>> ListAsync(CancellationToken ct = default) => store.ListAsync(ct);

    public async Task<TunnelInfo> GetAsync(string id, CancellationToken ct = default) => await store.GetAsync(id, ct) ?? throw new TunnelNotFoundException(id);

    public async Task<bool> IsConnectedAsync(string id, CancellationToken ct = default) { await GetAsync(id, ct); return gateway.IsConnected(id); }

    public async Task<IssuedTunnel> RotateCredentialAsync(string id, CancellationToken ct = default)
    {
        var info = await GetAsync(id, ct);
        var secret = TunnelCredential.NewSecret();
        await keep.RotateAsync(TunnelCredential.SecretRef(info.TenantId, id), secret, ct);
        await gateway.DisconnectAsync(id, "credential rotated");
        return new IssuedTunnel(info, TunnelCredential.Format(id, secret));
    }

    public async Task SetDisabledAsync(string id, bool disabled, CancellationToken ct = default)
    {
        if (!await store.SetDisabledAsync(id, disabled, ct)) throw new TunnelNotFoundException(id);
        if (disabled) await gateway.DisconnectAsync(id, "tunnel disabled");
    }

    public async Task DeleteAsync(string id, CancellationToken ct = default)
    {
        var info = await GetAsync(id, ct);
        await store.DeleteAsync(id, ct);
        try { await keep.RevokeAsync(TunnelCredential.SecretRef(info.TenantId, id), ct); }
        catch (SecretNotFoundException) { /* already gone */ }
        await gateway.DisconnectAsync(id, "tunnel deleted");
    }
}

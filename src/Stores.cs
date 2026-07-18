using Microsoft.EntityFrameworkCore;
using Bedrock;
using Tunnel.Data;

namespace Tunnel;

/// <summary>Tunnel records. Everything is tenant-scoped except <see cref="FindAnyAsync"/> and <see cref="TouchConnectedAsync"/>, which the gateway uses before any tenant is known (an agent connecting).</summary>
public interface ITunnelStore
{
    Task AddAsync(TunnelInfo tunnel, CancellationToken ct);
    Task<TunnelInfo?> GetAsync(string id, CancellationToken ct);
    Task<IReadOnlyList<TunnelInfo>> ListAsync(CancellationToken ct);
    Task<bool> SetDisabledAsync(string id, bool disabled, CancellationToken ct);
    Task<bool> DeleteAsync(string id, CancellationToken ct);
    Task<TunnelInfo?> FindAnyAsync(string id, CancellationToken ct);
    Task TouchConnectedAsync(string id, DateTimeOffset at, CancellationToken ct);
}

public sealed class InMemoryTunnelStore(ITenantContext tenant) : ITunnelStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, TunnelInfo> _items = [];
    private bool Visible(TunnelInfo t) => tenant.IsSystem || t.TenantId == tenant.TenantId;

    public Task AddAsync(TunnelInfo t, CancellationToken ct) { lock (_gate) _items[t.Id] = t; return Task.CompletedTask; }
    public Task<TunnelInfo?> GetAsync(string id, CancellationToken ct) { lock (_gate) return Task.FromResult(_items.GetValueOrDefault(id) is { } t && Visible(t) ? t : null); }
    public Task<IReadOnlyList<TunnelInfo>> ListAsync(CancellationToken ct) { lock (_gate) return Task.FromResult<IReadOnlyList<TunnelInfo>>(_items.Values.Where(Visible).OrderBy(t => t.CreatedAt).ToList()); }

    public Task<bool> SetDisabledAsync(string id, bool disabled, CancellationToken ct)
    {
        lock (_gate)
        {
            if (_items.GetValueOrDefault(id) is not { } t || !Visible(t)) return Task.FromResult(false);
            _items[id] = t with { Disabled = disabled };
            return Task.FromResult(true);
        }
    }

    public Task<bool> DeleteAsync(string id, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult(_items.GetValueOrDefault(id) is { } t && Visible(t) && _items.Remove(id));
    }

    public Task<TunnelInfo?> FindAnyAsync(string id, CancellationToken ct) { lock (_gate) return Task.FromResult(_items.GetValueOrDefault(id)); }

    public Task TouchConnectedAsync(string id, DateTimeOffset at, CancellationToken ct)
    {
        lock (_gate) if (_items.GetValueOrDefault(id) is { } t) _items[id] = t with { LastConnectedAt = at };
        return Task.CompletedTask;
    }
}

public sealed class EfTunnelStore(ITunnelDbFactory dbs) : ITunnelStore
{
    public async Task AddAsync(TunnelInfo t, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        db.Tunnels.Add(new TunnelRow { Id = t.Id, TenantId = t.TenantId, Name = t.Name, Disabled = t.Disabled, CreatedAt = t.CreatedAt, LastConnectedAt = t.LastConnectedAt });
        await db.SaveChangesAsync(ct);
    }

    public async Task<TunnelInfo?> GetAsync(string id, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        return (await db.Tunnels.AsNoTracking().FirstOrDefaultAsync(t => t.Id == id, ct)) is { } r ? Map(r) : null;
    }

    public async Task<IReadOnlyList<TunnelInfo>> ListAsync(CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        return (await db.Tunnels.AsNoTracking().OrderBy(t => t.CreatedAt).ToListAsync(ct)).Select(Map).ToList();
    }

    public async Task<bool> SetDisabledAsync(string id, bool disabled, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        var row = await db.Tunnels.FirstOrDefaultAsync(t => t.Id == id, ct);
        if (row is null) return false;
        row.Disabled = disabled;
        await db.SaveChangesAsync(ct);
        return true;
    }

    public async Task<bool> DeleteAsync(string id, CancellationToken ct)
    {
        await using var db = dbs.CreateTenant();
        var row = await db.Tunnels.FirstOrDefaultAsync(t => t.Id == id, ct);
        if (row is null) return false;
        db.Tunnels.Remove(row);
        await db.SaveChangesAsync(ct);
        return true;
    }

    public async Task<TunnelInfo?> FindAnyAsync(string id, CancellationToken ct)
    {
        await using var db = dbs.CreateSystem();
        return (await db.Tunnels.AsNoTracking().FirstOrDefaultAsync(t => t.Id == id, ct)) is { } r ? Map(r) : null;
    }

    public async Task TouchConnectedAsync(string id, DateTimeOffset at, CancellationToken ct)
    {
        await using var db = dbs.CreateSystem();
        var row = await db.Tunnels.FirstOrDefaultAsync(t => t.Id == id, ct);
        if (row is null) return;
        row.LastConnectedAt = at;
        await db.SaveChangesAsync(ct);
    }

    private static TunnelInfo Map(TunnelRow r) => new(r.Id, r.TenantId, r.Name, r.Disabled, r.CreatedAt, r.LastConnectedAt);
}

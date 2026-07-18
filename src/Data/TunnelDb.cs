using Microsoft.EntityFrameworkCore;
using Bedrock;

namespace Tunnel.Data;

public class TunnelRow : ITenantScoped
{
    public string Id { get; set; } = "";
    public string TenantId { get; set; } = "";
    public string Name { get; set; } = "";
    public bool Disabled { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? LastConnectedAt { get; set; }
}

public sealed class TunnelDb(DbContextOptions<TunnelDb> options, ITenantContext tenant) : BedrockDbContext(options, tenant)
{
    public DbSet<TunnelRow> Tunnels => Set<TunnelRow>();

    protected override void OnModelCreating(ModelBuilder mb)
    {
        mb.Entity<TunnelRow>(e =>
        {
            e.ToTable("tunnel_tunnels"); e.HasKey(x => x.Id);
            e.Property(x => x.Id).HasMaxLength(40); e.Property(x => x.Name).HasMaxLength(200);
        });
        base.OnModelCreating(mb);
    }

    public string GenerateSchemaScript() => this.GenerateScript();
}

public interface ITunnelDbFactory
{
    TunnelDb CreateTenant();
    /// <summary>Cross-tenant: the gateway authenticates agents before any tenant is known.</summary>
    TunnelDb CreateSystem();
}

internal sealed class BedrockTunnelDbFactory(IBedrockDbContextFactory<TunnelDb> inner, ITenantContextAccessor tenants) : ITunnelDbFactory
{
    public TunnelDb CreateTenant() => inner.CreateTenant();

    public TunnelDb CreateSystem()
    {
        using var _ = tenants.UseSystem();
        return inner.CreateSystem();
    }
}

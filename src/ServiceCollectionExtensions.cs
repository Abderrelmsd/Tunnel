using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Bedrock;
using Tunnel.Data;

namespace Tunnel;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the gateway side: tunnel admin, the request client and the agent endpoint's handler. Requires Keep (credentials), Mesh and Bedrock's tenant context.
    /// Map the endpoint with <see cref="MapTunnel"/> after <c>app.UseWebSockets()</c>. Storage is in-memory unless <see cref="AddTunnelBedrockData"/> is added.
    /// </summary>
    public static IServiceCollection AddTunnel(this IServiceCollection services, Action<TunnelServerOptions>? configure = null)
    {
        var o = services.AddOptions<TunnelServerOptions>();
        if (configure is not null) o.Configure(configure);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<TunnelServerOptions>, TunnelServerOptionsValidator>());
        services.AddOptionsWithValidateOnStart<TunnelServerOptions>();

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<ITunnelStore, InMemoryTunnelStore>();
        services.TryAddSingleton<TunnelGateway>();
        services.TryAddSingleton<ITunnelClient>(sp => sp.GetRequiredService<TunnelGateway>());
        services.TryAddSingleton<ITunnelAdmin, TunnelAdmin>();
        services.AddHostedService<TunnelGatewayHost>();
        return services;
    }

    public static IServiceCollection AddTunnelBedrockData(this IServiceCollection services)
    {
        services.AddBedrockDbContext<TunnelDb>();
        services.TryAddSingleton<ITunnelDbFactory, BedrockTunnelDbFactory>();
        services.RemoveAll<ITunnelStore>();
        services.AddSingleton<ITunnelStore, EfTunnelStore>();
        return services;
    }

    /// <summary>Maps the endpoint agents connect to (default <c>/tunnel/connect</c>). Authentication is the tunnel credential, so no other auth should be applied to this route.</summary>
    public static IEndpointConventionBuilder MapTunnel(this IEndpointRouteBuilder endpoints, string pattern = "/tunnel/connect")
        => endpoints.Map(pattern, (Microsoft.AspNetCore.Http.HttpContext ctx) => ctx.RequestServices.GetRequiredService<TunnelGateway>().HandleConnectionAsync(ctx));

    /// <summary>
    /// Registers the agent side: run it in a worker/console host. Uses Wire for connection resilience (<c>AddWire</c> is called for you if not already registered).
    /// Configure the local target's HTTP handler (custom certificates, proxies…) via the returned builder for <see cref="TunnelAgent.HttpClientName"/>.
    /// </summary>
    public static IHttpClientBuilder AddTunnelAgent(this IServiceCollection services, Action<TunnelAgentOptions> configure)
    {
        services.AddOptions<TunnelAgentOptions>().Configure(configure);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<TunnelAgentOptions>, TunnelAgentOptionsValidator>());
        services.AddOptionsWithValidateOnStart<TunnelAgentOptions>();

        if (!services.Any(d => d.ServiceType == typeof(Wire.Resilience.IResilienceExecutor))) Wire.ServiceCollectionExtensions.AddWire(services);
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<ITunnelConnector, ClientWebSocketConnector>();
        services.AddSingleton<TunnelAgent>();
        services.AddHostedService(sp => sp.GetRequiredService<TunnelAgent>());
        return services.AddHttpClient(TunnelAgent.HttpClientName, c => c.Timeout = Timeout.InfiniteTimeSpan)
            .ConfigurePrimaryHttpMessageHandler(() => new HttpClientHandler { AllowAutoRedirect = false, UseCookies = false });
    }
}

using System.Net;
using System.Net.WebSockets;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Bedrock;
using Cipher;
using Keep;
using Mesh;
using Tunnel.Data;

namespace Tunnel.Tests;

public sealed class FakeLocal : HttpMessageHandler
{
    public List<HttpRequestMessage> Requests { get; } = [];
    public List<string> Bodies { get; } = [];
    public Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> Handler { get; set; } = (_, _) => Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("hello") });
    public int InFlight; public int MaxInFlight; public int Cancelled;

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
    {
        var body = request.Content is null ? "" : await request.Content.ReadAsStringAsync(ct);
        lock (Requests) { Requests.Add(request); Bodies.Add(body); }
        var now = Interlocked.Increment(ref InFlight); lock (this) MaxInFlight = Math.Max(MaxInFlight, now);
        try { return await Handler(request, ct); }
        catch (OperationCanceledException) { Interlocked.Increment(ref Cancelled); throw; }
        finally { Interlocked.Decrement(ref InFlight); }
    }
}

public sealed class TestConnector(TestServer server) : ITunnelConnector
{
    public int Attempts;
    public async Task<WebSocket> ConnectAsync(Uri url, string credential, CancellationToken ct)
    {
        Interlocked.Increment(ref Attempts);
        var client = server.CreateWebSocketClient();
        client.ConfigureRequest = r => r.Headers["Authorization"] = "Bearer " + credential;
        try { return await client.ConnectAsync(new Uri("ws://localhost/tunnel/connect"), ct); }
        catch (InvalidOperationException ex) when (ex.Message.Contains("401")) { throw new TunnelAuthException("rejected"); }
    }
}

public sealed class Gateway : IAsyncDisposable
{
    public WebApplication App { get; }
    public TestServer Server { get; }
    public List<string> Events { get; } = [];
    public ITenantContextAccessor Tenants => App.Services.GetRequiredService<ITenantContextAccessor>();
    public ITunnelAdmin Admin => App.Services.GetRequiredService<ITunnelAdmin>();
    public ITunnelClient Client => App.Services.GetRequiredService<ITunnelClient>();
    public ISecretVault Vault => App.Services.GetRequiredService<ISecretVault>();
    private readonly List<IAsyncDisposable> _agents = [];

    private Gateway(WebApplication app) { App = app; Server = (TestServer)app.Services.GetRequiredService<Microsoft.AspNetCore.Hosting.Server.IServer>(); }

    public static async Task<Gateway> StartAsync(Action<TunnelServerOptions>? configure = null, Action<IServiceCollection>? more = null)
    {
        var b = WebApplication.CreateBuilder();
        b.WebHost.UseTestServer();
        b.Logging.ClearProviders();
        var ambient = new AmbientTenantContext();
        b.Services.AddSingleton(ambient); b.Services.AddSingleton<ITenantContextAccessor>(ambient); b.Services.AddSingleton<ITenantContext>(ambient);
        b.Services.AddCipher(); b.Services.AddMesh(); b.Services.AddKeep();
        b.Services.AddTunnel(configure);
        more?.Invoke(b.Services);
        var app = b.Build();
        app.UseWebSockets();
        app.MapTunnel();
        await app.StartAsync();
        var g = new Gateway(app);
        app.Services.GetRequiredService<IEventBus>().SubscribeRaw(null, (e, _) => { lock (g.Events) g.Events.Add(e.EventName); return Task.CompletedTask; });
        return g;
    }

    /// <summary>Starts an agent in its own DI container, wired to this gateway in memory.</summary>
    public async Task<AgentHandle> StartAgentAsync(string credential, Action<TunnelAgentOptions>? configure = null, FakeLocal? local = null)
    {
        local ??= new FakeLocal();
        var connector = new TestConnector(Server);
        var s = new ServiceCollection();
        s.AddLogging(l => l.SetMinimumLevel(LogLevel.None));
        s.AddSingleton<ITunnelConnector>(connector);
        s.AddTunnelAgent(o =>
        {
            o.ServerUrl = "ws://localhost/tunnel/connect"; o.Credential = credential; o.TargetBaseUrl = "http://erp.internal:8080/";
            o.ReconnectDelay = TimeSpan.FromMilliseconds(20); o.MaxReconnectDelay = TimeSpan.FromMilliseconds(100);
            o.Connect = new Wire.ResiliencePolicy { MaxRetries = 1, BaseDelay = TimeSpan.FromMilliseconds(5), MaxDelay = TimeSpan.FromMilliseconds(10), AttemptTimeout = TimeSpan.FromSeconds(5) };
            configure?.Invoke(o);
        }).ConfigurePrimaryHttpMessageHandler(() => local);
        var sp = s.BuildServiceProvider();
        var agent = sp.GetRequiredService<TunnelAgent>();
        await agent.StartAsync(default);
        var handle = new AgentHandle(sp, agent, local, connector);
        _agents.Add(handle);
        return handle;
    }

    public async Task<bool> WaitAsync(Func<bool> condition, int ms = 5000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(ms);
        while (DateTime.UtcNow < deadline) { if (condition()) return true; await Task.Delay(10); }
        return condition();
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var a in _agents) await a.DisposeAsync();
        await App.DisposeAsync();
    }
}

public sealed class AgentHandle(ServiceProvider sp, TunnelAgent agent, FakeLocal local, TestConnector connector) : IAsyncDisposable
{
    public TunnelAgent Agent => agent;
    public FakeLocal Local => local;
    public TestConnector Connector => connector;
    public async ValueTask DisposeAsync() { try { await agent.StopAsync(new CancellationTokenSource(2000).Token); } catch { } await sp.DisposeAsync(); }
}

public class RelayTests
{
    [Fact]
    public async Task A_request_travels_through_the_outbound_connection_to_the_local_target_and_back()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("Paris office");
        await using var agent = await gw.StartAgentAsync(issued.Credential);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(issued.Tunnel.Id)));
        Assert.True(await gw.Admin.IsConnectedAsync(issued.Tunnel.Id));

        agent.Local.Handler = (_, _) => Task.FromResult(new HttpResponseMessage(HttpStatusCode.Created)
        {
            Content = new StringContent("""{"id":42}""", Encoding.UTF8, "application/json"),
            Headers = { { "X-Trace", "abc" } },
        });
        var r = await gw.Client.SendAsync(issued.Tunnel.Id, new TunnelRequest("POST", "/api/orders?draft=1",
            new Dictionary<string, string[]> { ["X-Custom"] = ["1"], ["Content-Type"] = ["application/json"], ["Host"] = ["evil.example"], ["Connection"] = ["upgrade"] }, """{"sku":"A"}"""u8.ToArray()));

        Assert.Equal(201, r.StatusCode);
        Assert.Equal("""{"id":42}""", Encoding.UTF8.GetString(r.Body));
        Assert.Equal("abc", r.Headers["X-Trace"][0]);
        Assert.Contains("application/json", r.Headers["Content-Type"][0]);

        var seen = Assert.Single(agent.Local.Requests);
        Assert.Equal("http://erp.internal:8080/api/orders?draft=1", seen.RequestUri!.ToString());
        Assert.Equal(HttpMethod.Post, seen.Method);
        Assert.Equal("""{"sku":"A"}""", agent.Local.Bodies[0]);
        Assert.Equal("1", seen.Headers.GetValues("X-Custom").Single());
        Assert.NotEqual("evil.example", seen.Headers.Host);                              // hop-by-hop / host headers are not forwarded
        Assert.Contains("tunnel.connected", gw.Events);
    }

    [Fact]
    public async Task The_http_client_facade_routes_ordinary_HttpClient_calls_through_the_tunnel()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");
        await using var agent = await gw.StartAgentAsync(issued.Credential);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(issued.Tunnel.Id)));
        agent.Local.Handler = async (req, ct) => new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("echo:" + await (req.Content?.ReadAsStringAsync(ct) ?? Task.FromResult("")) + ":" + req.RequestUri!.PathAndQuery) };

        using var http = gw.Client.CreateHttpClient(issued.Tunnel.Id);
        Assert.Equal("echo::/v1/items?x=1", await http.GetStringAsync("/v1/items?x=1"));
        var post = await http.PostAsync("/v1/items", new StringContent("payload"));
        Assert.Equal("echo:payload:/v1/items", await post.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Many_concurrent_requests_all_complete_and_respect_the_agents_concurrency_limit()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");
        await using var agent = await gw.StartAgentAsync(issued.Credential, o => o.MaxConcurrentRequests = 4);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(issued.Tunnel.Id)));
        agent.Local.Handler = async (req, ct) => { await Task.Delay(30, ct); return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(req.RequestUri!.AbsolutePath) }; };

        var results = await Task.WhenAll(Enumerable.Range(0, 24).Select(i => gw.Client.SendAsync(issued.Tunnel.Id, new TunnelRequest("GET", $"/r/{i}"))));
        Assert.Equal(Enumerable.Range(0, 24).Select(i => $"/r/{i}"), results.Select(r => Encoding.UTF8.GetString(r.Body)));   // each response matched to its own request
        Assert.InRange(agent.Local.MaxInFlight, 1, 4);
    }

    [Fact]
    public async Task Timeouts_and_oversized_bodies_surface_as_clear_errors_and_cancel_the_local_call()
    {
        await using var gw = await Gateway.StartAsync(o => o.MaxBodyBytes = 2048);
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");
        await using var agent = await gw.StartAgentAsync(issued.Credential, o => o.MaxBodyBytes = 2048);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(issued.Tunnel.Id)));

        agent.Local.Handler = async (_, ct) => { await Task.Delay(TimeSpan.FromSeconds(30), ct); return new HttpResponseMessage(); };
        await Assert.ThrowsAsync<TunnelTimeoutException>(() => gw.Client.SendAsync(issued.Tunnel.Id, new TunnelRequest("GET", "/slow"), TimeSpan.FromMilliseconds(150)));
        Assert.True(await gw.WaitAsync(() => agent.Local.Cancelled == 1), "the agent should abort the local call when the gateway gives up");

        agent.Local.Handler = (_, _) => Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent(new byte[5000]) });
        var big = await Assert.ThrowsAsync<TunnelRelayException>(() => gw.Client.SendAsync(issued.Tunnel.Id, new TunnelRequest("GET", "/big")));
        Assert.Contains("exceeds", big.Message);

        await Assert.ThrowsAsync<TunnelRelayException>(() => gw.Client.SendAsync(issued.Tunnel.Id, new TunnelRequest("POST", "/x", null, new byte[5000])));

        agent.Local.Handler = (_, _) => throw new HttpRequestException("connection refused");
        var down = await Assert.ThrowsAsync<TunnelRelayException>(() => gw.Client.SendAsync(issued.Tunnel.Id, new TunnelRequest("GET", "/x")));
        Assert.Contains("could not be reached", down.Message);
    }

    [Theory]
    [InlineData("/ok/path?x=1", true)]
    [InlineData("//evil.example/x", false)]
    [InlineData("/../secret", false)]
    [InlineData("/a/%2e%2e/b", false)]
    [InlineData("/a/./b", false)]
    [InlineData("http://evil.example/", false)]
    [InlineData("/x\\y", false)]
    [InlineData("relative", false)]
    [InlineData("/x?redirect=http://evil.example", true)]
    public async Task The_agent_only_relays_paths_that_stay_inside_the_configured_target(string path, bool allowed)
    {
        await using var gw = await Gateway.StartAsync();
        await using var agent = await gw.StartAgentAsync(TunnelCredential.Format("tn_x", new byte[32]), o => o.TargetBaseUrl = "http://erp.internal:8080/erp/");
        Assert.Equal(allowed, agent.Agent.TryResolve("GET", path, out var uri, out var why));
        if (allowed) { Assert.Equal("erp.internal", uri.Host); Assert.StartsWith("/erp/", uri.AbsolutePath); } else Assert.NotEmpty(why);
    }

    [Fact]
    public async Task Methods_and_prefix_allow_lists_are_enforced()
    {
        await using var gw = await Gateway.StartAsync();
        await using var agent = await gw.StartAgentAsync(TunnelCredential.Format("tn_x", new byte[32]), o => o.AllowedPathPrefixes = ["/api/"]);
        Assert.True(agent.Agent.TryResolve("get", "/api/things", out _, out _));
        Assert.False(agent.Agent.TryResolve("GET", "/admin/things", out _, out var why)); Assert.Contains("allowed list", why);
        Assert.False(agent.Agent.TryResolve("TRACE", "/api/x", out _, out _));
        Assert.False(agent.Agent.TryResolve("CONNECT", "/api/x", out _, out _));
    }
}

public class AuthTests
{
    [Fact]
    public async Task A_wrong_or_unknown_credential_is_rejected_and_the_agent_stops_instead_of_retrying()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");

        var forged = TunnelCredential.Format(issued.Tunnel.Id, new byte[32]);                     // right id, wrong secret
        await using var wrong = await gw.StartAgentAsync(forged);
        Assert.True(await gw.WaitAsync(() => wrong.Agent.CredentialRejected));
        Assert.False(gw.Client.IsConnected(issued.Tunnel.Id));
        Assert.Equal(1, wrong.Connector.Attempts);                                                 // no hammering

        await using var unknown = await gw.StartAgentAsync(TunnelCredential.Format("tn_nope", new byte[32]));
        Assert.True(await gw.WaitAsync(() => unknown.Agent.CredentialRejected));
    }

    [Fact]
    public async Task Disabled_tunnels_refuse_connections_and_disabling_drops_a_connected_agent()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");
        await using var agent = await gw.StartAgentAsync(issued.Credential);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(issued.Tunnel.Id)));

        await gw.Admin.SetDisabledAsync(issued.Tunnel.Id, true);
        Assert.True(await gw.WaitAsync(() => !gw.Client.IsConnected(issued.Tunnel.Id)));
        Assert.True(await gw.WaitAsync(() => agent.Agent.CredentialRejected));                     // its reconnect is refused

        await gw.Admin.SetDisabledAsync(issued.Tunnel.Id, false);
        await using var again = await gw.StartAgentAsync(issued.Credential);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(issued.Tunnel.Id)));
    }

    [Fact]
    public async Task Rotating_the_credential_kills_the_old_one_at_once()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var v1 = await gw.Admin.CreateAsync("t");
        await using var agent = await gw.StartAgentAsync(v1.Credential);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(v1.Tunnel.Id)));

        var v2 = await gw.Admin.RotateCredentialAsync(v1.Tunnel.Id);
        Assert.NotEqual(v1.Credential, v2.Credential);
        Assert.True(await gw.WaitAsync(() => agent.Agent.CredentialRejected));                     // dropped; its reconnect with the old credential fails
        Assert.False(gw.Client.IsConnected(v1.Tunnel.Id));

        await using var fresh = await gw.StartAgentAsync(v2.Credential);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(v1.Tunnel.Id)));
    }

    [Fact]
    public async Task The_secret_lives_only_in_keep_and_only_the_gateway_may_read_it()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");
        TunnelCredential.TryParse(issued.Credential, out var id, out var secret);
        Assert.Equal(issued.Tunnel.Id, id);

        var stored = await gw.Vault.GetAsync("tunnel-gateway", $"tunnel/acme/{id}");
        Assert.Equal(secret, stored.Value);
        await Assert.ThrowsAsync<SecretAccessDeniedException>(() => gw.Vault.GetAsync("someone-else", $"tunnel/acme/{id}"));
    }

    [Fact]
    public async Task Deleting_a_tunnel_destroys_its_secret_and_drops_the_agent()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");
        await using var agent = await gw.StartAgentAsync(issued.Credential);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(issued.Tunnel.Id)));

        await gw.Admin.DeleteAsync(issued.Tunnel.Id);
        Assert.True(await gw.WaitAsync(() => !gw.Client.IsConnected(issued.Tunnel.Id)));
        await Assert.ThrowsAsync<TunnelNotFoundException>(() => gw.Admin.GetAsync(issued.Tunnel.Id));
        await Assert.ThrowsAsync<SecretAccessDeniedException>(() => gw.Vault.GetAsync("tunnel-gateway", $"tunnel/acme/{issued.Tunnel.Id}"));
    }

    [Fact]
    public void Credentials_parse_strictly()
    {
        var secret = Enumerable.Range(0, 32).Select(i => (byte)i).ToArray();
        var c = TunnelCredential.Format("tn_1", secret);
        Assert.True(TunnelCredential.TryParse(c, out var id, out var s)); Assert.Equal("tn_1", id); Assert.Equal(secret, s);
        Assert.False(TunnelCredential.TryParse(null, out _, out _));
        Assert.False(TunnelCredential.TryParse("qtn1.tn_1", out _, out _));
        Assert.False(TunnelCredential.TryParse("bad.tn_1." + c.Split('.')[2], out _, out _));
        Assert.False(TunnelCredential.TryParse("qtn1.tn_1.AAAA", out _, out _));                  // wrong secret length
        Assert.False(TunnelCredential.TryParse("qtn1.tn_1.!!!", out _, out _));
    }
}

public class TenancyAndLifecycleTests
{
    [Fact]
    public async Task A_tenant_cannot_reach_or_see_another_tenants_tunnel()
    {
        await using var gw = await Gateway.StartAsync();
        string id;
        TunnelCredential.TryParse((await CreateFor(gw, "acme")).Credential, out id, out _);
        var acme = (await CreateFor(gw, "acme"));
        await using var agent = await gw.StartAgentAsync(acme.Credential);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(acme.Tunnel.Id)));

        using (gw.Tenants.Use("globex"))
        {
            await Assert.ThrowsAsync<TunnelNotFoundException>(() => gw.Client.SendAsync(acme.Tunnel.Id, new TunnelRequest("GET", "/x")));
            await Assert.ThrowsAsync<TunnelNotFoundException>(() => gw.Admin.GetAsync(acme.Tunnel.Id));
            Assert.Empty(await gw.Admin.ListAsync());
            await Assert.ThrowsAsync<TunnelNotFoundException>(() => gw.Admin.RotateCredentialAsync(acme.Tunnel.Id));
        }
        using (gw.Tenants.Use("acme"))
        {
            Assert.Equal(200, (await gw.Client.SendAsync(acme.Tunnel.Id, new TunnelRequest("GET", "/x"))).StatusCode);
            Assert.Equal(2, (await gw.Admin.ListAsync()).Count);
        }
        await Assert.ThrowsAsync<TenantContextMissingException>(() => gw.Client.SendAsync(acme.Tunnel.Id, new TunnelRequest("GET", "/x")));
    }

    private static async Task<IssuedTunnel> CreateFor(Gateway gw, string tenant) { using var _ = gw.Tenants.Use(tenant); return await gw.Admin.CreateAsync("t-" + Guid.NewGuid().ToString("N")[..4]); }

    [Fact]
    public async Task Requests_to_an_offline_tunnel_fail_fast_as_unavailable()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");
        await Assert.ThrowsAsync<TunnelUnavailableException>(() => gw.Client.SendAsync(issued.Tunnel.Id, new TunnelRequest("GET", "/x")));
        await Assert.ThrowsAsync<TunnelNotFoundException>(() => gw.Client.SendAsync("tn_missing", new TunnelRequest("GET", "/x")));
    }

    [Fact]
    public async Task The_agent_reconnects_by_itself_after_a_dropped_connection_and_in_flight_requests_fail_cleanly()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");
        await using var agent = await gw.StartAgentAsync(issued.Credential);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(issued.Tunnel.Id)));

        var gate = new TaskCompletionSource();
        agent.Local.Handler = async (_, ct) => { await gate.Task.WaitAsync(ct); return new HttpResponseMessage(); };
        var inFlight = gw.Client.SendAsync(issued.Tunnel.Id, new TunnelRequest("GET", "/hang"));
        Assert.True(await gw.WaitAsync(() => agent.Local.InFlight == 1));

        var gateway = gw.App.Services.GetRequiredService<ITunnelClient>();
        await ((dynamic)gateway).DisconnectAsync(issued.Tunnel.Id, "test drop");
        await Assert.ThrowsAsync<TunnelUnavailableException>(() => inFlight);

        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(issued.Tunnel.Id)), "agent should have reconnected");
        agent.Local.Handler = (_, _) => Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("back") });
        Assert.Equal("back", Encoding.UTF8.GetString((await gw.Client.SendAsync(issued.Tunnel.Id, new TunnelRequest("GET", "/x"))).Body));
        Assert.Contains("tunnel.disconnected", gw.Events);
        Assert.True(agent.Connector.Attempts >= 2);
    }

    [Fact]
    public async Task A_second_agent_with_the_same_credential_replaces_the_first()
    {
        await using var gw = await Gateway.StartAsync();
        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");
        var localA = new FakeLocal(); var localB = new FakeLocal();
        await using var a = await gw.StartAgentAsync(issued.Credential, local: localA);
        Assert.True(await gw.WaitAsync(() => gw.Client.IsConnected(issued.Tunnel.Id)));
        await using var b = await gw.StartAgentAsync(issued.Credential, local: localB);
        Assert.True(await gw.WaitAsync(() => gw.Events.Count(e => e == "tunnel.connected") >= 2));
        await Task.Delay(300);                                                                     // let A's bounce settle (it reconnects and replaces B, and so on)

        await gw.Client.SendAsync(issued.Tunnel.Id, new TunnelRequest("GET", "/x"));
        Assert.Equal(1, localA.Requests.Count + localB.Requests.Count);                            // exactly one agent answers — never both
    }

    [Fact]
    public async Task The_connection_requires_a_websocket_upgrade_and_a_valid_hello()
    {
        await using var gw = await Gateway.StartAsync();
        var res = await gw.Server.CreateClient().GetAsync("/tunnel/connect");
        Assert.Equal(HttpStatusCode.BadRequest, res.StatusCode);
        Assert.Contains("WebSocket", await res.Content.ReadAsStringAsync());

        using var _ = gw.Tenants.Use("acme");
        var issued = await gw.Admin.CreateAsync("t");
        var client = gw.Server.CreateWebSocketClient();
        client.ConfigureRequest = r => r.Headers["Authorization"] = "Bearer " + issued.Credential;
        using var ws = await client.ConnectAsync(new Uri("ws://localhost/tunnel/connect"), default);
        await ws.SendAsync(Encoding.UTF8.GetBytes("""{"t":"hello","protocol":99}"""), WebSocketMessageType.Text, true, default);   // unsupported protocol
        var buffer = new byte[256];
        var result = await ws.ReceiveAsync(buffer, default);
        Assert.Equal(WebSocketMessageType.Close, result.MessageType);
        Assert.Equal(WebSocketCloseStatus.ProtocolError, result.CloseStatus);
        Assert.False(gw.Client.IsConnected(issued.Tunnel.Id));
    }
}

public class StoreTests
{
    private sealed class InMemoryTunnelDb(InMemoryDatabaseRoot root, string name, ITenantContext ambient) : ITunnelDbFactory
    {
        private TunnelDb Make(ITenantContext t) => new(new DbContextOptionsBuilder<TunnelDb>().UseInMemoryDatabase(name, root).AddInterceptors(new TenantSaveChangesInterceptor(t)).Options, t);
        public TunnelDb CreateTenant() => Make(ambient);
        public TunnelDb CreateSystem() => Make(FixedTenantContext.System);
    }

    [Fact]
    public async Task The_database_store_isolates_tenants_and_lets_the_gateway_look_up_any_tunnel_by_id()
    {
        var ambient = new AmbientTenantContext();
        ITunnelStore store = new EfTunnelStore(new InMemoryTunnelDb(new InMemoryDatabaseRoot(), "t", ambient));
        var now = DateTimeOffset.UtcNow;
        using (ambient.Use("acme")) await store.AddAsync(new TunnelInfo("tn_1", "acme", "one", false, now, null), default);
        using (ambient.Use("globex")) await store.AddAsync(new TunnelInfo("tn_2", "globex", "two", false, now, null), default);

        using (ambient.Use("acme"))
        {
            Assert.Equal(["tn_1"], (await store.ListAsync(default)).Select(t => t.Id));
            Assert.Null(await store.GetAsync("tn_2", default));
            Assert.False(await store.SetDisabledAsync("tn_2", true, default));
            Assert.True(await store.SetDisabledAsync("tn_1", true, default));
            Assert.True((await store.GetAsync("tn_1", default))!.Disabled);
        }
        var any = await store.FindAnyAsync("tn_2", default);                                        // agent auth: no tenant yet
        Assert.Equal("globex", any!.TenantId);
        await store.TouchConnectedAsync("tn_2", now.AddMinutes(1), default);
        Assert.Equal(now.AddMinutes(1), (await store.FindAnyAsync("tn_2", default))!.LastConnectedAt);
        using (ambient.Use("globex")) Assert.True(await store.DeleteAsync("tn_2", default));
        Assert.Null(await store.FindAnyAsync("tn_2", default));
    }
}

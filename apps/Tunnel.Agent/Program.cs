using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Tunnel;

// The customer-side tunnel agent. Configure via appsettings.json, environment variables (Tunnel__Agent__Credential=...) or arguments:
//   { "Tunnel": { "Agent": { "ServerUrl": "wss://tunnel.example.com/tunnel/connect", "Credential": "qtn1...", "TargetBaseUrl": "http://erp.internal:8080/", "AllowedPathPrefixes": ["/api/"] } } }
// It only ever opens an outbound connection; no inbound port is needed.
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddTunnelAgent(o => builder.Configuration.GetSection(TunnelAgentOptions.SectionName).Bind(o));

using var host = builder.Build();
await host.StartAsync();

var agent = host.Services.GetRequiredService<TunnelAgent>();
var finished = agent.ExecuteTask ?? Task.CompletedTask;
await Task.WhenAny(finished, host.WaitForShutdownAsync());

if (agent.CredentialRejected) Environment.ExitCode = 2;   // a supervisor should not restart-loop on a revoked credential
await host.StopAsync();

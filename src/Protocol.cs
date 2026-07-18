using System.Buffers;
using System.Net.WebSockets;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Tunnel;

/// <summary>Wire frame of the tunnel protocol: one JSON text message per frame over the WebSocket. Bodies are base64 (JSON's byte[] encoding).</summary>
public sealed class TunnelFrame
{
    public const int ProtocolVersion = 1;

    /// <summary><c>hello</c> (agent→server), <c>request</c> (server→agent), <c>response</c> / <c>error</c> (agent→server), <c>cancel</c> (server→agent).</summary>
    [JsonPropertyName("t")] public string Type { get; set; } = "";
    public string? Id { get; set; }
    public int? Protocol { get; set; }
    public string? AgentVersion { get; set; }
    public string? Method { get; set; }
    public string? Path { get; set; }
    public int? Status { get; set; }
    public Dictionary<string, string[]>? Headers { get; set; }
    public byte[]? Body { get; set; }
    public string? Message { get; set; }
}

internal static class FrameIO
{
    public static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web) { DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull };

    public static Task SendAsync(WebSocket ws, TunnelFrame frame, CancellationToken ct)
        => ws.SendAsync(JsonSerializer.SerializeToUtf8Bytes(frame, Json), WebSocketMessageType.Text, true, ct);

    /// <summary>Reads one complete text message. Null when the peer closed the socket. Oversized or non-text messages close the connection with a policy error.</summary>
    public static async Task<TunnelFrame?> ReadAsync(WebSocket ws, int maxBytes, CancellationToken ct)
    {
        var buffer = new ArrayBufferWriter<byte>(4096);
        while (true)
        {
            var memory = buffer.GetMemory(4096);
            var result = await ws.ReceiveAsync(memory, ct).ConfigureAwait(false);
            if (result.MessageType == WebSocketMessageType.Close) return null;
            buffer.Advance(result.Count);
            if (buffer.WrittenCount > maxBytes)
            {
                await CloseAsync(ws, WebSocketCloseStatus.MessageTooBig, "Frame too large.");
                return null;
            }
            if (!result.EndOfMessage) continue;
            if (result.MessageType != WebSocketMessageType.Text)
            {
                await CloseAsync(ws, WebSocketCloseStatus.InvalidMessageType, "Text frames only.");
                return null;
            }
            try { return JsonSerializer.Deserialize<TunnelFrame>(buffer.WrittenSpan, Json); }
            catch (JsonException)
            {
                await CloseAsync(ws, WebSocketCloseStatus.InvalidPayloadData, "Malformed frame.");
                return null;
            }
        }
    }

    public static async Task CloseAsync(WebSocket ws, WebSocketCloseStatus status, string reason)
    {
        try
        {
            if (ws.State is WebSocketState.Open or WebSocketState.CloseReceived)
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                await ws.CloseOutputAsync(status, reason, cts.Token).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is WebSocketException or OperationCanceledException or ObjectDisposedException) { /* already gone */ }
    }
}

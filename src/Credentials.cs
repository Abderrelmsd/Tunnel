using System.Security.Cryptography;
using System.Text;

namespace Tunnel;

/// <summary>
/// <c>qtn1.{tunnelId}.{secret}</c>: the tunnel id (public) plus 32 random bytes (base64url). The secret's only copy lives in Keep —
/// the credential string is shown once, at creation or rotation.
/// </summary>
public static class TunnelCredential
{
    public const string Prefix = "qtn1";

    public static string Format(string tunnelId, byte[] secret) => $"{Prefix}.{tunnelId}.{Base64Url(secret)}";

    public static bool TryParse(string? credential, out string tunnelId, out byte[] secret)
    {
        (tunnelId, secret) = ("", []);
        var parts = credential?.Split('.');
        if (parts is not [Prefix, { Length: > 0 } id, { Length: > 0 } s]) return false;
        try { secret = FromBase64Url(s); } catch (FormatException) { return false; }
        tunnelId = id;
        return secret.Length == 32;
    }

    internal static byte[] NewSecret() => RandomNumberGenerator.GetBytes(32);
    internal static string NewTunnelId() => "tn_" + Convert.ToHexString(RandomNumberGenerator.GetBytes(10)).ToLowerInvariant();
    internal static string SecretRef(string tenantId, string tunnelId) => $"tunnel/{tenantId}/{tunnelId}";

    internal static bool SecretsEqual(byte[] a, byte[] b) => CryptographicOperations.FixedTimeEquals(a, b);

    private static string Base64Url(byte[] b) => Convert.ToBase64String(b).TrimEnd('=').Replace('+', '-').Replace('/', '_');

    private static byte[] FromBase64Url(string s)
    {
        var p = s.Replace('-', '+').Replace('_', '/');
        return Convert.FromBase64String(p.PadRight(p.Length + (4 - p.Length % 4) % 4, '='));
    }
}

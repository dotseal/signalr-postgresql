using System.Globalization;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// The text of one NOTIFY: version (1), message id (16), part index (8), part count (8), then the part in
// base64. Numbers are hexadecimal. PostgreSQL refuses a payload of 8,000 bytes or more.
internal static class NotificationFormat
{
    public const char Version = '1';
    public const int IdLength = 16;
    public const int CountLength = 8;
    public const int IndexOffset = 1 + IdLength;
    public const int TotalOffset = IndexOffset + CountLength;
    public const int HeaderLength = TotalOffset + CountLength;
    public const int MaxPartBytes = 5973;

    public static IReadOnlyList<string> Split(ReadOnlyMemory<byte> envelope, ulong id)
    {
        var total = Math.Max(1, (envelope.Length + MaxPartBytes - 1) / MaxPartBytes);
        var parts = new string[total];
        for (var index = 0; index < total; index++)
        {
            var offset = index * MaxPartBytes;
            var part = envelope.Slice(offset, Math.Min(MaxPartBytes, envelope.Length - offset));
            parts[index] = string.Create(CultureInfo.InvariantCulture, $"{Version}{id:x16}{index:x8}{total:x8}")
                + Convert.ToBase64String(part.Span);
        }

        return parts;
    }
}

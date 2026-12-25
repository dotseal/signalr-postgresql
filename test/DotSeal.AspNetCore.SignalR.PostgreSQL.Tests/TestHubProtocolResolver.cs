using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Protocol;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// Stands in for SignalR's resolver, which is internal.
internal sealed class TestHubProtocolResolver : IHubProtocolResolver
{
    private readonly Dictionary<string, IHubProtocol> _protocols = new(StringComparer.OrdinalIgnoreCase);

    public TestHubProtocolResolver(IEnumerable<IHubProtocol> protocols)
    {
        foreach (var protocol in protocols)
        {
            _protocols[protocol.Name] = protocol;
        }
    }

    public IReadOnlyList<IHubProtocol> AllProtocols => _protocols.Values.ToList();

    public IHubProtocol? GetProtocol(string protocolName, IReadOnlyList<string>? supportedProtocols)
        => _protocols.TryGetValue(protocolName, out var protocol)
            && (supportedProtocols is null || supportedProtocols.Contains(protocolName, StringComparer.OrdinalIgnoreCase))
                ? protocol
                : null;
}

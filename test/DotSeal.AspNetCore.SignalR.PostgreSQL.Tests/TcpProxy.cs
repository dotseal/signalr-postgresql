using System.Net;
using System.Net.Sockets;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// The network between one server and PostgreSQL. A test can silence it, cut it or point it to another server at an exact
// moment, and no other test notices.
internal sealed class TcpProxy : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly Lock _lock = new();
    private readonly List<Link> _links = [];
    private readonly Task _loop;
    private (string Host, int Port) _target;
    private bool _refuse;
    private bool _silent;

    public TcpProxy(string host, int port)
    {
        _target = (host, port);
        _listener.Start();
        _loop = Task.Run(AcceptAsync);
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    // Where the connections opened from now on go, like a name that changes in DNS.
    public void PointTo(string host, int port)
    {
        lock (_lock)
        {
            _target = (host, port);
        }
    }

    // Nothing passes on the connections already open, in one direction or in both, and neither side is told.
    public void SilenceOpen(bool toServer = true, bool toClient = true)
    {
        lock (_lock)
        {
            SilenceLinks(toServer, toClient);
        }
    }

    // The same, also for the connections opened from now on: they are accepted and never answered.
    public void Silence()
    {
        lock (_lock)
        {
            _silent = true;
            SilenceLinks(toServer: true, toClient: true);
        }
    }

    // Ends the open connections and refuses the next ones.
    public void Cut()
    {
        Link[] links;
        lock (_lock)
        {
            _refuse = true;
            links = [.. _links];
        }

        foreach (var link in links)
        {
            link.Close();
        }
    }

    // What was held goes on its way.
    public void Restore()
    {
        lock (_lock)
        {
            _silent = _refuse = false;
            foreach (var link in _links)
            {
                link.ToServer.Open();
                link.ToClient.Open();
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        _listener.Stop();
        Cut();
        Restore();
        await _loop;
    }

    private void SilenceLinks(bool toServer, bool toClient)
    {
        foreach (var link in _links)
        {
            if (toServer)
            {
                link.ToServer.Close();
            }

            if (toClient)
            {
                link.ToClient.Close();
            }
        }
    }

    private async Task AcceptAsync()
    {
        while (true)
        {
            Socket client;
            try
            {
                client = await _listener.AcceptSocketAsync();
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException or InvalidOperationException)
            {
                return;
            }

            _ = RelayAsync(client);
        }
    }

    private async Task RelayAsync(Socket client)
    {
        var link = new Link(client);
        (string Host, int Port) target;
        lock (_lock)
        {
            if (_refuse)
            {
                link.Close();
                return;
            }

            if (_silent)
            {
                link.ToServer.Close();
                link.ToClient.Close();
            }

            target = _target;
            _links.Add(link);
        }

        try
        {
            await link.Server.ConnectAsync(target.Host, target.Port);
            await Task.WhenAny(PumpAsync(client, link.Server, link.ToServer), PumpAsync(link.Server, client, link.ToClient));
        }
        catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
        {
        }

        lock (_lock)
        {
            _links.Remove(link);
        }

        link.Close();
    }

    private static async Task PumpAsync(Socket from, Socket to, Gate gate)
    {
        var buffer = new byte[64 * 1024];
        try
        {
            while (await from.ReceiveAsync(buffer) is var count and > 0)
            {
                await gate.WaitAsync();
                for (var sent = 0; sent < count;)
                {
                    sent += await to.SendAsync(buffer.AsMemory(sent, count - sent));
                }
            }
        }
        catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
        {
        }

        // Not even the end of the connection passes while it is silent.
        await gate.WaitAsync();
    }

    private sealed class Link(Socket client)
    {
        public Socket Server { get; } = new(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };

        public Gate ToServer { get; } = new();

        public Gate ToClient { get; } = new();

        public void Close()
        {
            client.Dispose();
            Server.Dispose();
            ToServer.Open();
            ToClient.Open();
        }
    }

    private sealed class Gate
    {
        private volatile TaskCompletionSource? _closed;

        public void Close() => _closed ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Open() => Interlocked.Exchange(ref _closed, null)?.TrySetResult();

        public Task WaitAsync() => _closed?.Task ?? Task.CompletedTask;
    }
}

using System.Net;
using System.Net.Sockets;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Tests;

internal static class NativeTestPortBinder
{
    private const int RecentCapacity = 2048;
    private const int MaxBindAttempts = 16;
    private static readonly Lock Gate = new();
    private static readonly HashSet<int> RecentSet = [];
    private static readonly Queue<int> RecentQueue = new();

    public static int NextPort()
    {
        lock (Gate)
        {
            for (int i = 0; i < 64; i++)
            {
                using var probe = new TcpListener(IPAddress.Loopback, 0);
                probe.Start();
                int port = ((IPEndPoint)probe.LocalEndpoint).Port;
                if (RecentSet.Add(port))
                {
                    RecentQueue.Enqueue(port);
                    if (RecentQueue.Count > RecentCapacity)
                    {
                        RecentSet.Remove(RecentQueue.Dequeue());
                    }

                    return port;
                }
            }

            using var fallback = new TcpListener(IPAddress.Loopback, 0);
            fallback.Start();
            return ((IPEndPoint)fallback.LocalEndpoint).Port;
        }
    }

    public static (NativeListener Listener, int Port) StartListener(Func<int, NativeListener> create)
    {
        for (int attempt = 0; ; attempt++)
        {
            int port = NextPort();
            NativeListener listener = create(port);
            try
            {
                listener.Start();
                return (listener, port);
            }
            catch (Exception ex) when (attempt + 1 < MaxBindAttempts && IsAddressInUse(ex))
            {
                listener.Dispose();
            }
        }
    }

    public static (AmqpHost Host, int Port) StartHost(Func<int, AmqpHost> create)
    {
        for (int attempt = 0; ; attempt++)
        {
            int port = NextPort();
            AmqpHost host = create(port);
            try
            {
                host.Start();
                return (host, port);
            }
            catch (Exception ex) when (attempt + 1 < MaxBindAttempts && IsAddressInUse(ex))
            {
                host.Dispose();
            }
        }
    }

    private static bool IsAddressInUse(Exception exception)
    {
        for (Exception? current = exception; current is not null; current = current.InnerException)
        {
            if (current is SocketException { SocketErrorCode: SocketError.AddressAlreadyInUse })
            {
                return true;
            }
        }

        return false;
    }
}

using System.Net;
using System.Net.Sockets;
using System.Text;

namespace ServiceBusLite.Native;

/// <summary>
/// Minimal loopback HTTP health endpoint for the foundation smoke. It serves only
/// GET /health with the fixed foundation status body.
/// </summary>
internal sealed class HealthServer : IDisposable
{
    private const string HealthBody = "{\"status\":\"foundation\"}";
    private static readonly byte[] HealthBytes = Encoding.UTF8.GetBytes(HealthBody);

    private readonly TcpListener _listener;
    private readonly CancellationTokenSource _shutdown = new();
    private int _started;

    public HealthServer(int port)
    {
        _listener = new TcpListener(IPAddress.Loopback, port);
    }

    public void Start()
    {
        _listener.Start();
        if (Interlocked.Exchange(ref _started, 1) == 0)
        {
            _ = Task.Run(AcceptLoopAsync);
        }
    }

    public void Stop()
    {
        _shutdown.Cancel();
        _listener.Stop();
    }

    public void Dispose()
    {
        Stop();
        _shutdown.Dispose();
    }

    private async Task AcceptLoopAsync()
    {
        CancellationToken token = _shutdown.Token;
        while (!token.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await _listener.AcceptTcpClientAsync(token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (SocketException) when (token.IsCancellationRequested || !_listener.Server.IsBound)
            {
                break;
            }
            catch (ObjectDisposedException)
            {
                break;
            }

            _ = Task.Run(() => HandleConnectionAsync(client, token), CancellationToken.None);
        }
    }

    private static async Task HandleConnectionAsync(TcpClient client, CancellationToken shutdownToken)
    {
        using (client)
        using (var timeout = CancellationTokenSource.CreateLinkedTokenSource(shutdownToken))
        {
            timeout.CancelAfter(TimeSpan.FromSeconds(5));
            try
            {
                NetworkStream stream = client.GetStream();
                byte[] requestBuffer = new byte[4096];
                int read = await stream.ReadAsync(requestBuffer, timeout.Token).ConfigureAwait(false);
                if (read <= 0)
                {
                    return;
                }

                string request = Encoding.ASCII.GetString(requestBuffer, 0, read);
                int lineEnd = request.IndexOf("\r\n", StringComparison.Ordinal);
                string requestLine = lineEnd >= 0 ? request[..lineEnd] : request;
                string[] parts = requestLine.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                string method = parts.Length >= 2 ? parts[0] : string.Empty;
                string target = parts.Length >= 2 ? parts[1] : string.Empty;
                int queryStart = target.IndexOf('?', StringComparison.Ordinal);
                string path = queryStart >= 0 ? target[..queryStart] : target;

                if (path == "/health" && method == "GET")
                {
                    await WriteResponseAsync(stream, "200 OK", HealthBytes, timeout.Token).ConfigureAwait(false);
                }
                else if (path == "/health")
                {
                    await WriteResponseAsync(stream, "405 Method Not Allowed", [], timeout.Token).ConfigureAwait(false);
                }
                else
                {
                    await WriteResponseAsync(stream, "404 Not Found", [], timeout.Token).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is IOException or SocketException or OperationCanceledException or ObjectDisposedException)
            {
            }
        }
    }

    private static async Task WriteResponseAsync(NetworkStream stream, string status, byte[] body, CancellationToken token)
    {
        string headers =
            $"HTTP/1.1 {status}\r\n" +
            "Content-Type: application/json\r\n" +
            $"Content-Length: {body.Length}\r\n" +
            "Cache-Control: no-store\r\n" +
            "Connection: close\r\n\r\n";
        byte[] headerBytes = Encoding.ASCII.GetBytes(headers);
        await stream.WriteAsync(headerBytes, token).ConfigureAwait(false);
        if (body.Length > 0)
        {
            await stream.WriteAsync(body, token).ConfigureAwait(false);
        }
    }
}

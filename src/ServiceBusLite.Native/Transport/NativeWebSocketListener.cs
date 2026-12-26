using System.Buffers;
using System.Net;
using System.Net.WebSockets;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Transport;

namespace ServiceBusLite.Native.Transport;

// Feeds already-upgraded HTTP connections through the same AMQP/SASL listener as TCP.
internal sealed class NativeWebSocketListener : TransportListener
{
    private readonly object _gate = new();
    private readonly HashSet<NativeWebSocketTransport> _transports = [];
    private bool _listening;
    private bool _closed;

    internal NativeWebSocketListener() : base("websocket-listener") { }

    protected override void OnListen()
    {
        lock (_gate) { _listening = true; }
    }

    internal async Task AcceptAsync(WebSocket socket, EndPoint local, EndPoint remote, bool secure, CancellationToken cancellationToken)
    {
        var transport = new NativeWebSocketTransport(socket, local, remote, secure);
        lock (_gate)
        {
            if (!_listening || _closed)
            {
                transport.Abort();
                throw new InvalidOperationException("The AMQP WebSocket listener is not running.");
            }
            _transports.Add(transport);
        }

        using var registration = cancellationToken.Register(static state => ((NativeWebSocketTransport)state!).Abort(), transport);
        try
        {
            if (!transport.Completion.IsCompleted)
            {
                OnTransportAccepted(new TransportAsyncCallbackArgs { Transport = transport });
            }
            await transport.Completion.ConfigureAwait(false);
        }
        finally
        {
            lock (_gate) { _transports.Remove(transport); }
            transport.Abort();
        }
    }

    protected override bool CloseInternal()
    {
        Stop();
        return true;
    }

    protected override void AbortInternal() => Stop();

    private void Stop()
    {
        NativeWebSocketTransport[] transports;
        lock (_gate)
        {
            _closed = true;
            transports = [.. _transports];
        }
        foreach (var transport in transports) { transport.Abort(); }
    }
}

internal sealed class NativeWebSocketTransport : TransportBase
{
    private readonly WebSocket _socket;
    private readonly EndPoint _local;
    private readonly EndPoint _remote;
    private readonly bool _secure;
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _closed;

    internal NativeWebSocketTransport(WebSocket socket, EndPoint local, EndPoint remote, bool secure) : base("websocket")
    {
        _socket = socket;
        _local = local;
        _remote = remote;
        _secure = secure;
    }

    internal Task Completion => _completion.Task;
    public override string LocalEndPoint => _local.ToString()!;
    public override string RemoteEndPoint => _remote.ToString()!;
    public override bool IsSecure => _secure;
    public override void SetMonitor(ITransportMonitor usageMeter) { }

    public override bool ReadAsync(TransportAsyncCallbackArgs args) => CompleteOperation(ReadCoreAsync(args), args);

    private async Task<int> ReadCoreAsync(TransportAsyncCallbackArgs args)
    {
        // Message boundaries have no significance to the AMQP byte stream.
        ValueWebSocketReceiveResult result;
        do
        {
            result = await _socket.ReceiveAsync(args.Buffer.AsMemory(args.Offset, args.Count), CancellationToken.None).ConfigureAwait(false);
            if (result.MessageType == WebSocketMessageType.Text)
            {
                throw new WebSocketException("AMQP WebSocket messages must be binary.");
            }
        } while (result.Count == 0 && result.MessageType != WebSocketMessageType.Close && args.Count != 0);
        return result.Count;
    }

    public override bool WriteAsync(TransportAsyncCallbackArgs args) => CompleteOperation(WriteCoreAsync(args), args);

    private async Task<int> WriteCoreAsync(TransportAsyncCallbackArgs args)
    {
        int count = 0;
        if (args.Buffer is not null)
        {
            await _socket.SendAsync(args.Buffer.AsMemory(args.Offset, args.Count), WebSocketMessageType.Binary, true, CancellationToken.None).ConfigureAwait(false);
            count = args.Count;
        }
        else if (args.ByteBufferList is { } buffers)
        {
            // Some SDK WebSocket adapters only consume complete binary frames.
            // Keep the AMQP write together instead of sending continuation frames.
            var rented = ArrayPool<byte>.Shared.Rent(buffers.Sum(buffer => buffer.Length));
            try
            {
                foreach (var buffer in buffers)
                {
                    buffer.Buffer.AsSpan(buffer.Offset, buffer.Length).CopyTo(rented.AsSpan(count));
                    count += buffer.Length;
                }
                await _socket.SendAsync(rented.AsMemory(0, count), WebSocketMessageType.Binary, true, CancellationToken.None).ConfigureAwait(false);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
        return count;
    }

    private static bool CompleteOperation(Task<int> operation, TransportAsyncCallbackArgs args)
    {
        if (operation.IsCompleted)
        {
            FinishOperation(operation, args, synchronous: true);
            return false;
        }
        _ = CompletePendingAsync(operation, args);
        return true;
    }

    private static async Task CompletePendingAsync(Task<int> operation, TransportAsyncCallbackArgs args)
    {
        try { await operation.ConfigureAwait(false); }
        catch (Exception) { /* FinishOperation reports the failure to AMQP. */ }
        FinishOperation(operation, args, synchronous: false);
        args.CompletedCallback?.Invoke(args);
    }

    private static void FinishOperation(Task<int> operation, TransportAsyncCallbackArgs args, bool synchronous)
    {
        try
        {
            args.BytesTransfered = operation.GetAwaiter().GetResult();
            args.Exception = null;
        }
        catch (Exception ex) { args.Exception = ex; }
        args.CompletedSynchronously = synchronous;
    }

    protected override bool CloseInternal()
    {
        Stop();
        return true;
    }

    protected override void AbortInternal() => Stop();

    private void Stop()
    {
        if (Interlocked.Exchange(ref _closed, 1) != 0) { return; }
        _socket.Abort();
        _completion.TrySetResult();
    }
}

using System.IO.Pipes;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace ServiceBusLite.Management.Local;

/// <summary>
/// Typed local-channel client. It never retries automatically: a broken transport faults the
/// in-flight call (Uncertain for mutating operations) and the connection stays closed so callers
/// must explicitly create a new client and negotiate a new owner.
/// </summary>
public sealed partial class LocalManagementClient : IManagementReader, IAsyncDisposable, IDisposable
{
    private readonly NamedPipeClientStream _pipe;
    private readonly LocalManagementClientOptions _options;
    private readonly CancellationTokenSource _lifetime = new();
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly Lock _gate = new();
    private readonly Dictionary<long, PendingRequest> _pending = [];
    private readonly Task _readLoop;
    private readonly int _maxRequestBytes;
    private readonly int _maxResponseBytes;
    private readonly int _maxConcurrentRequests;
    private Exception? _faulted;
    private int _disposed;
    private long _nextId;

    private LocalManagementClient(NamedPipeClientStream pipe, LocalManagementClientOptions options,
        LocalManagementCapabilities capabilities, int maxRequestBytes, int maxResponseBytes, int maxConcurrentRequests)
    {
        _pipe = pipe;
        _options = options;
        Capabilities = capabilities;
        _maxRequestBytes = maxRequestBytes;
        _maxResponseBytes = maxResponseBytes;
        _maxConcurrentRequests = maxConcurrentRequests;
        _readLoop = ReadLoopAsync();
    }

    public LocalManagementCapabilities Capabilities { get; }

    public int MaxConcurrentRequests => _maxConcurrentRequests;

    public bool IsConnected
    {
        get
        {
            lock (_gate)
            {
                return _faulted is null && Volatile.Read(ref _disposed) == 0;
            }
        }
    }

    public static async Task<LocalManagementClient> ConnectAsync(
        LocalManagementClientOptions? options = null, CancellationToken cancellationToken = default)
    {
        options ??= new LocalManagementClientOptions();
        ValidateOptions(options);
        cancellationToken.ThrowIfCancellationRequested();
        var descriptor = options.Capability is null || options.ExpectedDiscoveryIdentity is not null
            ? LocalEndpointStore.Read(options.Instance) : null;
        if (options.ExpectedDiscoveryIdentity is not null &&
            (options.Capability is not null || !AspireRegistration.Matches(options.Instance, descriptor!.ServerId, options.ExpectedDiscoveryIdentity)))
        {
            throw new LocalChannelException(LocalChannelError.Unavailable,
                "The local management registration does not match the requested AppHost and resource.");
        }
        var capability = options.Capability ?? descriptor!.Capability;
        var pipe = new NamedPipeClientStream(".", LocalManagementChannel.GetPipeName(options.Instance), PipeDirection.InOut,
            PipeOptions.Asynchronous | PipeOptions.CurrentUserOnly);
        try
        {
            using (var connect = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
            {
                connect.CancelAfter(options.ConnectTimeout);
                try
                {
                    await pipe.ConnectAsync(connect.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
                {
                    throw new LocalChannelException(LocalChannelError.Unavailable,
                        "Timed out connecting to the local management endpoint.", ex);
                }
            }

            using var handshake = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            handshake.CancelAfter(options.ConnectTimeout);
            var hello = new LocalFrame(LocalFrameKind.ClientHello,
                ProtocolVersion: options.ProtocolVersion, Capability: capability);
            try
            {
                await LocalFraming.WriteFrameAsync(pipe, hello, LocalManagementChannel.MaxHandshakeBytes,
                    handshake.Token).ConfigureAwait(false);
                var response = await LocalFraming.ReadFrameAsync(pipe, LocalManagementChannel.MaxHandshakeBytes,
                    handshake.Token).ConfigureAwait(false);
                if (response.Kind != LocalFrameKind.ServerHello)
                {
                    if (response is { Ok: false, ChannelError: { } channelError })
                    {
                        throw new LocalChannelException(channelError,
                            response.Message ?? "The local management handshake was rejected.");
                    }

                    throw new LocalChannelException(LocalChannelError.ProtocolError,
                        "The local management server returned an invalid handshake.");
                }

                if (response.ProtocolVersion != LocalManagementChannel.ProtocolVersion)
                {
                    throw new LocalChannelException(LocalChannelError.VersionMismatch,
                        "Unsupported local management protocol version.");
                }

                var capabilities = response.Capabilities
                    ?? throw new LocalChannelException(LocalChannelError.ProtocolError,
                        "The local management server omitted its capabilities.");
                var maxRequest = response.MaxRequestBytes ?? 0;
                var maxResponse = response.MaxResponseBytes ?? 0;
                var maxConcurrent = response.MaxConcurrentRequests ?? 0;
                if (maxRequest is < 1024 or > LocalManagementChannel.MaximumFrameBytes ||
                    maxResponse is < 1024 or > LocalManagementChannel.MaximumFrameBytes ||
                    maxConcurrent is < 1 or > 1024)
                {
                    throw new LocalChannelException(LocalChannelError.ProtocolError,
                        "The local management server sent invalid limits.");
                }

                return new LocalManagementClient(pipe, options, capabilities, maxRequest, maxResponse, maxConcurrent);
            }
            catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
            {
                throw new LocalChannelException(LocalChannelError.Unavailable,
                    "Timed out during the local management handshake.", ex);
            }
        }
        catch
        {
            pipe.Dispose();
            throw;
        }
    }

    private static void ValidateOptions(LocalManagementClientOptions options)
    {
        LocalManagementChannel.ValidateInstance(options.Instance);
        if (options.ProtocolVersion <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ProtocolVersion must be positive.");
        }

        if (options.Capability is { Length: > 256 })
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Capability is too long.");
        }

        if (options.ConnectTimeout <= TimeSpan.Zero || options.ConnectTimeout > TimeSpan.FromMinutes(1))
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ConnectTimeout is outside the supported bound.");
        }

        if (options.RequestTimeout <= TimeSpan.Zero || options.RequestTimeout > TimeSpan.FromMinutes(10))
        {
            throw new ArgumentOutOfRangeException(nameof(options), "RequestTimeout is outside the supported bound.");
        }
    }

    private sealed class PendingRequest(long id, LocalOperation operation)
    {
        public long Id { get; } = id;
        public LocalOperation Operation { get; } = operation;
        public TaskCompletionSource<LocalFrame> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public volatile bool TransmissionStarted;
    }

    private async Task ReadLoopAsync()
    {
        try
        {
            while (!_lifetime.IsCancellationRequested)
            {
                var frame = await LocalFraming.ReadFrameAsync(_pipe, _maxResponseBytes, _lifetime.Token)
                    .ConfigureAwait(false);
                if (frame.Kind != LocalFrameKind.Response)
                {
                    throw new LocalChannelException(LocalChannelError.ProtocolError,
                        "The local management server sent an unexpected frame.");
                }

                if (frame.Id is not long id || id <= 0)
                {
                    throw new LocalChannelException(LocalChannelError.ProtocolError,
                        "The local management server sent an invalid response id.");
                }

                PendingRequest? pending;
                lock (_gate)
                {
                    if (!_pending.Remove(id, out pending))
                    {
                        pending = null;
                    }
                }

                pending?.Completion.TrySetResult(frame);
            }
        }
        catch (OperationCanceledException) when (_lifetime.IsCancellationRequested) { }
        catch (Exception ex) when (ex is IOException or EndOfStreamException or ObjectDisposedException or
            LocalChannelException or InvalidOperationException)
        {
            FaultTransport(ex);
        }
        finally
        {
            if (Volatile.Read(ref _disposed) == 0)
            {
                FaultTransport(new IOException("The local management channel closed."));
            }
        }
    }

    private void FaultTransport(Exception reason)
    {
        List<PendingRequest> failed;
        lock (_gate)
        {
            if (_faulted is not null)
            {
                return;
            }

            _faulted = reason;
            failed = [.. _pending.Values];
            _pending.Clear();
        }

        foreach (var pending in failed)
        {
            pending.Completion.TrySetException(Disconnected(pending));
        }
    }

    private Exception Disconnected(PendingRequest pending)
    {
        if (pending.TransmissionStarted && LocalProtocol.IsMutating(pending.Operation))
        {
            return new ManagementException(ManagementError.Uncertain,
                "The local management channel closed before the outcome was known.");
        }

        return Volatile.Read(ref _disposed) != 0
            ? new ObjectDisposedException(nameof(LocalManagementClient))
            : new ManagementException(ManagementError.Unavailable, "The local management channel disconnected.");
    }

    private void RemovePending(long id)
    {
        lock (_gate)
        {
            _pending.Remove(id);
        }
    }

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
    }

    private void EnsureCapability(LocalManagementCapabilities required)
    {
        if ((Capabilities & required) != required)
        {
            throw new NotSupportedException("The local management server does not support this capability.");
        }
    }

    private async Task<LocalFrame> SendRequestAsync(LocalOperation operation, JsonElement? payload,
        CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        EnsureCapability(LocalProtocol.RequiredCapability(operation));
        cancellationToken.ThrowIfCancellationRequested();
        var lifetime = _lifetime.Token;
        var id = Interlocked.Increment(ref _nextId);
        var pending = new PendingRequest(id, operation);
        lock (_gate)
        {
            ThrowIfDisposed();
            if (_faulted is not null)
            {
                throw new ManagementException(ManagementError.Unavailable,
                    "The local management channel is not connected.");
            }

            if (_pending.Count >= _maxConcurrentRequests)
            {
                throw new ManagementException(ManagementError.Busy,
                    "Too many concurrent local management requests.");
            }

            _pending.Add(id, pending);
        }

        var frame = new LocalFrame(LocalFrameKind.Request, Id: id, Operation: operation, Payload: payload);
        try
        {
            using var sendTimeout = CancellationTokenSource.CreateLinkedTokenSource(lifetime);
            sendTimeout.CancelAfter(_options.RequestTimeout);
            await WriteFrameAsync(frame, _maxRequestBytes, pending, sendTimeout.Token, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!pending.TransmissionStarted)
        {
            RemovePending(id);
            cancellationToken.ThrowIfCancellationRequested();
            ThrowIfDisposed();
            throw RequestTimeout(pending);
        }
        catch (LocalChannelException ex) when (ex.Error is LocalChannelError.FrameTooLarge or LocalChannelError.UnsupportedOperation)
        {
            RemovePending(id);
            throw;
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or OperationCanceledException or
            LocalChannelException)
        {
            RemovePending(id);
            FaultTransport(ex);
            throw Disconnected(pending);
        }

        using var wait = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lifetime);
        wait.CancelAfter(_options.RequestTimeout);
        try
        {
            var response = await pending.Completion.Task.WaitAsync(wait.Token).ConfigureAwait(false);
            if (response.ChannelError == LocalChannelError.Timeout)
            {
                throw RequestTimeout(pending, response.Message);
            }

            return response;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            RemovePending(id);
            await SendCancelBestEffortAsync(id).ConfigureAwait(false);
            throw new OperationCanceledException(cancellationToken);
        }
        catch (OperationCanceledException) when (lifetime.IsCancellationRequested)
        {
            RemovePending(id);
            throw Disconnected(pending);
        }
        catch (OperationCanceledException)
        {
            RemovePending(id);
            await SendCancelBestEffortAsync(id).ConfigureAwait(false);
            throw RequestTimeout(pending);
        }
    }

    private static Exception RequestTimeout(PendingRequest pending, string? message = null) =>
        pending.TransmissionStarted && LocalProtocol.IsMutating(pending.Operation)
            ? new ManagementException(ManagementError.Uncertain,
                "The local management request timed out before the outcome was known.")
            : new TimeoutException(message ?? "The local management request timed out.");

    private async Task WriteFrameAsync(LocalFrame frame, int maxBytes, PendingRequest? pending,
        CancellationToken sendTimeout, CancellationToken caller = default)
    {
        // A caller may withdraw a queued request. Once writing starts, finish the frame
        // under the transport deadline so cancellation cannot split it on the wire.
        using var queued = CancellationTokenSource.CreateLinkedTokenSource(sendTimeout, caller);
        await _writeLock.WaitAsync(queued.Token).ConfigureAwait(false);
        try
        {
            lock (_gate)
            {
                queued.Token.ThrowIfCancellationRequested();
                if (_faulted is not null || Volatile.Read(ref _disposed) != 0)
                {
                    // FaultTransport or DisposeAsync owns completion. Never transmit a
                    // request that the caller can already consider undispatched.
                    return;
                }

                pending?.TransmissionStarted = true;
            }

            await LocalFraming.WriteFrameAsync(_pipe, frame, maxBytes, sendTimeout).ConfigureAwait(false);
        }
        finally
        {
            _writeLock.Release();
        }
    }

    private async Task SendCancelBestEffortAsync(long id)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        var frame = new LocalFrame(LocalFrameKind.Cancel, Id: id);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(1));
        try
        {
            await WriteFrameAsync(frame, LocalManagementChannel.MaxHandshakeBytes, null, timeout.Token)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or OperationCanceledException or
            LocalChannelException)
        {
            // Cancellation is best effort. The server also cancels when the connection closes.
        }
    }

    private static void EnsureSuccess(LocalFrame frame)
    {
        if (frame.Ok == true)
        {
            return;
        }

        if (frame.ChannelError is { } channelError)
        {
            throw MapChannelError(channelError, frame.Message);
        }

        if (frame.Error is { } error)
        {
            throw new ManagementException(error, frame.Message ?? "The local management operation failed.");
        }

        throw new LocalChannelException(LocalChannelError.ProtocolError,
            "The local management server returned a malformed response.");
    }

    private static Exception MapChannelError(LocalChannelError error, string? message) => error switch
    {
        LocalChannelError.Busy => new ManagementException(ManagementError.Busy,
            message ?? "The local management channel is busy."),
        LocalChannelError.UnsupportedOperation => new NotSupportedException(
            message ?? "The operation is not available on this channel."),
        LocalChannelError.Unavailable => new ManagementException(ManagementError.Unavailable,
            message ?? "The local management channel is not available."),
        _ => new LocalChannelException(error, message ?? "The local management channel failed.")
    };

    private async Task<T> InvokeAsync<T>(LocalOperation operation, JsonElement? payload,
        JsonTypeInfo<T> responseType, CancellationToken cancellationToken)
    {
        var frame = await SendRequestAsync(operation, payload, cancellationToken).ConfigureAwait(false);
        EnsureSuccess(frame);
        if (frame.Payload is not { } element || element.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined)
        {
            throw new LocalChannelException(LocalChannelError.ProtocolError,
                "The local management response is missing its payload.");
        }

        try
        {
            return JsonSerializer.Deserialize(element, responseType)
                ?? throw new LocalChannelException(LocalChannelError.ProtocolError,
                    "The local management response payload is invalid.");
        }
        catch (JsonException ex)
        {
            throw new LocalChannelException(LocalChannelError.ProtocolError,
                "The local management response payload is invalid.", ex);
        }
    }

    private async Task InvokeVoidAsync(LocalOperation operation, JsonElement? payload,
        CancellationToken cancellationToken)
    {
        var frame = await SendRequestAsync(operation, payload, cancellationToken).ConfigureAwait(false);
        EnsureSuccess(frame);
    }

    private Task<T> InvokeSync<T>(LocalOperation operation, JsonElement? payload, JsonTypeInfo<T> responseType) =>
        InvokeAsync(operation, payload, responseType, CancellationToken.None);

    public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        FaultTransport(new ObjectDisposedException(nameof(LocalManagementClient)));
        _lifetime.Cancel();
        try
        {
            _pipe.Dispose();
        }
        catch (ObjectDisposedException) { }

        try
        {
            await _readLoop.ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Disposal is best effort.
        }

        _writeLock.Dispose();
        _lifetime.Dispose();
    }
}

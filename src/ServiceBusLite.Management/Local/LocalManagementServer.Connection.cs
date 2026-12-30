using System.IO.Pipes;
using System.Text.Json;

namespace ServiceBusLite.Management.Local;

public sealed partial class LocalManagementServer
{
    private sealed class PendingRequest(long id, LocalOperation operation, CancellationTokenSource cancellation)
    {
        public long Id { get; } = id;
        public LocalOperation Operation { get; } = operation;
        public CancellationTokenSource Cancellation { get; } = cancellation;
        public Task Task { get; set; } = Task.CompletedTask;
        public volatile bool PeerCancelled;
    }

    private sealed class OwnerLease : IDisposable
    {
        private readonly Lock _gate = new();
        private readonly IManagementReceiver? _receiver;
        private readonly IMessageRemoval? _removal;
        private IReceiveSession? _receive;
        private IRemovalSession? _removalSession;
        private bool _disposed;

        public OwnerLease(IManagementReceiver? receiver, IMessageRemoval? removal)
        {
            _receiver = receiver;
            _removal = removal;
        }

        public bool IsDisposed
        {
            get
            {
                lock (_gate)
                {
                    return _disposed;
                }
            }
        }

        public IReceiveSession GetReceive()
        {
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (_receiver is null)
                {
                    throw new ManagementException(ManagementError.InvalidRequest, "Receiving is not available on this channel.");
                }

                return _receive ??= _receiver.CreateSession();
            }
        }

        public IRemovalSession GetRemoval()
        {
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (_removal is null)
                {
                    throw new ManagementException(ManagementError.InvalidRequest, "Removal is not available on this channel.");
                }

                return _removalSession ??= _removal.CreateRemovalSession();
            }
        }

        public void Dispose()
        {
            lock (_gate)
            {
                if (_disposed)
                {
                    return;
                }

                _disposed = true;
                _receive?.Dispose();
                _receive = null;
                _removalSession = null;
            }
        }
    }

    private sealed class Connection : IDisposable
    {
        private readonly LocalManagementServer _server;
        private readonly NamedPipeServerStream _pipe;
        private readonly CancellationTokenSource _lifetime = new();
        private readonly SemaphoreSlim _writeLock = new(1, 1);
        private readonly Lock _gate = new();
        private readonly Dictionary<long, PendingRequest> _pending = [];
        private OwnerLease? _owner;
        private int _aborted;

        public Connection(LocalManagementServer server, NamedPipeServerStream pipe)
        {
            _server = server;
            _pipe = pipe;
        }

        public void Dispose() => Abort();

        public void Abort()
        {
            if (Interlocked.Exchange(ref _aborted, 1) != 0)
            {
                return;
            }

            try
            {
                _lifetime.Cancel();
            }
            catch (ObjectDisposedException) { }

            try
            {
                _pipe.Dispose();
            }
            catch (ObjectDisposedException) { }
        }

        public async Task RunAsync(bool accepted, CancellationToken serverToken)
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token, serverToken);
            try
            {
                if (!await HandshakeAsync(accepted, linked.Token).ConfigureAwait(false))
                {
                    return;
                }

                // A stalled or abandoned pipe must release its owner without a
                // subsequent connection. The deadline covers incomplete frames too.
                using var idle = _server._timeProvider.CreateTimer(
                    static state => ((Connection)state!).Abort(), this,
                    Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                while (!linked.IsCancellationRequested)
                {
                    idle.Change(_server._options.IdleTimeout, Timeout.InfiniteTimeSpan);
                    LocalFrame frame;
                    try
                    {
                        frame = await LocalFraming.ReadFrameAsync(_pipe, _server.MaxRequestBytes, linked.Token)
                            .ConfigureAwait(false);
                    }
                    catch (EndOfStreamException)
                    {
                        break;
                    }
                    catch (LocalChannelException ex)
                    {
                        await TrySendChannelErrorAsync(null, ex.Error, ex.Message).ConfigureAwait(false);
                        break;
                    }

                    if (frame.Kind == LocalFrameKind.Cancel)
                    {
                        HandleCancel(frame);
                        continue;
                    }

                    if (frame.Kind != LocalFrameKind.Request)
                    {
                        await TrySendChannelErrorAsync(null, LocalChannelError.ProtocolError,
                            "Expected a request frame.").ConfigureAwait(false);
                        break;
                    }

                    if (!await HandleRequestAsync(frame, linked.Token).ConfigureAwait(false))
                    {
                        break;
                    }
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or ObjectDisposedException or
                IOException or LocalChannelException)
            {
                // The connection is closing; pending calls are cancelled by the client.
            }
            finally
            {
                await CloseAsync().ConfigureAwait(false);
            }
        }

        private async Task<bool> HandshakeAsync(bool accepted, CancellationToken connectionToken)
        {
            using var handshake = CancellationTokenSource.CreateLinkedTokenSource(connectionToken);
            handshake.CancelAfter(_server.HandshakeTimeout);
            LocalFrame hello;
            try
            {
                hello = await LocalFraming.ReadFrameAsync(_pipe, LocalManagementChannel.MaxHandshakeBytes,
                    handshake.Token).ConfigureAwait(false);
            }
            catch (EndOfStreamException)
            {
                return false;
            }
            catch (LocalChannelException ex)
            {
                await TrySendChannelErrorAsync(null, ex.Error, ex.Message).ConfigureAwait(false);
                return false;
            }
            catch (OperationCanceledException)
            {
                return false;
            }

            if (!accepted)
            {
                await TrySendChannelErrorAsync(null, LocalChannelError.Busy,
                    "Too many local management connections.").ConfigureAwait(false);
                return false;
            }

            if (hello.Kind != LocalFrameKind.ClientHello)
            {
                await TrySendChannelErrorAsync(null, LocalChannelError.ProtocolError,
                    "Expected a client hello.").ConfigureAwait(false);
                return false;
            }

            if (!_server.ValidateCapability(hello.Capability))
            {
                await TrySendChannelErrorAsync(null, LocalChannelError.Unauthorized, "Unauthorized.").ConfigureAwait(false);
                return false;
            }

            if (hello.ProtocolVersion != LocalManagementChannel.ProtocolVersion)
            {
                await TrySendChannelErrorAsync(null, LocalChannelError.VersionMismatch,
                    "Unsupported local channel protocol version.").ConfigureAwait(false);
                return false;
            }

            if ((_server.Capabilities & LocalProtocol.OwnerCapabilities) != 0)
            {
                try
                {
                    _owner = _server.AcquireOwner();
                }
                catch (LocalChannelException ex)
                {
                    await TrySendChannelErrorAsync(null, ex.Error, ex.Message).ConfigureAwait(false);
                    return false;
                }
            }

            var response = new LocalFrame(
                LocalFrameKind.ServerHello,
                ProtocolVersion: LocalManagementChannel.ProtocolVersion,
                Capabilities: _server.Capabilities,
                MaxRequestBytes: _server.MaxRequestBytes,
                MaxResponseBytes: _server.MaxResponseBytes,
                MaxConcurrentRequests: _server.MaxConcurrentRequests);
            return await TryWriteFrameAsync(response, LocalManagementChannel.MaxHandshakeBytes, handshake.Token)
                .ConfigureAwait(false);
        }

        private async Task<bool> HandleRequestAsync(LocalFrame frame, CancellationToken connectionToken)
        {
            if (frame.Id is not long id || id <= 0)
            {
                await TrySendChannelErrorAsync(null, LocalChannelError.ProtocolError,
                    "Missing request id.").ConfigureAwait(false);
                return false;
            }

            if (frame.Operation is not { } operation)
            {
                await TrySendErrorAsync(id, ManagementError.InvalidRequest, "Missing request operation.")
                    .ConfigureAwait(false);
                return true;
            }

            if ((_server.Capabilities & LocalProtocol.RequiredCapability(operation)) == 0)
            {
                await TrySendChannelErrorAsync(id, LocalChannelError.UnsupportedOperation,
                    "The operation is not available on this channel.").ConfigureAwait(false);
                return true;
            }

            PendingRequest? pending = null;
            bool duplicate = false;
            bool busy = false;
            lock (_gate)
            {
                if (_pending.ContainsKey(id))
                {
                    duplicate = true;
                }
                else if (_pending.Count >= _server.MaxConcurrentRequests)
                {
                    busy = true;
                }
                else
                {
                    var cancellation = CancellationTokenSource.CreateLinkedTokenSource(connectionToken);
                    cancellation.CancelAfter(_server.RequestTimeout);
                    pending = new PendingRequest(id, operation, cancellation);
                    _pending.Add(id, pending);
                }
            }

            if (duplicate)
            {
                await TrySendChannelErrorAsync(id, LocalChannelError.ProtocolError,
                    "Duplicate request id.").ConfigureAwait(false);
                return true;
            }

            if (busy)
            {
                await TrySendErrorAsync(id, ManagementError.Busy,
                    "Too many concurrent local management requests.").ConfigureAwait(false);
                return true;
            }

            var task = ExecuteRequestAsync(pending!, frame.Payload, connectionToken);
            pending!.Task = task;
            return true;
        }

        private void HandleCancel(LocalFrame frame)
        {
            if (frame.Id is not long id || id <= 0)
            {
                return;
            }

            PendingRequest? pending;
            lock (_gate)
            {
                if (!_pending.TryGetValue(id, out pending))
                {
                    return;
                }

                pending.PeerCancelled = true;
            }

            try
            {
                pending.Cancellation.Cancel();
            }
            catch (ObjectDisposedException) { }
        }

        private async Task ExecuteRequestAsync(PendingRequest pending, JsonElement? payload, CancellationToken connectionToken)
        {
            Task? abandoned = null;
            try
            {
                var token = pending.Cancellation.Token;
                var dispatch = Task.Run(
                    () => _server.DispatchAsync(pending.Operation, payload, _owner, token), token);
                JsonElement? result;
                try
                {
                    result = await dispatch.WaitAsync(token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    abandoned = dispatch;
                    throw;
                }

                token.ThrowIfCancellationRequested();
                // Free the concurrency slot before transmitting the response so a multiplexed
                // client receiving the reply and immediately issuing the next request cannot
                // race ahead of ReleaseRequestAsync and hit a spurious Busy rejection.
                lock (_gate)
                {
                    _pending.Remove(pending.Id);
                }

                await SendResponseAsync(pending.Id, result, connectionToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (pending.PeerCancelled || connectionToken.IsCancellationRequested ||
                _lifetime.IsCancellationRequested)
            {
                // The peer cancelled or the connection closed; no late response is sent.
            }
            catch (OperationCanceledException)
            {
                await TrySendChannelErrorAsync(pending.Id, LocalChannelError.Timeout,
                    "The local management operation timed out.").ConfigureAwait(false);
            }
            catch (ManagementException ex)
            {
                await TrySendErrorAsync(pending.Id, ex.Error, ex.Message).ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                await TrySendErrorAsync(pending.Id, ManagementError.StaleTarget,
                    "The owner session is no longer active.").ConfigureAwait(false);
            }
            catch (LocalChannelException ex)
            {
                await TrySendChannelErrorAsync(pending.Id, ex.Error, ex.Message).ConfigureAwait(false);
            }
            catch (JsonException)
            {
                await TrySendErrorAsync(pending.Id, ManagementError.InvalidRequest,
                    "The request payload is invalid.").ConfigureAwait(false);
            }
            catch (ArgumentException)
            {
                await TrySendErrorAsync(pending.Id, ManagementError.InvalidRequest,
                    "The request is invalid.").ConfigureAwait(false);
            }
            catch (NotSupportedException)
            {
                await TrySendChannelErrorAsync(pending.Id, LocalChannelError.UnsupportedOperation,
                    "The operation is not available on this channel.").ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                await TrySendErrorAsync(pending.Id, ManagementError.Unavailable,
                    "The local management operation failed.").ConfigureAwait(false);
            }
            finally
            {
                // Shutdown waits only for the response path. A handler that ignores
                // cancellation still owns its slot and token until it actually exits.
                _ = ReleaseRequestAsync(pending, abandoned);
            }
        }

        private async Task ReleaseRequestAsync(PendingRequest pending, Task? abandoned)
        {
            try
            {
                if (abandoned is not null)
                {
                    await abandoned.ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Observe late failures without sending a second response.
            }
            finally
            {
                lock (_gate)
                {
                    _pending.Remove(pending.Id);
                }

                pending.Cancellation.Dispose();
            }
        }

        private async Task SendResponseAsync(long id, JsonElement? payload, CancellationToken connectionToken)
        {
            if (connectionToken.IsCancellationRequested || _lifetime.IsCancellationRequested)
            {
                return;
            }

            var response = new LocalFrame(LocalFrameKind.Response, Id: id, Ok: true, Payload: payload);
            if (!await TryWriteFrameAsync(response, _server.MaxResponseBytes, connectionToken).ConfigureAwait(false) &&
                !connectionToken.IsCancellationRequested && !_lifetime.IsCancellationRequested)
            {
                await TrySendChannelErrorAsync(id, LocalChannelError.FrameTooLarge,
                    "The local management response exceeds the configured bound.").ConfigureAwait(false);
            }
        }

        private Task<bool> TrySendErrorAsync(long id, ManagementError error, string message) =>
            TryWriteFrameAsync(new LocalFrame(LocalFrameKind.Response, Id: id, Ok: false, Error: error,
                Message: message), _server.MaxResponseBytes, _lifetime.Token);

        private Task<bool> TrySendChannelErrorAsync(long? id, LocalChannelError error, string message) =>
            TryWriteFrameAsync(new LocalFrame(LocalFrameKind.Response, Id: id, Ok: false,
                ChannelError: error, Message: message), _server.MaxResponseBytes, _lifetime.Token);

        private async Task<bool> TryWriteFrameAsync(LocalFrame frame, int maxBytes, CancellationToken cancellationToken)
        {
            try
            {
                await _writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return false;
            }

            try
            {
                await LocalFraming.WriteFrameAsync(_pipe, frame, maxBytes, cancellationToken).ConfigureAwait(false);
                return true;
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException or OperationCanceledException or
                LocalChannelException)
            {
                return false;
            }
            finally
            {
                _writeLock.Release();
            }
        }

        private async Task CloseAsync()
        {
            _lifetime.Cancel();
            PendingRequest[] pending;
            lock (_gate)
            {
                pending = [.. _pending.Values];
                _pending.Clear();
            }

            if (pending.Length > 0)
            {
                try
                {
                    await Task.WhenAll(pending.Select(request => request.Task))
                        .WaitAsync(TimeSpan.FromSeconds(2)).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    // Shutdown is bounded and ignores individual request failures.
                }
            }

            if (_owner is not null)
            {
                _server.ReleaseOwner(_owner);
                _owner = null;
            }

            _pipe.Dispose();
            _writeLock.Dispose();
            _lifetime.Dispose();
        }
    }
}

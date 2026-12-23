using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Explorer.Host;

// A validated request token identifies one automation owner. No session ID enters a URL.
// Each owner gets dedicated local-channel connections so its receive/removal sessions are
// isolated from other owners and released when the idle entry is swept or the host stops.
internal sealed class ReceiveSessions : IDisposable
{
    private static readonly TimeSpan IdleTimeout = TimeSpan.FromMinutes(10);
    private readonly TimeProvider _clock;
    private readonly LocalManagementClientOptions _options;
    private readonly LocalManagementCapabilities _capabilities;
    private readonly Lock _gate = new();
    private readonly Dictionary<string, Entry> _owners = [];

    public ReceiveSessions(LocalManagementClientOptions? options, LocalManagementCapabilities capabilities,
        TimeProvider? clock = null)
    {
        _options = options ?? new LocalManagementClientOptions();
        _capabilities = capabilities;
        _clock = clock ?? TimeProvider.System;
    }

    private sealed class Entry(Interaction interaction)
    {
        public Interaction Interaction { get; } = interaction;
        public long LastUsed { get; set; }
    }

    public sealed class Interaction
    {
        private readonly LocalManagementClientOptions _options;
        private readonly LocalManagementCapabilities _capabilities;
        private readonly Lock _gate = new();
        private IReceiveSession? _receiver;
        private IRemovalSession? _removal;
        private LocalManagementClient? _removalClient;
        private bool _disposed;

        internal Interaction(LocalManagementClientOptions options, LocalManagementCapabilities capabilities)
        {
            _options = options;
            _capabilities = capabilities;
        }

        public IReceiveSession Receiver
        {
            get
            {
                lock (_gate)
                {
                    ThrowIfDisposed();
                    if (_receiver is null)
                    {
                        _receiver = OpenReceiveSession();
                    }

                    return _receiver;
                }
            }
        }

        public IRemovalSession? Removal
        {
            get
            {
                if ((_capabilities & LocalManagementCapabilities.Removal) == 0)
                {
                    return null;
                }

                lock (_gate)
                {
                    ThrowIfDisposed();
                    if (_removal is null)
                    {
                        LocalManagementClient? client = null;
                        try
                        {
                            client = LocalManagementClient.ConnectAsync(_options, CancellationToken.None)
                                .GetAwaiter().GetResult();
                            _removal = new HostedRemovalSession(client.CreateRemovalSession());
                            _removalClient = client;
                            client = null;
                            return _removal;
                        }
                        catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
                        {
                            throw LocalChannelErrors.Map(ex);
                        }
                        finally
                        {
                            client?.Dispose();
                        }
                    }

                    return _removal;
                }
            }
        }

        private void ThrowIfDisposed()
        {
            if (_disposed)
            {
                throw new ManagementException(ManagementError.Unavailable,
                    "The local management owner session is no longer active.");
            }
        }

        private HostedReceiveSession OpenReceiveSession()
        {
            LocalManagementClient? bootstrap = null;
            try
            {
                bootstrap = LocalManagementClient.ConnectAsync(_options, CancellationToken.None)
                    .GetAwaiter().GetResult();
                var session = bootstrap.CreateSession();
                return new HostedReceiveSession(session);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
            finally
            {
                bootstrap?.Dispose();
            }
        }

        public void Dispose()
        {
            IReceiveSession? receiver;
            LocalManagementClient? removalClient;
            lock (_gate)
            {
                if (_disposed)
                {
                    return;
                }

                _disposed = true;
                receiver = _receiver;
                _receiver = null;
                _removal = null;
                removalClient = _removalClient;
                _removalClient = null;
            }

            try
            {
                receiver?.Dispose();
            }
            finally
            {
                removalClient?.Dispose();
            }
        }
    }

    public Interaction For(HttpContext context)
    {
        var owner = context.Request.Headers["RequestVerificationToken"].ToString();
        if (owner.Length == 0)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Missing owner.");
        }

        List<Entry>? expired = null;
        Interaction interaction;
        lock (_gate)
        {
            var now = _clock.GetTimestamp();
            foreach (var (key, entry) in _owners)
            {
                if (_clock.GetElapsedTime(entry.LastUsed, now) < IdleTimeout)
                {
                    continue;
                }

                (expired ??= []).Add(entry);
                _owners.Remove(key);
            }

            if (_owners.TryGetValue(owner, out var current))
            {
                current.LastUsed = now;
                interaction = current.Interaction;
            }
            else
            {
                if (_owners.Count >= 64)
                {
                    throw new ManagementException(ManagementError.Busy, "Too many receiving sessions.");
                }

                interaction = new Interaction(_options, _capabilities);
                _owners[owner] = new Entry(interaction) { LastUsed = now };
            }
        }

        if (expired is not null)
        {
            foreach (var entry in expired)
            {
                entry.Interaction.Dispose();
            }
        }

        return interaction;
    }

    public void Dispose()
    {
        Entry[] entries;
        lock (_gate)
        {
            entries = [.. _owners.Values];
            _owners.Clear();
        }

        foreach (var entry in entries)
        {
            entry.Interaction.Dispose();
        }
    }

    private sealed class HostedReceiveSession(IReceiveSession inner) : IReceiveSession
    {
        private int _disposed;

        public async Task<ReceiveResult> ReceiveAsync(ReceiveRequest request, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            try
            {
                return await inner.ReceiveAsync(request, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public async Task<ReceiveResult> ReceiveDeferredAsync(DeferredRequest request,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            try
            {
                return await inner.ReceiveDeferredAsync(request, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public async Task<IReadOnlyList<SettlementResult>> SettleAsync(SettlementRequest request,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            try
            {
                return await inner.SettleAsync(request, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            inner.Dispose();
        }
    }

    private sealed class HostedRemovalSession(IRemovalSession inner) : IRemovalSession
    {
        public RemovalReview Preview(RemovalSelection selection, CancellationToken cancellationToken)
        {
            try
            {
                return inner.Preview(selection, cancellationToken);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public RemovalOutcome Remove(ConfirmRemoval confirmation, CancellationToken cancellationToken)
        {
            try
            {
                return inner.Remove(confirmation, cancellationToken);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public RedriveReview PreviewRedrive(RemovalSelection selection, CancellationToken cancellationToken)
        {
            try
            {
                return inner.PreviewRedrive(selection, cancellationToken);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }

        public IReadOnlyList<RedriveResult> Redrive(ConfirmRemoval confirmation, CancellationToken cancellationToken,
            Action<RedriveResult>? progress = null)
        {
            try
            {
                return inner.Redrive(confirmation, cancellationToken, progress);
            }
            catch (Exception ex) when (LocalChannelErrors.ShouldMap(ex))
            {
                throw LocalChannelErrors.Map(ex);
            }
        }
    }
}

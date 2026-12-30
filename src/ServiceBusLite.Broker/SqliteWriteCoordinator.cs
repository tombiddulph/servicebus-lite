namespace ServiceBusLite.Broker;

/// <summary>
/// Coordinates in-process SQLite write transactions across separate connections opened against
/// the same database file (such as <see cref="SqliteQueueStore"/> and metadata storage).
/// Acquiring this gate must always be a strict leaf operation: hold it only around raw SQLite
/// write statements or transactions, and never invoke external callbacks or acquire higher-level
/// broker locks while holding it.
/// </summary>
internal static class SqliteWriteGate
{
    private static readonly Lock RegistryLock = new();
    private static readonly Dictionary<string, Entry> Entries =
        [with(OperatingSystem.IsWindows() || OperatingSystem.IsMacOS()
            ? StringComparer.OrdinalIgnoreCase
            : StringComparer.Ordinal)];

    internal static Lease Acquire(string databasePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        if (string.Equals(databasePath, ":memory:", StringComparison.OrdinalIgnoreCase))
        {
            return new Lease(canonicalPath: null, new Entry());
        }

        string canonicalPath = Path.GetFullPath(databasePath);
        lock (RegistryLock)
        {
            if (!Entries.TryGetValue(canonicalPath, out Entry? entry))
            {
                entry = new Entry();
                Entries[canonicalPath] = entry;
            }

            entry.RefCount++;
            return new Lease(canonicalPath, entry);
        }
    }

    internal static Scope Enter(Lease? lease) =>
        lease is null ? default : lease.EnterScope();

    internal static bool IsTracked(string databasePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        if (string.Equals(databasePath, ":memory:", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        string canonicalPath = Path.GetFullPath(databasePath);
        lock (RegistryLock)
        {
            return Entries.ContainsKey(canonicalPath);
        }
    }

    private static void Release(string? canonicalPath, Entry entry)
    {
        if (canonicalPath is null)
        {
            return;
        }

        lock (RegistryLock)
        {
            entry.RefCount--;
            if (entry.RefCount == 0 &&
                Entries.TryGetValue(canonicalPath, out Entry? current) &&
                ReferenceEquals(current, entry))
            {
                Entries.Remove(canonicalPath);
            }
        }
    }

    internal sealed class Entry
    {
        internal readonly Lock WriteLock = new();
        internal int RefCount;
    }

    internal sealed class Lease : IDisposable
    {
        private readonly string? _canonicalPath;
        private readonly Entry _entry;
        private int _disposed;

        internal Lease(string? canonicalPath, Entry entry)
        {
            _canonicalPath = canonicalPath;
            _entry = entry;
            if (canonicalPath is null)
            {
                GC.SuppressFinalize(this);
            }
        }

        ~Lease()
        {
            ReleaseCore();
        }

        internal Scope EnterScope() => new(_entry.WriteLock);

        internal bool IsHeldByCurrentThread => _entry.WriteLock.IsHeldByCurrentThread;

        public void Dispose()
        {
            ReleaseCore();
            GC.SuppressFinalize(this);
        }

        private void ReleaseCore()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                Release(_canonicalPath, _entry);
            }
        }
    }

    internal readonly ref struct Scope
    {
        private readonly Lock? _lock;

        internal Scope(Lock writeLock)
        {
            writeLock.Enter();
            _lock = writeLock;
        }

        public void Dispose()
        {
            _lock?.Exit();
        }
    }
}

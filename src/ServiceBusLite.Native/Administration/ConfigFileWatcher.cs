namespace ServiceBusLite.Administration;

/// <summary>
/// Watches a Config.json file for editor save and atomic rename patterns and applies
/// valid changes after a short debounce. Invalid updates log a warning and leave the
/// running broker unchanged.
/// </summary>
public sealed class ConfigFileWatcher : IDisposable
{
    private const int DebounceMilliseconds = 200;
    private readonly string _path;
    private readonly string _directory;
    private readonly string _fileName;
    private readonly QueueMetadataStore _store;
    private readonly Action<string> _warn;
    private readonly Action<string>? _log;
    private readonly Lock _gate = new();
    private FileSystemWatcher? _watcher;
    private Timer? _timer;
    private bool _disposed;

    public ConfigFileWatcher(
        string path,
        QueueMetadataStore store,
        Action<string> warn,
        Action<string>? log = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(warn);
        _path = Path.GetFullPath(path);
        _directory = Path.GetDirectoryName(_path) ?? Directory.GetCurrentDirectory();
        _fileName = Path.GetFileName(_path);
        _store = store;
        _warn = warn;
        _log = log;
    }

    public void Start()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_watcher is not null)
            {
                return;
            }

            _timer = new Timer(static state => ((ConfigFileWatcher)state!).OnDebounce(), this,
                Timeout.Infinite, Timeout.Infinite);
            var watcher = new FileSystemWatcher(_directory, _fileName)
            {
                NotifyFilter = NotifyFilters.LastWrite | NotifyFilters.FileName | NotifyFilters.CreationTime |
                    NotifyFilters.Size,
                IncludeSubdirectories = false
            };
            watcher.Changed += OnChanged;
            watcher.Created += OnChanged;
            watcher.Renamed += OnRenamed;
            watcher.Error += OnError;
            watcher.EnableRaisingEvents = true;
            _watcher = watcher;
        }
    }

    private void OnChanged(object sender, FileSystemEventArgs e) => Schedule();

    private void OnRenamed(object sender, RenamedEventArgs e)
    {
        if (string.Equals(e.Name, _fileName, StringComparison.OrdinalIgnoreCase) ||
            string.Equals(e.OldName, _fileName, StringComparison.OrdinalIgnoreCase))
        {
            Schedule();
        }
    }

    private void OnError(object sender, ErrorEventArgs e) =>
        _warn("Config.json watch reported an error; later changes may not be detected automatically.");

    private void Schedule()
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _timer?.Change(DebounceMilliseconds, Timeout.Infinite);
        }
    }

    private void OnDebounce()
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            ConfigurationReloader.ReloadFile(_path, _store, _warn, _log);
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
            _timer?.Dispose();
            _timer = null;
            if (_watcher is not null)
            {
                _watcher.EnableRaisingEvents = false;
                _watcher.Changed -= OnChanged;
                _watcher.Created -= OnChanged;
                _watcher.Renamed -= OnRenamed;
                _watcher.Error -= OnError;
                _watcher.Dispose();
                _watcher = null;
            }
        }
    }
}

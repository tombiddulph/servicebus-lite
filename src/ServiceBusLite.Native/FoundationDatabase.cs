namespace ServiceBusLite.Native;

/// <summary>
/// Chooses a disposable SQLite database for the foundation smoke. A configured path is
/// used only when it does not exist; existing files are never opened or modified.
/// </summary>
internal sealed class FoundationDatabase : IDisposable
{
    private readonly List<string> _filesToDelete = [];
    private readonly string? _directoryToDelete;

    private FoundationDatabase(string path, bool deleteFile, string? directoryToDelete)
    {
        Path = path;
        _directoryToDelete = directoryToDelete;
        if (deleteFile)
        {
            _filesToDelete.Add(path);
            _filesToDelete.Add(path + "-wal");
            _filesToDelete.Add(path + "-shm");
        }
    }

    public string Path { get; }

    public static FoundationDatabase Create(string? configuredPath)
    {
        if (configuredPath is null)
        {
            string directory = System.IO.Path.Combine(
                System.IO.Path.GetTempPath(),
                $"servicebus-lite-foundation-{Guid.NewGuid():N}");
            Directory.CreateDirectory(directory);
            return new FoundationDatabase(System.IO.Path.Combine(directory, "foundation.db"), deleteFile: true, directory);
        }

        string fullPath = System.IO.Path.GetFullPath(configuredPath);
        if (Directory.Exists(fullPath))
        {
            throw new InvalidOperationException(
                "Set SERVICEBUSLITE_METADATA_PATH to a writable SQLite file in an existing writable directory.");
        }

        string? parent = System.IO.Path.GetDirectoryName(fullPath);
        if (string.IsNullOrEmpty(parent) || !Directory.Exists(parent))
        {
            throw new InvalidOperationException(
                "Set SERVICEBUSLITE_METADATA_PATH to a writable SQLite file in an existing writable directory.");
        }

        if (File.Exists(fullPath) || File.Exists(fullPath + "-wal") ||
            File.Exists(fullPath + "-shm") || File.Exists(fullPath + "-journal"))
        {
            // Never touch pre-existing data. Use a fresh sibling file and remove it on exit.
            string sibling = System.IO.Path.Combine(parent, $".servicebus-lite-foundation-{Guid.NewGuid():N}.db");
            return new FoundationDatabase(sibling, deleteFile: true, directoryToDelete: null);
        }

        // Reserve the new name exclusively before allowing SQLite to open it.
        using var reservation = File.Open(fullPath, FileMode.CreateNew, FileAccess.Write, FileShare.None);
        return new FoundationDatabase(fullPath, deleteFile: false, directoryToDelete: null);
    }

    public void Dispose()
    {
        foreach (string file in _filesToDelete)
        {
            try
            {
                File.Delete(file);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }

        if (_directoryToDelete is not null)
        {
            try
            {
                Directory.Delete(_directoryToDelete, recursive: false);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }
    }
}

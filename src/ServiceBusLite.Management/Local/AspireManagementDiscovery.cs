namespace ServiceBusLite.Management.Local;

/// <summary>Finds a live host-process broker without exposing its capability.</summary>
public static class AspireManagementDiscovery
{
    public static async Task<string> ResolveAsync(
        string identity,
        string? instance = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(identity);
        LocalManagementChannel.ValidateInstance(instance);
        var directory = LocalEndpointStore.DirectoryPath;
        if (!Directory.Exists(directory))
        {
            throw new LocalChannelException(
                LocalChannelError.Unavailable,
                "No matching registration exists."
            );
        }

        var matches = new List<string>();
        var stale = false;
        foreach (var path in Directory.EnumerateFiles(directory, "management-v1.*.json.aspire"))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var name = Path.GetFileName(path);
            var id = name["management-v1.".Length..^".json.aspire".Length];
            try
            {
                LocalManagementChannel.ValidateInstance(id);
            }
            catch (ArgumentException)
            {
                continue;
            }
            if (instance is not null && id != instance)
            {
                continue;
            }

            var registration = AspireRegistration.Read(id);
            if (registration is null || registration.Value.Identity != identity)
            {
                continue;
            }

            // The channel owns this lock throughout descriptor publication and cleanup.
            // Only an orphan can be removed while holding it.
            try
            {
                using var lockFile = new FileStream(
                    LocalEndpointStore.GetLockPath(id),
                    FileMode.OpenOrCreate,
                    FileAccess.ReadWrite,
                    FileShare.None
                );
                AspireRegistration.DeleteIfOwned(id, registration.Value.ServerId);
                LocalEndpointStore.DeleteIfOwned(registration.Value.ServerId, id);
                stale = true;
                continue;
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException)
            {
                throw new LocalChannelException(
                    LocalChannelError.Unavailable,
                    "Cannot verify a matching registration."
                );
            }

            matches.Add(id);
        }

        if (stale)
        {
            throw new LocalChannelException(
                LocalChannelError.Unavailable,
                "A stale matching registration was removed; retry discovery."
            );
        }
        if (matches.Count == 0)
        {
            throw new LocalChannelException(
                LocalChannelError.Unavailable,
                "No matching registration exists."
            );
        }
        if (matches.Count != 1)
        {
            throw new LocalChannelException(
                LocalChannelError.Unavailable,
                "Multiple matching registrations exist; select an instance explicitly."
            );
        }

        try
        {
            await using var probe = await LocalManagementClient.ConnectAsync(
                new LocalManagementClientOptions
                {
                    Instance = matches[0], ExpectedDiscoveryIdentity = identity,
                    ConnectTimeout = TimeSpan.FromSeconds(2)
                }, cancellationToken).ConfigureAwait(false);
        }
        catch (LocalChannelException)
        {
            throw new LocalChannelException(LocalChannelError.Unavailable,
                "The matching registration is stale or its broker is unavailable.");
        }
        return matches[0];
    }
}

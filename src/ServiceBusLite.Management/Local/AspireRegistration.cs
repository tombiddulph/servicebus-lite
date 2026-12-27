namespace ServiceBusLite.Management.Local;

// This sidecar contains no capability. It is bound to the descriptor's server ID and is
// published and removed while the server owns the existing per-instance lock.
internal static class AspireRegistration
{
    public static string PathFor(string? instance) => LocalManagementChannel.GetDescriptorPath(instance) + ".aspire";

    public static void Write(string? instance, Guid serverId, string? identity)
    {
        if (identity is null) { return; }
        if (!ValidIdentity(identity)) { throw new ArgumentException("Invalid Aspire management identity."); }
        var path = PathFor(instance);
        var temporary = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            using (var stream = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            using (var writer = new StreamWriter(stream))
            {
                writer.Write(identity + "\n" + serverId.ToString("N"));
            }
            if (!OperatingSystem.IsWindows())
            {
                File.SetUnixFileMode(temporary, UnixFileMode.UserRead | UnixFileMode.UserWrite);
            }
            File.Move(temporary, path, overwrite: true);
        }
        finally
        {
            try { File.Delete(temporary); }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
        }
    }

    public static (string Identity, Guid ServerId)? Read(string? instance)
    {
        try
        {
            using var stream = new FileStream(PathFor(instance), FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            if (stream.Length != 97) { return null; }
            using var reader = new StreamReader(stream);
            var text = reader.ReadToEnd();
            if (text.Length != 97 || text[64] != '\n' || !ValidIdentity(text[..64]) ||
                !Guid.TryParseExact(text[65..], "N", out var id) || id == Guid.Empty) { return null; }
            return (text[..64], id);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { return null; }
    }

    public static bool Matches(string? instance, Guid serverId, string identity) =>
        Read(instance) is { } registration && registration.ServerId == serverId && registration.Identity == identity;

    public static void DeleteIfOwned(string? instance, Guid serverId)
    {
        try
        {
            if (Read(instance) is { } registration && registration.ServerId == serverId)
            {
                File.Delete(PathFor(instance));
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
    }

    private static bool ValidIdentity(string value) => value.Length == 64 && value.All(c =>
        c is >= '0' and <= '9' or >= 'a' and <= 'f');
}

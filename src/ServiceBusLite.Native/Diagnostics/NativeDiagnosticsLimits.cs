namespace ServiceBusLite.Native.Diagnostics;

internal static class NativeDiagnosticsLimits
{
    internal const int MaxEntities = 64;
    internal const int MaxConnections = 1024;
    internal const int MaxSessions = 1024;
    internal const int MaxLinks = 1024;
    internal const int MaxMissingEntities = 128;
    internal const int MaxMissingEntityTargetLength = 260;
}

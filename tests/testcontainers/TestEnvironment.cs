using System.Runtime.CompilerServices;

namespace ServiceBusLite.Testcontainers;

internal static class TestEnvironment
{
    // The fixture disposes its own container, volume and network explicitly. Disabling
    // the shared Reaper avoids pulling and leaving a process-wide helper container.
    [ModuleInitializer]
    internal static void Initialize()
    {
        Environment.SetEnvironmentVariable("TESTCONTAINERS_RYUK_DISABLED", "true");
    }
}

using System.Runtime.CompilerServices;

namespace ServiceBusLite.Tool;

internal static class Program
{
    public static Task<int> Main(string[] args) =>
        args is ["--tui", ..] ? RunInteractiveAsync(args) : Native.Program.Main(args);

    // Resolving Dashboard's base type loads XenoAtom. Keep it off the headless JIT path.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static Task<int> RunInteractiveAsync(string[] args)
    {
        if (Telemetry.OperationLogsEnabled)
        {
            return Fail($"--tui cannot be used with {Telemetry.OperationLogsEnvironmentVariable}=true.");
        }
        if (Console.IsInputRedirected || Console.IsOutputRedirected)
        {
            return Fail("--tui requires an interactive terminal for input and output.");
        }
        return Native.Program.RunBrokerAsync(args[1..], Dashboard.RunAsync);
    }

    private static Task<int> Fail(string message)
    {
        Console.Error.WriteLine($"servicebus-lite: {message}");
        return Task.FromResult(2);
    }
}

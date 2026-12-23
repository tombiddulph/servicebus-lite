namespace ServiceBusLite.Tool;

internal static class Program
{
    public static Task<int> Main(string[] args) => ServiceBusLite.Native.Program.Main(args);
}

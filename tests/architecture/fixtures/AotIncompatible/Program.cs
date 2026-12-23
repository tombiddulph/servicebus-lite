using System.Text.Json;

namespace ServiceBusLite.Architecture.Fixtures;

/// <summary>
/// Deliberately incompatible with Native AOT: reflection-based System.Text.Json
/// serialization is unsupported without a source-generated context.
/// </summary>
internal static class Program
{
    private static void Main()
    {
        Console.WriteLine(JsonSerializer.Serialize(new Payload("synthetic")));
    }
}

public sealed record Payload(string Name);

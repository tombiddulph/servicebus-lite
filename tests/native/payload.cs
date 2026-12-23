#:property PublishAot=false

using System.Security.Cryptography;
using System.Text.Json;

if (args is ["--self-test"])
{
    var root = Directory.CreateTempSubdirectory("sbl-payload-");
    try
    {
        var executable = Path.Combine(root.FullName, "ServiceBusLite.Native");
        var library = Path.Combine(root.FullName, "libe_sqlite3.so");
        File.WriteAllBytes(executable, [1, 2]);
        ExpectRejection(root);
        File.WriteAllBytes(library, [3]);
        File.WriteAllBytes(executable + ".dbg", [4, 5, 6, 7]);
        var result = Inspect(root);
        if (result.RuntimeBytes != 3 || result.DebugBytes != 4 || result.Files.Count != 3)
        {
            throw new InvalidOperationException("Incorrect inventory totals.");
        }
        var extra = Path.Combine(root.FullName, "unexpected.dll");
        File.WriteAllBytes(extra, [0]);
        ExpectRejection(root);
        File.Delete(extra);
        File.Delete(library);
        File.CreateSymbolicLink(library, executable);
        ExpectRejection(root);
        Console.WriteLine("PASS payload totals, missing, unexpected and linked files");
    }
    finally { root.Delete(recursive: true); }
    return 0;
}

if (args.Length != 1)
{
    Console.Error.WriteLine("Usage: payload.cs PUBLISH_DIRECTORY | --self-test");
    return 2;
}

Console.WriteLine(JsonSerializer.Serialize(Inspect(new DirectoryInfo(args[0]))));
return 0;

static void ExpectRejection(DirectoryInfo directory)
{
    try { Inspect(directory); }
    catch (InvalidDataException) { return; }
    throw new InvalidOperationException("Invalid payload was accepted.");
}

static Inventory Inspect(DirectoryInfo directory)
{
    if (directory.LinkTarget is not null)
    {
        throw new InvalidDataException("Expected a publish directory, not a link.");
    }
    var files = new List<Entry>();
    foreach (var item in directory.EnumerateFileSystemInfos().OrderBy(i => i.Name, StringComparer.Ordinal))
    {
        if (item is not FileInfo file || item.LinkTarget is not null || file.Length == 0)
        {
            throw new InvalidDataException($"Invalid entry: {item.Name}");
        }
        var debug = item.Name switch
        {
            "ServiceBusLite.Native" or "libe_sqlite3.so" => false,
            "ServiceBusLite.Native.dbg" or "ServiceBusLite.Broker.pdb" or "ServiceBusLite.Management.pdb" => true,
            _ => throw new InvalidDataException($"Unexpected file: {item.Name}")
        };
        using var stream = file.OpenRead();
        files.Add(new(item.Name, stream.Length, debug, Convert.ToHexStringLower(SHA256.HashData(stream))));
    }
    if (files.Count(f => !f.Debug) != 2)
    {
        throw new InvalidDataException("Require ServiceBusLite.Native and libe_sqlite3.so.");
    }
    return new(files.Where(f => !f.Debug).Sum(f => f.Bytes), files.Where(f => f.Debug).Sum(f => f.Bytes), files);
}

internal sealed record Entry(string Name, long Bytes, bool Debug, string Sha256);
internal sealed record Inventory(long RuntimeBytes, long DebugBytes, List<Entry> Files);

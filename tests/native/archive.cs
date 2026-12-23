#:property PublishAot=false

using System.Diagnostics;
using System.Formats.Tar;
using System.IO.Compression;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Xml.Linq;

var build = args.Length == 0 || args is ["--release", _, _];
if (build)
{
    var host = RuntimeInformation.RuntimeIdentifier;
    var output = Path.GetFullPath(Path.Combine("bin", "native", host, Guid.NewGuid().ToString("N")[..8]));
    args = args is ["--release", var expected, var package]
        ? [expected, Path.Combine(output, "publish"), package]
        : [host, Path.Combine(output, "publish"), Path.Combine(output, "package")];
}
if (args is not [var rid, var publish, var destination])
{
    throw new ArgumentException("Expected RID, publish directory and fresh archive directory. Run from the repository root.");
}

if (rid != RuntimeInformation.RuntimeIdentifier || RuntimeInformation.OSArchitecture != RuntimeInformation.ProcessArchitecture)
{
    throw new InvalidOperationException($"Package {rid} on a matching native host; current runtime: {RuntimeInformation.RuntimeIdentifier}.");
}

var sqlite = rid switch
{
    "linux-x64" or "linux-arm64" => "libe_sqlite3.so",
    "win-x64" or "win-arm64" => "e_sqlite3.dll",
    "osx-arm64" => "libe_sqlite3.dylib",
    _ => throw new ArgumentException($"Unsupported RID: {rid}")
};
var windows = OperatingSystem.IsWindows();
var broker = windows ? "ServiceBusLite.Native.exe" : "ServiceBusLite.Native";
Console.WriteLine($"Native check: {rid}, {RuntimeInformation.OSDescription}, {RuntimeInformation.FrameworkDescription}");
if (build)
{
    Run("publish", "src/ServiceBusLite.Native", "-c", "Release", "-r", rid, "--self-contained", "true",
        "-o", publish, "-p:PublishAot=true", "-p:PublishTrimmed=true", "-p:SuppressTrimAnalysisWarnings=false",
        "-warnaserror");
}
var version = XDocument.Load("src/ServiceBusLite.Native/ServiceBusLite.Native.csproj")
    .Descendants("Version").Single().Value;
var name = $"servicebus-lite-{version}-{rid}" + (windows ? ".zip" : ".tar.gz");
var archive = Path.Combine(destination, name);
var extracted = Path.Combine(destination, "extracted");
if (Directory.Exists(destination))
{
    throw new IOException($"Use a fresh archive directory: {destination}");
}
Directory.CreateDirectory(destination);
var staging = Directory.CreateTempSubdirectory("sbl-package-");
try
{
    foreach (var file in new[] { broker, sqlite })
    {
        File.Copy(Path.Combine(publish, file), Path.Combine(staging.FullName, file));
        Console.WriteLine($"{file}: {new FileInfo(Path.Combine(publish, file)).Length:N0} bytes");
    }
    foreach (var file in new[] { "LICENSE", "THIRD-PARTY-NOTICES.md" })
    {
        File.Copy(file, Path.Combine(staging.FullName, file));
    }
    File.WriteAllText(Path.Combine(staging.FullName, "README.txt"), $"""
        Service Bus Lite {version} ({rid})
        Keep {sqlite} beside {broker}. No shared .NET runtime is needed.
        Run {(windows ? @".\" : "./")}{broker} from a terminal. Stop with Ctrl+C.
        Use synthetic data only. AMQP: 127.0.0.1:5672. HTTP: http://127.0.0.1:5300/health
        Default queue: orders. Storage: in memory. Explorer runs separately.
        https://github.com/tombiddulph/servicebus-lite
        """);
    if (windows)
    {
        ZipFile.CreateFromDirectory(staging.FullName, archive, CompressionLevel.SmallestSize, false);
        ZipFile.ExtractToDirectory(archive, extracted);
    }
    else
    {
        using (var output = File.Create(archive))
        using (var gzip = new GZipStream(output, CompressionLevel.SmallestSize))
        {
            TarFile.CreateFromDirectory(staging.FullName, gzip, false);
        }
        Directory.CreateDirectory(extracted);
        using var input = File.OpenRead(archive);
        using var reader = new GZipStream(input, CompressionMode.Decompress);
        TarFile.ExtractToDirectory(reader, extracted, false);
    }
    foreach (var file in staging.GetFiles())
    {
        using var original = file.OpenRead();
        using var copy = File.OpenRead(Path.Combine(extracted, file.Name));
        if (!SHA256.HashData(original).SequenceEqual(SHA256.HashData(copy)))
        {
            throw new InvalidDataException($"Archive changed {file.Name}.");
        }
    }
    using var stream = File.OpenRead(archive);
    var checksum = $"{Convert.ToHexStringLower(SHA256.HashData(stream))}  {name}\n";
    File.WriteAllText(archive + ".sha256", checksum);
    Console.Write(checksum);
}
finally
{
    staging.Delete(true);
}

foreach (var probe in new[] { "interop", "management" })
{
    // Management also exercises the disabled queue configured by the listener fixture.
    var mode = probe == "interop" ? "--broker" : "--listener";
    Run("run", "--file", "tests/native/driver.cs", "-c", "Release", "--", mode, Path.Combine(extracted, broker),
        "--", "dotnet", "run", "--file", $"tests/native/{probe}.cs", "-c", "Release", "--", "{port}");
}
Console.WriteLine($"PASS {rid}: {archive} ({new FileInfo(archive).Length:N0} bytes)");

static void Run(params string[] arguments)
{
    var start = new ProcessStartInfo("dotnet") { UseShellExecute = false };
    foreach (var argument in arguments)
    {
        start.ArgumentList.Add(argument);
    }
    using var child = Process.Start(start)!;
    child.WaitForExit();
    if (child.ExitCode != 0)
    {
        throw new InvalidOperationException($"dotnet {arguments[0]} failed with exit code {child.ExitCode}.");
    }
}

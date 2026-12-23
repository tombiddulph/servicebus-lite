#:property PublishAot=false
#:package Microsoft.Data.Sqlite@11.0.1

using System.Diagnostics;
using System.Runtime.InteropServices;
using Microsoft.Data.Sqlite;

string? requiredArch = null;
string? image = null;
var checkDocker = true;
for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--require-arch" when i + 1 < args.Length:
            requiredArch = NormalizeArch(args[++i].Split('/').Last());
            break;
        case "--image" when i + 1 < args.Length:
            image = args[++i];
            break;
        case "--no-docker":
            checkDocker = false;
            break;
        default:
            Console.Error.WriteLine("Usage: dotnet run --file tests/architecture/guard.cs -c Release -- [--require-arch amd64|arm64] [--image IMAGE] [--no-docker]");
            return 2;
    }
}

var processArch = NormalizeArch(RuntimeInformation.ProcessArchitecture.ToString());
var (hostOs, hostArch, hostDetail) = Host();
var dotnetRuntime = Environment.Version.ToString();
var sdk = TryRun("dotnet", "--version") ?? "unknown";
var sqlite = SqliteVersion();
var reasons = new List<string>();

if (hostArch != processArch)
{
    reasons.Add($"host {hostOs}/{hostArch} differs from .NET process {processArch}");
}

if (hostOs == "darwin" && NormalizeArch(TryRun("sysctl", "-n", "hw.optional.arm64") ?? "") == "1" && processArch != "arm64")
{
    reasons.Add($".NET process {processArch} is emulated on Apple Silicon (Rosetta)");
}

string? dockerClient = null, dockerServer = null, dockerDaemon = null, dockerArch = null;
if (checkDocker)
{
    var version = TryRun("docker", "version", "--format", "{{.Client.Version}}|{{.Server.Version}}|{{.Server.Os}}/{{.Server.Arch}}");
    if (version is null)
    {
        reasons.Add("Docker daemon is unavailable");
    }
    else
    {
        var fields = version.Split('|');
        if (fields.Length != 3 || !TryPlatform(fields[2], out _, out dockerArch))
        {
            reasons.Add("Docker server platform is unavailable");
        }
        else
        {
            (dockerClient, dockerServer, dockerDaemon) = (fields[0], fields[1], fields[2]);
            if (dockerArch != hostArch)
            {
                reasons.Add($"Docker daemon {dockerDaemon} differs from host {hostOs}/{hostArch}");
            }
        }
    }
}

string? imagePlatform = null, imageId = null, imageVersion = null, imageArch = null;
if (image is not null)
{
    var inspected = TryRun("docker", "image", "inspect", "-f",
        """{{.Os}}/{{.Architecture}}|{{.Id}}|{{index .Config.Labels "org.opencontainers.image.version"}}""", image);
    if (inspected is null)
    {
        reasons.Add($"image {image} is unavailable");
    }
    else
    {
        var fields = inspected.Split('|');
        if (fields.Length != 3 || !TryPlatform(fields[0], out _, out imageArch))
        {
            reasons.Add($"image {image} platform is unavailable");
        }
        else
        {
            (imagePlatform, imageId, imageVersion) = (fields[0], fields[1], fields[2] is { Length: > 0 } label ? label : "unlabeled");
            if (imageArch != hostArch)
            {
                reasons.Add($"image {imagePlatform} differs from host {hostOs}/{hostArch}");
            }
        }
    }
}

if (requiredArch is not null && requiredArch != hostArch)
{
    reasons.Add($"required native architecture {requiredArch}, found {hostArch}");
}

Console.WriteLine($"Architecture guard: host={hostOs}/{hostArch} ({hostDetail})");
Console.WriteLine($"Architecture guard: process={RuntimeInformation.RuntimeIdentifier} ({processArch}), .NET={dotnetRuntime}, SDK={sdk}");
if (checkDocker)
{
    Console.WriteLine($"Architecture guard: docker=client {dockerClient ?? "unknown"}/server {dockerServer ?? "unknown"}, daemon={dockerDaemon ?? "unknown"}");
}

if (image is not null)
{
    Console.WriteLine($"Architecture guard: image={image} platform={imagePlatform ?? "unknown"} id={imageId ?? "unknown"} version={imageVersion ?? "unknown"}");
}

Console.WriteLine($"Architecture guard: sqlite={sqlite.Library} (Microsoft.Data.Sqlite {sqlite.Package})");

if (reasons.Count > 0)
{
    Console.Error.WriteLine($"Architecture guard: REFUSED {string.Join("; ", reasons)}.");
    Console.Error.WriteLine("Architecture guard: emulated or cross-architecture results are not native evidence; run on matching native hardware.");
    return 1;
}

Console.WriteLine($"Architecture guard: emulation=none, native=yes{(requiredArch is null ? "" : $", required={requiredArch}")}");

return 0;

static (string Os, string Arch, string Detail) Host()
{
    if (OperatingSystem.IsWindows())
    {
        var arch = NormalizeArch(RuntimeInformation.OSArchitecture.ToString());
        return ("windows", arch, $"Windows {RuntimeInformation.OSDescription}");
    }

    var kernel = (TryRun("uname", "-s") ?? "unknown").ToLowerInvariant();
    var machine = TryRun("uname", "-m") ?? "unknown";
    var os = kernel switch
    {
        "linux" => "linux",
        "darwin" => "darwin",
        "freebsd" => "freebsd",
        _ => kernel
    };
    return (os, NormalizeArch(machine), $"{kernel} {machine}");
}

static string NormalizeArch(string value) => value.Trim().ToLowerInvariant() switch
{
    "x86_64" or "amd64" or "x64" => "amd64",
    "aarch64" or "arm64" => "arm64",
    "armv7l" or "armv7" or "arm" => "arm",
    "x86" or "i386" or "i686" => "x86",
    var other => other
};

static bool TryPlatform(string value, out string os, out string arch)
{
    var parts = value.Trim().Split('/');
    if (parts.Length < 2 || parts[0].Length == 0 || parts[1].Length == 0)
    {
        os = arch = "";
        return false;
    }
    os = parts[0].ToLowerInvariant();
    arch = NormalizeArch(parts[1]);
    return true;
}

static (string Library, string Package) SqliteVersion()
{
    using var connection = new SqliteConnection("Data Source=:memory:");
    connection.Open();
    using var command = connection.CreateCommand();
    command.CommandText = "select sqlite_version();";
    var library = (string)command.ExecuteScalar()!;
    var version = typeof(SqliteConnection).Assembly.GetName().Version!;
    return (library, $"{version.Major}.{version.Minor}.{Math.Max(0, version.Build)}");
}

static string? TryRun(string command, params string[] arguments)
{
    try
    {
        var info = new ProcessStartInfo(command)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false
        };
        foreach (var argument in arguments)
        {
            info.ArgumentList.Add(argument);
        }

        using var process = Process.Start(info);
        if (process is null)
        {
            return null;
        }

        var output = process.StandardOutput.ReadToEnd();
        process.StandardError.ReadToEnd();
        process.WaitForExit();
        return process.ExitCode == 0 ? output.Trim() : null;
    }
    catch (Exception ex) when (ex is System.ComponentModel.Win32Exception or IOException)
    {
        return null;
    }
}

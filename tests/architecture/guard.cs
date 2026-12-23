#:property PublishAot=false
#:package Microsoft.Data.Sqlite@11.0.1

using System.Buffers.Binary;
using System.Diagnostics;
using System.Runtime.InteropServices;
using Microsoft.Data.Sqlite;

string? requiredArch = null;
string? image = null;
string? nativePublish = null;
var checkDocker = true;
var requireToolchain = false;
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
        case "--native-publish" when i + 1 < args.Length:
            nativePublish = args[++i];
            break;
        case "--require-toolchain":
            requireToolchain = true;
            break;
        case "--no-docker":
            checkDocker = false;
            break;
        default:
            Console.Error.WriteLine("Usage: dotnet run --file tests/architecture/guard.cs -c Release -- [--require-arch amd64|arm64] [--image IMAGE] [--native-publish DIR] [--require-toolchain] [--no-docker]");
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

string? nativePublishDetail = null;
if (nativePublish is not null)
{
    CheckNativePublish(nativePublish, hostArch, requiredArch, reasons, out nativePublishDetail);
}

string? toolchainDetail = null;
if (requireToolchain)
{
    CheckToolchain(reasons, out toolchainDetail);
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

if (nativePublish is not null)
{
    Console.WriteLine($"Architecture guard: native-publish={Path.GetFullPath(nativePublish)} {nativePublishDetail ?? "invalid"}");
}

if (requireToolchain)
{
    Console.WriteLine($"Architecture guard: toolchain={toolchainDetail ?? "invalid"}");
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

static void CheckNativePublish(
    string directory,
    string hostArch,
    string? requiredArch,
    List<string> reasons,
    out string? detail)
{
    directory = Path.GetFullPath(directory);
    detail = "executable=missing, libe_sqlite3=missing, self-contained=no";
    if (!Directory.Exists(directory))
    {
        reasons.Add($"native publish directory {directory} is unavailable");
        return;
    }

    var executable = Path.Combine(directory, "ServiceBusLite.Native");
    var libeSqlite3 = Path.Combine(directory, "libe_sqlite3.so");
    var executableInfo = InspectElf(executable, requireExecutable: true);
    if (!executableInfo.Ok)
    {
        reasons.Add($"native executable ServiceBusLite.Native {executableInfo.Error}");
    }
    else
    {
        if (executableInfo.Arch != hostArch)
        {
            reasons.Add($"native executable ServiceBusLite.Native is {executableInfo.Arch}, expected {hostArch}");
        }

        if (requiredArch is not null && executableInfo.Arch != requiredArch)
        {
            reasons.Add($"native executable ServiceBusLite.Native is {executableInfo.Arch}, required {requiredArch}");
        }
    }

    var libInfo = InspectElf(libeSqlite3, requireExecutable: false);
    if (!libInfo.Ok)
    {
        reasons.Add($"libe_sqlite3.so {libInfo.Error}");
    }
    else
    {
        if (libInfo.Arch != hostArch)
        {
            reasons.Add($"libe_sqlite3.so is {libInfo.Arch}, expected {hostArch}");
        }

        if (requiredArch is not null && libInfo.Arch != requiredArch)
        {
            reasons.Add($"libe_sqlite3.so is {libInfo.Arch}, required {requiredArch}");
        }
    }

    var managedArtifacts = new List<string>();
    foreach (var file in Directory.EnumerateFiles(directory, "*", SearchOption.AllDirectories))
    {
        var name = Path.GetFileName(file);
        if (name.EndsWith(".dll", StringComparison.OrdinalIgnoreCase) ||
            name.EndsWith(".runtimeconfig.json", StringComparison.OrdinalIgnoreCase) ||
            name.EndsWith(".deps.json", StringComparison.OrdinalIgnoreCase))
        {
            managedArtifacts.Add(Path.GetRelativePath(directory, file).Replace('\\', '/'));
        }
    }

    foreach (var relative in managedArtifacts)
    {
        reasons.Add($"native publish contains managed runtime artefact {relative}");
    }

    detail = $"executable={(executableInfo.Ok ? executableInfo.Arch : "missing")}, " +
        $"libe_sqlite3={(libInfo.Ok ? libInfo.Arch : "missing")}, " +
        $"self-contained={(managedArtifacts.Count == 0 ? "yes" : "no")}";
}

static (bool Ok, string Arch, string Error) InspectElf(string path, bool requireExecutable)
{
    if (!File.Exists(path))
    {
        return (false, "", "is unavailable");
    }

    try
    {
        using var stream = File.OpenRead(path);
        Span<byte> header = stackalloc byte[20];
        if (stream.ReadAtLeast(header, header.Length, throwOnEndOfStream: false) != header.Length ||
            header[0] != 0x7F || header[1] != (byte)'E' || header[2] != (byte)'L' || header[3] != (byte)'F')
        {
            return (false, "", "is not an ELF file");
        }

        if (header[4] != 2 || header[5] != 1)
        {
            return (false, "", "is not a 64-bit little-endian ELF file");
        }

        var elfType = BinaryPrimitives.ReadUInt16LittleEndian(header.Slice(16, 2));
        var machine = BinaryPrimitives.ReadUInt16LittleEndian(header.Slice(18, 2));
        var arch = machine switch
        {
            62 => "amd64",
            183 => "arm64",
            _ => $"unknown(0x{machine:x4})"
        };
        if (requireExecutable)
        {
            if (elfType is not (2 or 3))
            {
                return (false, arch, $"has unexpected ELF type {elfType}");
            }

            if (!OperatingSystem.IsWindows() && (File.GetUnixFileMode(path) & UnixFileMode.UserExecute) == 0)
            {
                return (false, arch, "is not executable");
            }
        }
        else if (elfType != 3)
        {
            return (false, arch, $"is not a shared object (ELF type {elfType})");
        }

        return (true, arch, "");
    }
    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
    {
        return (false, "", $"could not be read: {ex.Message}");
    }
}

static void CheckToolchain(List<string> reasons, out string? detail)
{
    detail = null;
    if (!OperatingSystem.IsLinux())
    {
        reasons.Add("native toolchain check requires Linux");
        detail = "clang missing; linker missing; zlib missing";
        return;
    }

    string? clangVersion = null;
    string? linkerVersion = null;
    string? zlibVersion = null;
    var clang = RunProcess("clang", null, "--version");
    if (clang.ExitCode != 0 || string.IsNullOrWhiteSpace(clang.Output))
    {
        reasons.Add("native clang is unavailable");
    }
    else
    {
        clangVersion = FirstLine(clang.Output);
    }

    if (clangVersion is not null)
    {
        var link = RunProcess("clang", null, "-print-prog-name=ld");
        var linker = link.Output.Trim();
        if (link.ExitCode != 0 || string.IsNullOrEmpty(linker))
        {
            reasons.Add("native linker is unavailable");
        }
        else
        {
            var linkerCheck = RunProcess(linker, null, "--version");
            if (linkerCheck.ExitCode != 0 || string.IsNullOrWhiteSpace(linkerCheck.Output))
            {
                reasons.Add($"native linker {linker} is unavailable");
            }
            else
            {
                linkerVersion = $"{linker} ({FirstLine(linkerCheck.Output)})";
            }
        }

        var probeDirectory = Directory.CreateTempSubdirectory("sbl-guard-toolchain-");
        try
        {
            var source = Path.Combine(probeDirectory.FullName, "probe.c");
            var probe = Path.Combine(probeDirectory.FullName, "probe");
            File.WriteAllText(source,
                "#include <stdio.h>\n#include <zlib.h>\n" +
                "int main(void) { const char *v = zlibVersion(); if (v == NULL || v[0] == '\\0') return 1; puts(v); return 0; }\n");
            var compile = RunProcess("clang", null, source, "-lz", "-o", probe);
            if (compile.ExitCode != 0)
            {
                reasons.Add("zlib development files are unavailable to the native linker");
            }
            else
            {
                var run = RunProcess(probe, null);
                if (run.ExitCode != 0 || string.IsNullOrWhiteSpace(run.Output))
                {
                    reasons.Add("native zlib probe failed");
                }
                else
                {
                    zlibVersion = run.Output.Trim();
                }
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            reasons.Add($"native zlib probe failed: {ex.Message}");
        }
        finally
        {
            try
            {
                probeDirectory.Delete(recursive: true);
            }
            catch (IOException)
            {
            }
        }
    }

    detail = $"clang {clangVersion ?? "missing"}; linker {linkerVersion ?? "missing"}; zlib {zlibVersion ?? "missing"}";
}

static string FirstLine(string value)
{
    var newline = value.IndexOfAny(['\r', '\n']);
    return (newline >= 0 ? value[..newline] : value).Trim();
}

static (int ExitCode, string Output) RunProcess(string command, string? input, params string[] arguments)
{
    try
    {
        var info = new ProcessStartInfo(command)
        {
            RedirectStandardInput = input is not null,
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
            return (-1, "process did not start");
        }

        if (input is not null)
        {
            process.StandardInput.Write(input);
            process.StandardInput.Close();
        }

        var output = process.StandardOutput.ReadToEnd();
        var error = process.StandardError.ReadToEnd();
        process.WaitForExit();
        var combined = string.Join("\n", new[] { output, error }.Where(text => !string.IsNullOrWhiteSpace(text))).Trim();
        return (process.ExitCode, combined);
    }
    catch (Exception ex) when (ex is System.ComponentModel.Win32Exception or IOException or UnauthorizedAccessException)
    {
        return (-1, ex.Message);
    }
}

static string? TryRun(string command, params string[] arguments)
{
    var result = RunProcess(command, null, arguments);
    return result.ExitCode == 0 ? result.Output : null;
}

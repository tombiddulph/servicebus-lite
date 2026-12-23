#:property PublishAot=false

using System.Diagnostics;
using System.Formats.Tar;
using System.Net.Http;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

if (args.Length == 0 || args is ["-h"] or ["--help"])
{
    Usage();
    return args.Length == 0 ? 2 : 0;
}

try
{
    return args[0] switch
    {
        "--self-test" => await SelfTestAsync(),
        "--check-dockerfile" => CheckDockerfileCommand(args[1..]),
        "--verify-pins" => await VerifyPinsAsync(),
        "--image" => await ImageCommandAsync(args[1..], rehearse: false),
        "--rehearse" => await ImageCommandAsync(args[1..], rehearse: true),
        _ => Unknown(args[0])
    };
}
catch (Exception ex) when (ex is InvalidOperationException or InvalidDataException or IOException
    or UnauthorizedAccessException or HttpRequestException or TaskCanceledException or TimeoutException)
{
    Console.Error.WriteLine($"Image test: FAIL {ex.Message}");
    return 1;
}

static int Unknown(string argument)
{
    Console.Error.WriteLine($"Unknown argument: {argument}");
    Usage();
    return 2;
}

static void Usage()
{
    Console.WriteLine("""
        Usage:
          dotnet run --file tests/native/image.cs -c Release -- --self-test
          dotnet run --file tests/native/image.cs -c Release -- --check-dockerfile [Dockerfile]
          dotnet run --file tests/native/image.cs -c Release -- --verify-pins
          dotnet run --file tests/native/image.cs -c Release -- --image IMAGE [--no-smoke]
          dotnet run --file tests/native/image.cs -c Release -- --rehearse PUBLISH_DIR [--no-smoke]

        --self-test        Validate the repository Dockerfile policy and verifier helpers offline.
        --check-dockerfile Validate Dockerfile pins, stages, labels, user, ports and payload choices.
        --verify-pins      Resolve each pinned FROM reference and require linux/amd64 and linux/arm64.
        --image            Inspect an existing native image, then run container smoke checks unless --no-smoke.
        --rehearse         Build a disposable image from an existing native publish directory using
                           the pinned runtime base (no Native AOT compilation), verify and smoke it.
        """);
}

static async Task<int> SelfTestAsync()
{
    var root = RepoRoot();
    var text = CheckDockerfile(root, verifyPins: false);
    ExpectFailure("unpinned FROM", () => ValidateDockerfileText(
        text.Replace("@sha256:d50f6bd1a60bcc7a16eb0ea542e5663a7ddba5308a35f106c53e5c4465873831", ""),
        ReadVersion(root)));
    ExpectFailure("debug COPY", () => ValidateDockerfileText(
        text.Replace("ENTRYPOINT [\"/app/ServiceBusLite.Native\"]", "COPY ServiceBusLite.Native.dbg /app/\nENTRYPOINT [\"/app/ServiceBusLite.Native\"]"),
        ReadVersion(root)));
    ExpectFailure("managed entrypoint", () => ValidateDockerfileText(
        text.Replace("ENTRYPOINT [\"/app/ServiceBusLite.Native\"]", "ENTRYPOINT [\"dotnet\", \"ServiceBusLite.dll\"]"),
        ReadVersion(root)));
    if (!IsForbiddenPayload("app/ServiceBusLite.Native.dbg") || !IsForbiddenPayload("app/foo.dll") ||
        IsForbiddenPayload("app/ServiceBusLite.Native") || IsForbiddenPayload("usr/lib/x86_64-linux-gnu/libc.so.6"))
    {
        throw new InvalidOperationException("Forbidden payload classifier failed its self-test.");
    }
    var elf = new byte[20];
    elf[0] = 0x7f; elf[1] = (byte)'E'; elf[2] = (byte)'L'; elf[3] = (byte)'F';
    elf[4] = 2; elf[5] = 1; elf[16] = 3;
    elf[18] = 0x3e;
    Require(ElfArchitecture(elf) == "amd64", "ELF self-test architecture mismatch.");
    Console.WriteLine("PASS image verifier self-test");
    await Task.CompletedTask;
    return 0;
}

static int CheckDockerfileCommand(string[] arguments)
{
    if (arguments.Length > 1)
    {
        throw new InvalidOperationException("Usage: --check-dockerfile [Dockerfile]");
    }
    var path = arguments.Length == 1 ? Path.GetFullPath(arguments[0]) : Path.Combine(RepoRoot(), "Dockerfile");
    if (!File.Exists(path))
    {
        throw new FileNotFoundException("Dockerfile not found.", path);
    }
    var root = RepoRoot();
    var instructions = ValidateDockerfileText(File.ReadAllText(path), ReadVersion(root));
    ValidateDockerIgnore(root);
    var runtime = RuntimeStage(instructions);
    Console.WriteLine($"PASS Dockerfile policy: {runtime.ImageName}@{runtime.Digest} user={runtime.User} ports={string.Join(',', runtime.Ports)}");
    return 0;
}

static async Task<int> VerifyPinsAsync()
{
    var root = RepoRoot();
    var instructions = ValidateDockerfileText(File.ReadAllText(Path.Combine(root, "Dockerfile")), ReadVersion(root));
    foreach (var from in instructions.Where(IsFrom).Select(ParseFrom))
    {
        var reference = $"{from.ImageName}@{from.Digest}";
        var result = await Docker(["buildx", "imagetools", "inspect", reference], timeout: TimeSpan.FromSeconds(90));
        var digest = Regex.Match(result.StdOut, @"(?m)^Digest:\s+(sha256:[0-9a-f]{64})\s*$").Groups[1].Value;
        if (digest != from.Digest)
        {
            throw new InvalidDataException($"Resolved digest {digest} does not match pinned {from.Digest} for {reference}.");
        }
        var platforms = Regex.Matches(result.StdOut, @"(?m)^\s*Platform:\s+(\S+)")
            .Select(match => match.Groups[1].Value).ToHashSet(StringComparer.Ordinal);
        foreach (var required in new[] { "linux/amd64", "linux/arm64" })
        {
            if (!platforms.Contains(required))
            {
                throw new InvalidDataException($"Pinned image {reference} does not publish {required}.");
            }
        }
        Console.WriteLine($"PASS pin {from.ImageName}@{from.Digest} platforms=linux/amd64,linux/arm64");
    }
    return 0;
}

static async Task<int> ImageCommandAsync(string[] arguments, bool rehearse)
{
    var noSmoke = arguments.Contains("--no-smoke", StringComparer.Ordinal);
    var positional = arguments.Where(argument => argument != "--no-smoke").ToArray();
    if (positional.Length != 1 || positional[0].StartsWith('-'))
    {
        throw new InvalidOperationException(rehearse
            ? "Usage: --rehearse PUBLISH_DIR [--no-smoke]"
            : "Usage: --image IMAGE [--no-smoke]");
    }
    var root = RepoRoot();
    var instructions = ValidateDockerfileText(File.ReadAllText(Path.Combine(root, "Dockerfile")), ReadVersion(root));
    ValidateDockerIgnore(root);

    string? builtImage = null;
    string? temporaryDirectory = null;
    string? smokeDirectory = null;
    try
    {
        string image;
        if (rehearse)
        {
            temporaryDirectory = Directory.CreateTempSubdirectory("sbl-image-").FullName;
            var runtime = RuntimeStage(instructions);
            var reference = $"{runtime.ImageName}@{runtime.Digest}";
            var localBase = await Docker(["image", "inspect", reference], check: false);
            if (localBase.ExitCode != 0)
            {
                throw new InvalidOperationException($"Pinned runtime base is not cached locally: {reference}. Pull it before rehearsing.");
            }
            image = $"servicebus-lite-native-test-{Guid.NewGuid():N}:local";
            await BuildRehearsalImageAsync(root, Path.GetFullPath(positional[0]), temporaryDirectory, image, runtime);
            builtImage = image;
            Console.WriteLine($"Rehearsal image: {image} (base={reference}, no Native AOT compilation)");
        }
        else
        {
            image = positional[0];
        }

        var metadata = await InspectAndVerifyImageAsync(image, root);
        Console.WriteLine($"PASS image layout: platform={metadata.Os}/{metadata.Architecture} size={metadata.SizeBytes} bytes " +
            $"app_runtime={metadata.RuntimeBytes} bytes app_debug={metadata.DebugBytes} bytes");
        if (!noSmoke)
        {
            smokeDirectory = temporaryDirectory ?? Directory.CreateTempSubdirectory("sbl-image-smoke-").FullName;
            await SmokeAsync(image, root, smokeDirectory);
        }
        Console.WriteLine($"PASS native image verification: {image}");
        return 0;
    }
    finally
    {
        if (builtImage is not null)
        {
            await Docker(["image", "rm", "-f", builtImage], check: false);
        }
        if (temporaryDirectory is not null && Directory.Exists(temporaryDirectory))
        {
            Directory.Delete(temporaryDirectory, recursive: true);
        }
        if (smokeDirectory is not null && smokeDirectory != temporaryDirectory && Directory.Exists(smokeDirectory))
        {
            Directory.Delete(smokeDirectory, recursive: true);
        }
    }
}

static async Task BuildRehearsalImageAsync(
    string root,
    string publishDirectory,
    string temporaryDirectory,
    string tag,
    Stage runtime)
{
    if (!Directory.Exists(publishDirectory) || new DirectoryInfo(publishDirectory).LinkTarget is not null)
    {
        throw new InvalidDataException($"Expected a published native directory: {publishDirectory}");
    }
    var executable = Path.Combine(publishDirectory, "ServiceBusLite.Native");
    var sqlite = Path.Combine(publishDirectory, "libe_sqlite3.so");
    Require(File.Exists(executable) && new FileInfo(executable).Length > 0, "Published native executable is missing.");
    Require(File.Exists(sqlite) && new FileInfo(sqlite).Length > 0, "Published libe_sqlite3.so is missing.");
    var managed = Directory.EnumerateFiles(publishDirectory, "*", SearchOption.AllDirectories)
        .Where(path => path.EndsWith(".dll", StringComparison.OrdinalIgnoreCase) ||
            path.EndsWith(".runtimeconfig.json", StringComparison.OrdinalIgnoreCase) ||
            path.EndsWith(".deps.json", StringComparison.OrdinalIgnoreCase))
        .FirstOrDefault();
    if (managed is not null)
    {
        throw new InvalidDataException($"Published output contains managed runtime files: {Path.GetRelativePath(publishDirectory, managed)}");
    }
    Require(ElfArchitecture(File.ReadAllBytes(executable).AsSpan(0, 20).ToArray()) == HostArchitecture(),
        "Published native executable does not match the host architecture.");
    Require(ElfArchitecture(File.ReadAllBytes(sqlite).AsSpan(0, 20).ToArray()) == HostArchitecture(),
        "Published libe_sqlite3.so does not match the host architecture.");

    var context = Path.Combine(temporaryDirectory, "context");
    Directory.CreateDirectory(context);
    Directory.CreateDirectory(Path.Combine(context, "data"));
    File.Copy(executable, Path.Combine(context, "ServiceBusLite.Native"));
    File.Copy(sqlite, Path.Combine(context, "libe_sqlite3.so"));
    File.Copy(Path.Combine(root, "LICENSE"), Path.Combine(context, "LICENSE"));
    File.Copy(Path.Combine(root, "THIRD-PARTY-NOTICES.md"), Path.Combine(context, "THIRD-PARTY-NOTICES.md"));
    var labels = string.Join(" \\\n      ", ExpectedLabels(root).Select(pair => $"{pair.Key}=\"{pair.Value}\""));
    var dockerfile = $"""
        FROM {runtime.ImageName}@{runtime.Digest} AS runtime
        LABEL {labels}
        USER root
        WORKDIR /app
        COPY --chmod=0755 ServiceBusLite.Native libe_sqlite3.so ./
        COPY --chmod=0644 LICENSE THIRD-PARTY-NOTICES.md ./
        COPY --chown=1654:1654 data/ /data/
        USER 1654
        EXPOSE 5672 5300
        ENTRYPOINT ["/app/ServiceBusLite.Native"]
        """;
    File.WriteAllText(Path.Combine(context, "Dockerfile"), dockerfile + "\n");
    var excludedDebug = Directory.EnumerateFiles(publishDirectory)
        .Where(path => path.EndsWith(".dbg", StringComparison.OrdinalIgnoreCase) ||
            path.EndsWith(".pdb", StringComparison.OrdinalIgnoreCase))
        .ToArray();
    if (excludedDebug.Length > 0)
    {
        Console.WriteLine($"Rehearsal excludes {excludedDebug.Length} debug/symbol file(s) from {publishDirectory}.");
    }
    await Docker(["build", "--pull=false", "--quiet", "-t", tag, context], timeout: TimeSpan.FromMinutes(3));
}

static async Task<ImageResult> InspectAndVerifyImageAsync(string image, string root)
{
    var inspect = await Docker(["image", "inspect", image]);
    using var document = JsonDocument.Parse(inspect.StdOut);
    var entry = document.RootElement[0];
    var config = entry.GetProperty("Config");
    var os = entry.GetProperty("Os").GetString() ?? "";
    var architecture = entry.GetProperty("Architecture").GetString() ?? "";
    var sizeBytes = entry.GetProperty("Size").GetInt64();
    Require(os == "linux", $"Expected a Linux image, found {os}.");
    Require(architecture == HostArchitecture(), $"Image architecture {architecture} differs from host {HostArchitecture()}.");
    var user = GetString(config, "User");
    Require(user is "1654" or "1654:1654", $"Image runs as unexpected user '{user}'.");
    Require(GetString(config, "WorkingDir").TrimEnd('/') == "/app", "Image WORKDIR must be /app.");
    var entrypoint = GetStringArray(config, "Entrypoint");
    Require(entrypoint.Length == 1 && entrypoint[0] == "/app/ServiceBusLite.Native",
        $"Image entrypoint must be /app/ServiceBusLite.Native, found [{string.Join(", ", entrypoint)}].");
    var ports = GetObjectKeys(config, "ExposedPorts");
    Require(ports.SetEquals(["5300/tcp", "5672/tcp"]), $"Image exposed ports are [{string.Join(", ", ports)}].");
    var env = GetStringArray(config, "Env");
    Require(!env.Any(item => item.Equals("DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=true", StringComparison.OrdinalIgnoreCase)),
        "Image must keep globalization enabled with ICU data.");
    var labels = GetStringMap(config, "Labels");
    foreach (var pair in ExpectedLabels(root))
    {
        Require(labels.TryGetValue(pair.Key, out var actual) && actual == pair.Value,
            $"Image label {pair.Key} is missing or incorrect.");
    }

    var sandbox = Directory.CreateTempSubdirectory("sbl-image-export-").FullName;
    try
    {
        var inventory = await ExportAndInspectAsync(image, root, architecture, sandbox);
        return new ImageResult(os, architecture, sizeBytes, inventory.RuntimeBytes, inventory.DebugBytes);
    }
    finally
    {
        if (Directory.Exists(sandbox))
        {
            Directory.Delete(sandbox, recursive: true);
        }
    }
}

static async Task<Inventory> ExportAndInspectAsync(string image, string root, string architecture, string sandbox)
{
    var container = "sbl-image-export-" + Guid.NewGuid().ToString("N")[..12];
    var tar = Path.Combine(sandbox, "image.tar");
    await Docker(["create", "--name", container, image]);
    try
    {
        await Docker(["export", "--output", tar, container], timeout: TimeSpan.FromMinutes(2));
    }
    finally
    {
        await Docker(["rm", "-f", container], check: false);
    }

    var entries = new Dictionary<string, ImageEntry>(StringComparer.Ordinal);
    using (var stream = File.OpenRead(tar))
    using (var reader = new TarReader(stream, leaveOpen: false))
    {
        TarEntry? item;
        while ((item = reader.GetNextEntry()) is not null)
        {
            var normalized = NormalizePath(item.Name);
            if (normalized.Length == 0)
            {
                continue;
            }
            Require(!entries.ContainsKey(normalized), $"Duplicate archive entry: {normalized}");
            if (IsForbiddenPayload(normalized))
            {
                throw new InvalidDataException($"Image contains managed or debug payload: {normalized}");
            }
            const int MaxSymbolicRead = 200_000_000;
            byte[]? content = null;
            if (WantsContent(normalized) && item.DataStream is not null)
            {
                if (item.Length > MaxSymbolicRead)
                {
                    throw new InvalidDataException($"Unexpectedly large image file: {normalized}");
                }
                using var buffer = new MemoryStream((int)Math.Min(item.Length, int.MaxValue));
                item.DataStream.CopyTo(buffer);
                content = buffer.ToArray();
            }
            entries[normalized] = new ImageEntry(
                normalized, item.EntryType, item.Mode, item.Uid, item.Gid, item.Length, item.LinkName, content);
        }
    }

    var appDirectory = RequireEntry(entries, "app");
    Require(appDirectory.Type == TarEntryType.Directory, "Image is missing /app directory.");
    Require(appDirectory.Uid == 0 && (appDirectory.Mode & UnixFileMode.OtherWrite) == 0,
        "/app must be root-owned and not writable by the runtime user.");
    var expectedApp = new HashSet<string>(StringComparer.Ordinal)
    {
        "app/ServiceBusLite.Native",
        "app/libe_sqlite3.so",
        "app/LICENSE",
        "app/THIRD-PARTY-NOTICES.md",
    };
    var actualApp = entries.Keys.Where(path => path.StartsWith("app/", StringComparison.Ordinal)).ToHashSet(StringComparer.Ordinal);
    Require(actualApp.SetEquals(expectedApp),
        $"/app payload differs: actual=[{string.Join(", ", actualApp.Order())}].");
    var native = RequireEntry(entries, "app/ServiceBusLite.Native");
    var sqlite = RequireEntry(entries, "app/libe_sqlite3.so");
    foreach (var file in new[] { native, sqlite })
    {
        Require(IsRegular(file) && file.Uid == 0 && (file.Mode & UnixFileMode.OtherWrite) == 0,
            $"{file.Path} must be a root-owned read-only regular file.");
    }
    Require(native.Content is not null && NativeElfCheck(native.Content, architecture, executable: true),
        "ServiceBusLite.Native is not a matching native executable ELF.");
    Require(sqlite.Content is not null && NativeElfCheck(sqlite.Content, architecture, executable: false),
        "libe_sqlite3.so is not a matching shared-object ELF.");
    Require(File.ReadAllBytes(Path.Combine(root, "LICENSE")).AsSpan()
        .SequenceEqual(RequireEntry(entries, "app/LICENSE").Content ?? []),
        "Image LICENSE differs from repository LICENSE.");
    Require(File.ReadAllBytes(Path.Combine(root, "THIRD-PARTY-NOTICES.md")).AsSpan()
        .SequenceEqual(RequireEntry(entries, "app/THIRD-PARTY-NOTICES.md").Content ?? []),
        "Image THIRD-PARTY-NOTICES.md differs from repository notices.");
    foreach (var notice in new[] { "app/LICENSE", "app/THIRD-PARTY-NOTICES.md" })
    {
        var file = RequireEntry(entries, notice);
        Require(IsRegular(file) && (file.Mode & UnixFileMode.OtherRead) != 0,
            $"{notice} must be world-readable.");
    }

    var dataDirectory = RequireEntry(entries, "data");
    Require(dataDirectory.Type == TarEntryType.Directory, "Image is missing /data directory.");
    Require(dataDirectory.Uid == 1654 && dataDirectory.Gid == 1654 &&
        (dataDirectory.Mode & UnixFileMode.UserWrite) != 0,
        "/data must be writable by UID 1654.");

    var caCertificates = RequireEntry(entries, "etc/ssl/certs/ca-certificates.crt");
    Require(IsRegular(caCertificates) && caCertificates.Length > 10_000 &&
        caCertificates.Content is not null &&
        Encoding.ASCII.GetString(caCertificates.Content).Contains("BEGIN CERTIFICATE", StringComparison.Ordinal),
        "CA certificate bundle is missing or empty.");
    Require(entries.TryGetValue("etc/passwd", out var passwd) && passwd.Content is not null &&
        Encoding.UTF8.GetString(passwd.Content).Contains("app:x:1654:1654:", StringComparison.Ordinal),
        "Runtime app user 1654 is missing from /etc/passwd.");

    var files = entries.Values.Where(IsRegular).ToArray();
    Require(files.Any(file => file.Path.StartsWith("usr/lib/", StringComparison.Ordinal) &&
        Path.GetFileName(file.Path).StartsWith("libicuuc.so.", StringComparison.Ordinal) && file.Length > 1_000_000),
        "ICU runtime library is missing.");
    Require(files.Any(file => file.Path.StartsWith("usr/lib/", StringComparison.Ordinal) &&
        Path.GetFileName(file.Path).StartsWith("libicudata.so.", StringComparison.Ordinal) && file.Length > 10_000_000),
        "ICU data library is missing.");
    Require(files.Any(file => file.Path.StartsWith("usr/lib/", StringComparison.Ordinal) &&
        Path.GetFileName(file.Path) == "libssl.so.3" && file.Length > 100_000),
        "OpenSSL libssl.so.3 is missing.");
    Require(files.Any(file => file.Path.StartsWith("usr/lib/", StringComparison.Ordinal) &&
        Path.GetFileName(file.Path) == "libcrypto.so.3" && file.Length > 1_000_000),
        "OpenSSL libcrypto.so.3 is missing.");
    Require(files.Any(file => file.Path.StartsWith("usr/lib/", StringComparison.Ordinal) &&
        Path.GetFileName(file.Path) == "libz.so.1.3.1"), "zlib runtime library is missing.");
    Require(files.Any(file => file.Path.EndsWith("/libc.so.6", StringComparison.Ordinal) && file.Length > 1_000_000),
        "glibc runtime is missing.");
    Require(entries.Keys.Any(path => path is "usr/share/zoneinfo/UTC" or "usr/share/zoneinfo/Etc/UTC") &&
        files.Any(file => file.Path == "usr/share/zoneinfo/Europe/London" && file.Length > 0),
        "IANA time-zone data is missing.");
    foreach (var shell in new[] { "bin/sh", "usr/bin/sh", "bin/bash", "usr/bin/bash", "usr/bin/apt", "usr/bin/apt-get", "usr/bin/dpkg" })
    {
        Require(!entries.ContainsKey(shell), $"Minimal runtime must not contain {shell}.");
    }

    var runtimeBytes = native.Length + sqlite.Length;
    var debugBytes = entries.Values.Where(entry => !IsRegular(entry) ? false : IsDebugPath(entry.Path)).Sum(entry => entry.Length);
    return new Inventory(runtimeBytes, debugBytes, entries.Count);
}

static async Task SmokeAsync(string image, string root, string sandbox)
{
    Directory.CreateDirectory(sandbox);
    var token = Guid.NewGuid().ToString("N")[..12];
    var volume = $"sbl-image-{token}";
    var config = Path.Combine(sandbox, "Config.json");
    File.Copy(Path.Combine(root, "samples", "Config.json"), config);
    File.SetUnixFileMode(config, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.GroupRead | UnixFileMode.OtherRead);
    var containers = new List<string>();
    var volumes = new List<string> { volume };
    try
    {
        await Docker(["volume", "create", volume]);
        var first = $"sbl-image-{token}-a";
        containers.Add(first);
        await CreateAndStartAsync(image, first, [
            "-e", "SERVICEBUSLITE_CONTAINER_BIND=true",
            "-e", "SERVICEBUSLITE_METADATA_PATH=/data/broker.db",
            "-e", "SERVICEBUSLITE_CONFIG_PATH=/app/Config.json",
            "-e", "SERVICEBUSLITE_ADMIN_ALIAS=messaging",
            "-e", "LANG=tr_TR.UTF-8",
            "-v", $"{config}:/app/Config.json:ro",
            "-v", $"{volume}:/data",
        ]);
        var admin = await WaitReadyAsync(first, scheme: "http");
        using (var http = new HttpClient { BaseAddress = new Uri($"http://{admin}/"), Timeout = TimeSpan.FromSeconds(10) })
        {
            var orders = await GetAsync(http, "orders");
            Require(orders.Contains("<MaxDeliveryCount>3</MaxDeliveryCount>", StringComparison.Ordinal),
                "Config.json was not applied to the orders queue.");
            var explorer = await http.GetAsync("$explorer/");
            Require(explorer.StatusCode == System.Net.HttpStatusCode.NotFound,
                "Headless native image must not expose Explorer.");
            using var queue = new StringContent(
                """<entry xmlns="http://www.w3.org/2005/Atom"><content><QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/></content></entry>""",
                Encoding.UTF8, "application/xml");
            using var put = await http.PutAsync("persisted", queue);
            put.EnsureSuccessStatusCode();
        }
        await VerifyRuntimeUserAsync(first);
        var brokerDb = Path.Combine(sandbox, "broker.db");
        await Docker(["cp", $"{first}:/data/broker.db", brokerDb]);
        var header = File.ReadAllBytes(brokerDb).AsSpan(0, Math.Min(16, (int)new FileInfo(brokerDb).Length));
        Require(header.SequenceEqual("SQLite format 3\0"u8), "Container did not create a SQLite database in /data.");
        await StopAndCheckAsync(first);
        await Docker(["rm", "-f", first], check: false);
        containers.Remove(first);

        var second = $"sbl-image-{token}-b";
        containers.Add(second);
        await CreateAndStartAsync(image, second, [
            "-e", "SERVICEBUSLITE_CONTAINER_BIND=true",
            "-e", "SERVICEBUSLITE_METADATA_PATH=/data/broker.db",
            "-e", "SERVICEBUSLITE_CONFIG_PATH=/app/Config.json",
            "-v", $"{config}:/app/Config.json:ro",
            "-v", $"{volume}:/data",
        ]);
        admin = await WaitReadyAsync(second, scheme: "http");
        using (var http = new HttpClient { BaseAddress = new Uri($"http://{admin}/"), Timeout = TimeSpan.FromSeconds(10) })
        {
            var persisted = await GetAsync(http, "persisted");
            Require(persisted.Contains("<title>persisted</title>", StringComparison.Ordinal),
                "SQLite queue metadata did not survive container replacement.");
        }
        await StopAndCheckAsync(second);
        await Docker(["rm", "-f", second], check: false);
        containers.Remove(second);

        var memory = $"sbl-image-{token}-m";
        containers.Add(memory);
        await CreateAndStartAsync(image, memory, ["-e", "SERVICEBUSLITE_CONTAINER_BIND=true"]);
        await WaitReadyAsync(memory, scheme: "http");
        await StopAndCheckAsync(memory);
        await Docker(["rm", "-f", memory], check: false);
        containers.Remove(memory);

        await TlsSmokeAsync(image, sandbox, token, containers);

        var readOnlyVolume = $"{volume}-ro";
        volumes.Add(readOnlyVolume);
        await Docker(["volume", "create", readOnlyVolume]);
        var readOnly = await Docker(["run", "--rm", "--pull=never", "--network", "none", "--read-only", "--tmpfs", "/tmp",
            "-v", $"{readOnlyVolume}:/data:ro", "-e", "SERVICEBUSLITE_CONTAINER_BIND=true",
            "-e", "SERVICEBUSLITE_METADATA_PATH=/data/broker.db", image], check: false, timeout: TimeSpan.FromSeconds(30));
        Require(readOnly.ExitCode != 0 &&
            (readOnly.StdOut + readOnly.StdErr).Contains("SQLite error", StringComparison.OrdinalIgnoreCase),
            "Read-only /data must fail SQLite startup.");

        var ui = await Docker(["run", "--rm", "--pull=never", "--network", "none", "--read-only", "--tmpfs", "/tmp",
            "-e", "SERVICEBUSLITE_CONTAINER_BIND=true", "-e", "SERVICEBUSLITE_UI_ENABLED=true", image],
            check: false, timeout: TimeSpan.FromSeconds(30));
        Require(ui.ExitCode != 0 && (ui.StdOut + ui.StdErr).Contains("Run Explorer separately", StringComparison.Ordinal),
            "Headless native image must reject in-process Explorer.");
        Console.WriteLine("PASS container smoke: config, SQLite persistence, non-root, memory mode, TLS, signals, read-only data and headless rejection");
    }
    finally
    {
        foreach (var container in containers)
        {
            await Docker(["rm", "-f", container], check: false);
        }
        foreach (var name in volumes)
        {
            await Docker(["volume", "rm", "-f", name], check: false);
        }
    }
}

static async Task TlsSmokeAsync(string image, string sandbox, string token, List<string> containers)
{
    using var rsa = RSA.Create(2048);
    var request = new CertificateRequest("CN=localhost", rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
    var names = new SubjectAlternativeNameBuilder();
    names.AddDnsName("localhost");
    names.AddIpAddress(System.Net.IPAddress.Loopback);
    request.CertificateExtensions.Add(names.Build());
    using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
    var pem = Path.Combine(sandbox, "tls.pem");
    File.WriteAllText(pem, certificate.ExportCertificatePem() + "\n" + rsa.ExportPkcs8PrivateKeyPem());
    File.SetUnixFileMode(pem, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.GroupRead | UnixFileMode.OtherRead);
    var container = $"sbl-image-{token}-tls";
    containers.Add(container);
    await CreateAndStartAsync(image, container, [
        "-e", "SERVICEBUSLITE_CONTAINER_BIND=true",
        "-e", "SERVICEBUSLITE_TLS_CERT_PATH=/etc/tls.pem",
        "-e", "SERVICEBUSLITE_ADMIN_HTTPS_PEM=/etc/tls.pem",
        "-v", $"{pem}:/etc/tls.pem:ro",
    ]);
    var admin = await WaitReadyAsync(container, scheme: "https");
    using var handler = new HttpClientHandler { ServerCertificateCustomValidationCallback = (_, _, _, _) => true };
    using var http = new HttpClient(handler) { BaseAddress = new Uri($"https://{admin}/"), Timeout = TimeSpan.FromSeconds(10) };
    Require(await GetAsync(http, "health") == """{"ready":true}""", "HTTPS readiness response was not {\"ready\":true}.");
    await StopAndCheckAsync(container);
    await Docker(["rm", "-f", container], check: false);
    containers.Remove(container);
}

static async Task CreateAndStartAsync(string image, string name, string[] options)
{
    string[] arguments =
    [
        "create", "--pull=never", "--name", name, "--read-only", "--tmpfs", "/tmp", "--ulimit", "core=0",
        "-p", "127.0.0.1::5672", "-p", "127.0.0.1::5300",
        .. options, image,
    ];
    await Docker(arguments);
    await Docker(["start", name]);
}

static async Task<string> WaitReadyAsync(string container, string scheme)
{
    var admin = (await Docker(["port", container, "5300"])).StdOut
        .Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).FirstOrDefault();
    if (string.IsNullOrEmpty(admin))
    {
        throw new InvalidOperationException($"Container {container} did not publish administration port 5300.");
    }
    using var handler = new HttpClientHandler { ServerCertificateCustomValidationCallback = (_, _, _, _) => true };
    using var http = new HttpClient(handler) { BaseAddress = new Uri($"{scheme}://{admin}/"), Timeout = TimeSpan.FromSeconds(2) };
    var watch = Stopwatch.StartNew();
    while (watch.Elapsed < TimeSpan.FromSeconds(25))
    {
        var running = await Docker(["inspect", "-f", "{{.State.Running}}", container], check: false);
        if (running.StdOut.Trim() != "true")
        {
            var logs = await Docker(["logs", container], check: false);
            throw new InvalidOperationException($"Container exited before readiness: {Truncate(logs.StdOut + logs.StdErr)}");
        }
        try
        {
            using var response = await http.GetAsync("health");
            if (response.StatusCode == System.Net.HttpStatusCode.OK &&
                await response.Content.ReadAsStringAsync() == """{"ready":true}""")
            {
                return admin;
            }
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
        {
        }
        await Task.Delay(100);
    }
    throw new TimeoutException($"Timed out waiting for {container} readiness.");
}

static async Task<string> GetAsync(HttpClient http, string path)
{
    using var response = await http.GetAsync(path);
    response.EnsureSuccessStatusCode();
    return await response.Content.ReadAsStringAsync();
}

static async Task VerifyRuntimeUserAsync(string container)
{
    var pid = (await Docker(["inspect", "-f", "{{.State.Pid}}", container])).StdOut.Trim();
    var status = $"/proc/{pid}/status";
    if (!File.Exists(status))
    {
        return;
    }
    var lines = File.ReadAllLines(status);
    foreach (var prefix in new[] { "Uid:", "Gid:" })
    {
        var line = lines.FirstOrDefault(item => item.StartsWith(prefix, StringComparison.Ordinal));
        var value = line?.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries).Skip(1).FirstOrDefault();
        Require(value == "1654", $"Container process {prefix} is {value ?? "unknown"}, expected 1654.");
    }
}

static async Task StopAndCheckAsync(string container)
{
    await Docker(["stop", "-t", "10", container], timeout: TimeSpan.FromSeconds(20));
    var exitCode = (await Docker(["inspect", "-f", "{{.State.ExitCode}}", container])).StdOut.Trim();
    if (exitCode != "0")
    {
        var logs = await Docker(["logs", container], check: false);
        throw new InvalidOperationException($"Container did not exit cleanly after SIGTERM (exit {exitCode}): {Truncate(logs.StdOut + logs.StdErr)}");
    }
}

static string CheckDockerfile(string root, bool verifyPins)
{
    var text = File.ReadAllText(Path.Combine(root, "Dockerfile"));
    ValidateDockerfileText(text, ReadVersion(root));
    ValidateDockerIgnore(root);
    _ = verifyPins;
    return text;
}

static List<string> ValidateDockerfileText(string text, string version)
{
    var instructions = ParseInstructions(text);
    var froms = instructions.Where(IsFrom).Select(ParseFrom).ToArray();
    Require(froms.Length == 2 && froms.Any(stage => stage.StageName == "build") && froms[^1].StageName == "runtime",
        "Dockerfile must contain build and runtime stages.");
    foreach (var stage in froms)
    {
        Require(stage.Digest.Length == 71 && stage.Digest.StartsWith("sha256:", StringComparison.Ordinal) &&
            Regex.IsMatch(stage.Digest, "^sha256:[0-9a-f]{64}$"),
            $"FROM is not pinned to a full digest: {stage.Reference}");
        Require(!stage.ImageName.EndsWith(":latest", StringComparison.Ordinal), "Do not use latest tags in FROM.");
    }
    var build = froms.Single(stage => stage.StageName == "build");
    Require(build.ImageName == "mcr.microsoft.com/dotnet/sdk:11.0.101",
        $"Build stage must use the pinned .NET 11.0.101 SDK, found {build.ImageName}.");
    Require(build.Platform is "" or "$TARGETPLATFORM",
        "Native AOT build stage must run on the target platform so its toolchain matches the target ELF.");
    var runtime = RuntimeStage(instructions);
    Require(runtime.ImageName.StartsWith("mcr.microsoft.com/dotnet/runtime-deps:11.0.1", StringComparison.Ordinal) &&
        runtime.ImageName.Contains("chiseled-extra", StringComparison.Ordinal),
        $"Runtime stage must use the minimal chiseled-extra runtime-deps image, found {runtime.ImageName}.");
    Require(runtime.User is "1654" or "$APP_UID", $"Runtime stage must run as the non-root app user, found {runtime.User}.");
    Require(runtime.Ports.SetEquals(["5672", "5300"]), $"Runtime stage must expose 5672 and 5300, found [{string.Join(", ", runtime.Ports)}].");
    var runtimeStart = instructions.FindLastIndex(IsFrom);
    var runtimeInstructions = instructions.Skip(runtimeStart + 1).ToArray();
    Require(runtimeInstructions.Any(instruction => instruction.Equals("WORKDIR /app", StringComparison.OrdinalIgnoreCase)),
        "Runtime stage must set WORKDIR /app.");
    Require(runtimeInstructions.Any(instruction =>
        Regex.IsMatch(instruction, "^ENTRYPOINT\\s+\\[\"/app/ServiceBusLite\\.Native\"\\]$", RegexOptions.IgnoreCase)),
        "Runtime stage must enter /app/ServiceBusLite.Native directly.");
    var copies = runtimeInstructions.Where(instruction => instruction.StartsWith("COPY ", StringComparison.OrdinalIgnoreCase)).ToArray();
    Require(copies.Any(copy => copy.Contains("/app/publish/ServiceBusLite.Native", StringComparison.Ordinal) &&
        copy.Contains("/app/publish/libe_sqlite3.so", StringComparison.Ordinal) &&
        copy.Contains("--chmod=0755", StringComparison.Ordinal)),
        "Runtime stage must copy only the native executable and SQLite library with readable permissions.");
    Require(copies.Any(copy => copy.Contains("LICENSE", StringComparison.Ordinal) &&
        copy.Contains("THIRD-PARTY-NOTICES.md", StringComparison.Ordinal) &&
        copy.Contains("--chmod=0644", StringComparison.Ordinal)),
        "Runtime stage must copy LICENSE and THIRD-PARTY-NOTICES.md.");
    Require(copies.Any(copy => copy.Contains("/data/", StringComparison.Ordinal) &&
        copy.Contains("--chown=1654:1654", StringComparison.Ordinal)),
        "Runtime stage must create /data owned by UID 1654.");
    foreach (var copy in copies)
    {
        var sources = copy.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries)
            .Where(token => !token.StartsWith("--", StringComparison.Ordinal))
            .Skip(1).SkipLast(1);
        foreach (var source in sources)
        {
            Require(!IsForbiddenPayload(source), $"Runtime stage copies forbidden payload: {source}");
        }
        Require(!copy.Contains(".dbg", StringComparison.OrdinalIgnoreCase) &&
            !copy.Contains(".pdb", StringComparison.OrdinalIgnoreCase) &&
            !copy.Contains(".dll", StringComparison.OrdinalIgnoreCase),
            $"Runtime stage copies debug or managed payload: {copy}");
    }
    var labels = ParseLabels(runtimeInstructions);
    foreach (var pair in ExpectedLabels(RepoRoot(), version))
    {
        Require(labels.TryGetValue(pair.Key, out var actual) && actual == pair.Value,
            $"Dockerfile label {pair.Key} is missing or incorrect.");
    }
    var buildText = string.Join('\n', instructions.TakeWhile(instruction => !IsFrom(instruction) || !instruction.Contains(" AS runtime", StringComparison.OrdinalIgnoreCase)));
    foreach (var required in new[]
    {
        "clang", "zlib1g-dev", "ServiceBusLite.Native/ServiceBusLite.Native.csproj", "-r \"$rid\"",
        "--self-contained true", "PublishAot=true", "PublishTrimmed=true", "IlcTreatWarningsAsErrors=true",
        "TrimmerSingleWarn=false", "DebugType=None", "amd64) rid=linux-x64", "arm64) rid=linux-arm64",
        "find /app/publish", "-delete", "\"$(find /app/publish -mindepth 1 -maxdepth 1 | wc -l)\" -eq 2"
    })
    {
        Require(buildText.Contains(required, StringComparison.Ordinal), $"Build stage is missing required setting: {required}");
    }
    Require(!buildText.Contains("PublishReadyToRun", StringComparison.Ordinal), "Build stage must not use managed ReadyToRun.");
    return instructions;
}

static void ValidateDockerIgnore(string root)
{
    var path = Path.Combine(root, ".dockerignore");
    Require(File.Exists(path), ".dockerignore is missing.");
    var lines = File.ReadAllLines(path).Select(line => line.Trim()).Where(line => line.Length > 0).ToHashSet(StringComparer.Ordinal);
    foreach (var required in new[] { "**", "!global.json", "!src/", "!src/**", "**/bin", "**/obj", "**/*.dll", "**/*.pdb", "**/*.dbg" })
    {
        Require(lines.Contains(required), $".dockerignore is missing {required}.");
    }
    Require(!lines.Any(line => line.StartsWith("!tests", StringComparison.Ordinal) ||
        line.StartsWith("!docs", StringComparison.Ordinal) || line.StartsWith("!samples", StringComparison.Ordinal) ||
        line.StartsWith("!.git", StringComparison.Ordinal)),
        ".dockerignore must keep tests, docs, samples and git metadata out of the build context.");
}

static List<string> ParseInstructions(string text)
{
    var result = new List<string>();
    var current = new StringBuilder();
    foreach (var raw in text.ReplaceLineEndings("\n").Split('\n'))
    {
        if (current.Length == 0)
        {
            var line = raw.Trim();
            if (line.Length == 0 || line.StartsWith('#'))
            {
                continue;
            }
            if (line.EndsWith('\\'))
            {
                current.Append(line[..^1]).Append(' ');
                continue;
            }
            result.Add(line);
        }
        else
        {
            var line = raw.Trim();
            if (line.StartsWith('#'))
            {
                continue;
            }
            if (line.EndsWith('\\'))
            {
                current.Append(line[..^1]).Append(' ');
                continue;
            }
            current.Append(line);
            result.Add(current.ToString());
            current.Clear();
        }
    }
    if (current.Length > 0)
    {
        result.Add(current.ToString());
    }
    return result;
}

static bool IsFrom(string instruction) => instruction.StartsWith("FROM ", StringComparison.OrdinalIgnoreCase);

static Stage ParseFrom(string instruction)
{
    var match = Regex.Match(instruction,
        "^FROM\\s+(?:--platform=(?<platform>\\S+)\\s+)?(?<image>\\S+)(?:\\s+AS\\s+(?<stage>\\S+))?$",
        RegexOptions.IgnoreCase);
    Require(match.Success, $"Invalid FROM instruction: {instruction}");
    var reference = match.Groups["image"].Value;
    var at = reference.LastIndexOf('@');
    Require(at > 0 && at < reference.Length - 1, $"FROM is not digest-pinned: {reference}");
    var imageName = reference[..at];
    var digest = reference[(at + 1)..];
    var stageName = match.Groups["stage"].Value;
    if (stageName.Length == 0)
    {
        stageName = "default";
    }
    return new Stage(imageName, digest, stageName, match.Groups["platform"].Value);
}

static Stage RuntimeStage(List<string> instructions)
{
    Stage? last = null;
    string? user = null;
    var ports = new HashSet<string>(StringComparer.Ordinal);
    var runtimeStart = instructions.FindLastIndex(IsFrom);
    for (var index = 0; index < instructions.Count; index++)
    {
        if (index < runtimeStart)
        {
            continue;
        }
        var instruction = instructions[index];
        if (IsFrom(instruction))
        {
            last = ParseFrom(instruction);
        }
        else if (instruction.StartsWith("USER ", StringComparison.OrdinalIgnoreCase))
        {
            user = instruction[5..].Trim();
        }
        else if (instruction.StartsWith("EXPOSE ", StringComparison.OrdinalIgnoreCase))
        {
            foreach (var port in instruction[7..].Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries))
            {
                ports.Add(port);
            }
        }
    }
    return (last ?? throw new InvalidDataException("Runtime stage was not found.")) with { User = user ?? "", Ports = ports };
}

static Dictionary<string, string> ParseLabels(IEnumerable<string> instructions)
{
    var labels = new Dictionary<string, string>(StringComparer.Ordinal);
    foreach (var instruction in instructions.Where(item => item.StartsWith("LABEL ", StringComparison.OrdinalIgnoreCase)))
    {
        var body = instruction[6..];
        foreach (Match match in Regex.Matches(body, "(?<key>[A-Za-z0-9_.-]+)=(?:\"(?<value>[^\"]*)\"|(?<bare>\\S+))"))
        {
            labels[match.Groups["key"].Value] = match.Groups["value"].Success ? match.Groups["value"].Value : match.Groups["bare"].Value;
        }
    }
    return labels;
}

static Dictionary<string, string> ExpectedLabels(string root, string? version = null)
{
    version ??= ReadVersion(root);
    return new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["org.opencontainers.image.title"] = "Service Bus Lite",
        ["org.opencontainers.image.description"] = "Local Azure Service Bus emulator for development and testing with synthetic data",
        ["org.opencontainers.image.licenses"] = "Apache-2.0",
        ["org.opencontainers.image.documentation"] = "https://github.com/tombiddulph/servicebus-lite/blob/main/docs/docker.md",
        ["org.opencontainers.image.source"] = "https://github.com/tombiddulph/servicebus-lite",
        ["org.opencontainers.image.version"] = version,
    };
}

static string ReadVersion(string root)
{
    var project = File.ReadAllText(Path.Combine(root, "src", "ServiceBusLite.Tool", "ServiceBusLite.Tool.csproj"));
    var match = Regex.Match(project, "<PackageVersion>(?<version>[^<]+)</PackageVersion>");
    Require(match.Success, "PackageVersion was not found.");
    return match.Groups["version"].Value.Trim();
}

static string RepoRoot()
{
    var directory = new DirectoryInfo(Directory.GetCurrentDirectory());
    while (directory is not null)
    {
        if (File.Exists(Path.Combine(directory.FullName, "Dockerfile")) &&
            File.Exists(Path.Combine(directory.FullName, "src", "ServiceBusLite.Native", "ServiceBusLite.Native.csproj")))
        {
            return directory.FullName;
        }
        directory = directory.Parent;
    }
    throw new InvalidOperationException("Run this test from the repository root.");
}

static string NormalizePath(string path)
{
    path = path.Replace('\\', '/');
    while (path.StartsWith("./", StringComparison.Ordinal))
    {
        path = path[2..];
    }
    path = path.TrimStart('/').TrimEnd('/');
    return path;
}

static bool WantsContent(string path) => path is
    "app/ServiceBusLite.Native" or "app/libe_sqlite3.so" or "app/LICENSE" or "app/THIRD-PARTY-NOTICES.md"
    or "etc/ssl/certs/ca-certificates.crt" or "etc/passwd";

static bool IsRegular(ImageEntry entry) => entry.Type is
    TarEntryType.RegularFile or TarEntryType.V7RegularFile or TarEntryType.ContiguousFile;

static ImageEntry RequireEntry(Dictionary<string, ImageEntry> entries, string path) =>
    entries.TryGetValue(path, out var entry) ? entry : throw new InvalidDataException($"Missing image entry: {path}");

static bool IsDebugPath(string path) =>
    path.EndsWith(".dbg", StringComparison.OrdinalIgnoreCase) ||
    path.EndsWith(".pdb", StringComparison.OrdinalIgnoreCase) ||
    path.EndsWith(".dmp", StringComparison.OrdinalIgnoreCase);

static bool IsForbiddenPayload(string path)
{
    path = NormalizePath(path);
    return path.EndsWith(".dll", StringComparison.OrdinalIgnoreCase) ||
        path.EndsWith(".pdb", StringComparison.OrdinalIgnoreCase) ||
        path.EndsWith(".dbg", StringComparison.OrdinalIgnoreCase) ||
        path.EndsWith(".dmp", StringComparison.OrdinalIgnoreCase) ||
        path.EndsWith(".exe", StringComparison.OrdinalIgnoreCase) ||
        path.EndsWith(".runtimeconfig.json", StringComparison.OrdinalIgnoreCase) ||
        path.EndsWith(".deps.json", StringComparison.OrdinalIgnoreCase);
}

static bool NativeElfCheck(byte[] bytes, string architecture, bool executable)
{
    if (bytes.Length < 20)
    {
        return false;
    }
    var type = (ushort)(bytes[16] | (bytes[17] << 8));
    return ElfArchitecture(bytes) == architecture &&
        (executable ? type is 2 or 3 : type == 3);
}

static string ElfArchitecture(ReadOnlySpan<byte> bytes)
{
    if (bytes.Length < 20 || bytes[0] != 0x7f || bytes[1] != (byte)'E' || bytes[2] != (byte)'L' || bytes[3] != (byte)'F' ||
        bytes[4] != 2 || bytes[5] != 1)
    {
        throw new InvalidDataException("Not a 64-bit little-endian ELF file.");
    }
    var machine = (ushort)(bytes[18] | (bytes[19] << 8));
    return machine switch
    {
        62 => "amd64",
        183 => "arm64",
        _ => $"unknown(0x{machine:x4})"
    };
}

static string HostArchitecture() => RuntimeInformation.OSArchitecture switch
{
    Architecture.X64 => "amd64",
    Architecture.Arm64 => "arm64",
    var other => throw new InvalidOperationException($"Unsupported host architecture: {other}")
};

static string GetString(JsonElement element, string name) =>
    element.TryGetProperty(name, out var property) && property.ValueKind == JsonValueKind.String ? property.GetString() ?? "" : "";

static string[] GetStringArray(JsonElement element, string name) =>
    element.TryGetProperty(name, out var property) && property.ValueKind == JsonValueKind.Array
        ? [.. property.EnumerateArray().Select(item => item.GetString() ?? "")]
        : [];

static HashSet<string> GetObjectKeys(JsonElement element, string name) =>
    element.TryGetProperty(name, out var property) && property.ValueKind == JsonValueKind.Object
        ? property.EnumerateObject().Select(item => item.Name).ToHashSet(StringComparer.Ordinal)
        : [];

static Dictionary<string, string> GetStringMap(JsonElement element, string name)
{
    var result = new Dictionary<string, string>(StringComparer.Ordinal);
    if (element.TryGetProperty(name, out var property) && property.ValueKind == JsonValueKind.Object)
    {
        foreach (var item in property.EnumerateObject())
        {
            result[item.Name] = item.Value.GetString() ?? "";
        }
    }
    return result;
}

static async Task<ProcessResult> Docker(string[] arguments, bool check = true, TimeSpan? timeout = null)
{
    var start = new ProcessStartInfo("docker")
    {
        RedirectStandardOutput = true,
        RedirectStandardError = true,
        UseShellExecute = false
    };
    foreach (var argument in arguments)
    {
        start.ArgumentList.Add(argument);
    }
    using var process = Process.Start(start) ?? throw new InvalidOperationException("Could not start docker.");
    var output = process.StandardOutput.ReadToEndAsync();
    var error = process.StandardError.ReadToEndAsync();
    using var cancellation = new CancellationTokenSource(timeout ?? TimeSpan.FromMinutes(2));
    try
    {
        await process.WaitForExitAsync(cancellation.Token);
    }
    catch (OperationCanceledException)
    {
        process.Kill(entireProcessTree: true);
        await process.WaitForExitAsync();
        throw new TimeoutException($"docker {arguments.FirstOrDefault()} timed out.");
    }
    var stdout = await output;
    var stderr = await error;
    if (check && process.ExitCode != 0)
    {
        throw new InvalidOperationException(
            $"docker {arguments.FirstOrDefault()} failed ({process.ExitCode}): {Truncate((stderr + "\n" + stdout).Trim())}");
    }
    return new ProcessResult(process.ExitCode, stdout, stderr);
}

static string Truncate(string text) => text.Length <= 3000 ? text : text[..3000] + "...";

static void Require(bool condition, string message)
{
    if (!condition)
    {
        throw new InvalidDataException(message);
    }
}

static void ExpectFailure(string name, Action action)
{
    try
    {
        action();
    }
    catch (InvalidDataException)
    {
        return;
    }
    throw new InvalidOperationException($"Expected failure was accepted: {name}");
}

internal sealed record Stage(
    string ImageName,
    string Digest,
    string StageName,
    string Platform)
{
    public string Reference => $"{ImageName}@{Digest}";
    public string User { get; init; } = "";
    public HashSet<string> Ports { get; init; } = [];
}

internal sealed record ImageEntry(
    string Path,
    TarEntryType Type,
    UnixFileMode Mode,
    int Uid,
    int Gid,
    long Length,
    string? LinkName,
    byte[]? Content);

internal sealed record ImageResult(string Os, string Architecture, long SizeBytes, long RuntimeBytes, long DebugBytes);
internal sealed record Inventory(long RuntimeBytes, long DebugBytes, int EntryCount);
internal sealed record ProcessResult(int ExitCode, string StdOut, string StdErr);

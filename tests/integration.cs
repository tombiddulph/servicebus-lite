#:property PublishAot=false
#:package Microsoft.Playwright

using System.Diagnostics;
using System.IO.Compression;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using static System.Environment;

var lane = args.Length == 0 ? GetEnvironmentVariable("LANE") : args.Single();
if (lane is not ("browser" or "oci" or "aspire" or "testcontainers" or "masstransit" or "wolverine" or "frameworks"))
{
    Console.Error.WriteLine(
        "Usage: dotnet run --file tests/integration.cs -c Release -- browser|oci|aspire|testcontainers|masstransit|wolverine|frameworks"
    );
    return 2;
}

var prebuiltValue = GetEnvironmentVariable("SERVICEBUSLITE_CI_INPUTS");
var prebuiltRoot = string.IsNullOrWhiteSpace(prebuiltValue) ? null : Path.GetFullPath(prebuiltValue);
var reuse = prebuiltRoot is not null;
if (reuse && lane is not ("oci" or "aspire" or "testcontainers"))
{
    Console.Error.WriteLine("SERVICEBUSLITE_CI_INPUTS is only supported for the oci, aspire and testcontainers lanes.");
    return 2;
}

const string tool = "ServiceBusLite";
const string hosting = "ServiceBusLite.Aspire.Hosting";
const string testing = "ServiceBusLite.Testing";
const string testcontainers = "ServiceBusLite.Testcontainers";
var ci = GetEnvironmentVariable("GITHUB_ACTIONS") == "true";
var work = Directory.CreateTempSubdirectory("sbl-").FullName;
var build = Path.Combine(work, "build");
var feed = Path.Combine(work, lane == "aspire" ? "obj/feed" : "feed");
var results = Path.Combine(work, "results");
var tag = $"integration-{Guid.NewGuid():N}";
var image = $"servicebus-lite:{tag}";
var stage = "prerequisites";
try
{
    foreach (var key in new[] { "TEMP", "TMP", "TMPDIR" })
    {
        SetEnvironmentVariable(key, work);
    }

    SetEnvironmentVariable("DOTNET_NOLOGO", "1");
    SetEnvironmentVariable("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH", "false");
    var sdk = Run("SDK version", "dotnet", "--version");
    if (ci && sdk != "11.0.101")
    {
        throw new InvalidOperationException("Expected SDK 11.0.101.");
    }

    if (OperatingSystem.IsLinux() && Run("runner UID", "id", "-u") == "0")
    {
        throw new InvalidOperationException("Run integration checks as a non-root user.");
    }

    Report($"{lane}: {GetEnvironmentVariable("GITHUB_SHA")} {RuntimeInformation.RuntimeIdentifier}, SDK {sdk}, .NET {Environment.Version}");
    if (reuse)
    {
        stage = "prebuilt inputs";
        if (!Directory.Exists(Path.Combine(prebuiltRoot!, "managed", "feed")))
        {
            throw new DirectoryNotFoundException("Missing managed/feed in prebuilt candidate inputs.");
        }

        if (lane == "oci" && !Directory.Exists(Path.Combine(prebuiltRoot!, "managed", "explorer")))
        {
            throw new DirectoryNotFoundException("Missing managed/explorer in prebuilt candidate inputs.");
        }

        Report("Using verified prebuilt managed candidate inputs.");
        stage = "prerequisites";
    }

    ArchitectureGuard("--no-docker");
    if (lane is "masstransit" or "wolverine" or "frameworks")
    {
        Report(
            "NServiceBus excluded: pending licence review (see docs/integrations/nservicebus.md)."
        );
        var failed = false;
        foreach (var framework in new[] { "masstransit", "wolverine" })
        {
            if (lane != "frameworks" && lane != framework)
            {
                continue;
            }

            try
            {
                RunFramework($"tests/{framework}/run.sh");
                if (framework == "masstransit")
                {
                    RunFramework("tests/masstransit/orders.sh");
                }
            }
            catch (InvalidOperationException)
            {
                Report($"Failed: {stage}. Run the script locally for full diagnostics.");
                failed = true;
            }
        }
        return failed ? 1 : 0;
    }
    if (lane != "browser")
    {
        Run("Docker daemon", "docker", "info");
    }

    if (lane == "aspire")
    {
        Run("Node.js", "node", "--version");
        Run("npm", "npm", "--version");
    }
    else if (lane is "browser" or "oci")
    {
        stage = "Chromium installation";
        if (Microsoft.Playwright.Program.Main(ci ? ["install", "--with-deps", "--only-shell", "chromium"]
            : ["install", "--only-shell", "chromium"]) != 0)
        {
            throw new InvalidOperationException();
        }
    }
    if (lane == "browser")
    {
        Test("ServiceBusLite.UI.Tests");
        return 0;
    }

    var version = PackageVersion(tool);
    var hostingVersion = PackageVersion(hosting);
    var testingVersion = PackageVersion(testing);
    var testcontainersVersion = PackageVersion(testcontainers);
    stage = "package versions";
    if (!Compatible(version, hostingVersion, testingVersion, testcontainersVersion, version))
    {
        throw new InvalidDataException("Missing or incompatible package version.");
    }

    foreach (var bad in new[] { "", version + ".1" })
    {
        if (Compatible(bad, version, version, version, version) || Compatible(version, bad, version, version, version) ||
            Compatible(version, version, bad, version, version) || Compatible(version, version, version, bad, version) ||
            Compatible(version, version, version, version, bad))
        {
            throw new InvalidOperationException("Accepted a missing or mismatched version.");
        }
    }

    if (lane == "oci")
    {
        Run("build artifact probe", "dotnet", "build", "tests/artifacts/smoke.cs", "-c", "Release", "-p:TreatWarningsAsErrors=true",
            "--artifacts-path", Path.Combine(work, "check"), "-o", Path.Combine(work, "probe"));
        Run("publish broker", "dotnet", "publish", "src/ServiceBusLite.Native/ServiceBusLite.Native.csproj",
            "-c", "Release", "-warnaserror", "--artifacts-path", build, "--disable-build-servers",
            "-p:DebugType=None", "-p:PublishAot=false", "-o", Path.Combine(work, "published"));
        if (reuse)
        {
            StagePackage(tool, version, feed);
            StagePackage(testing, version, feed);
            CopyPrebuiltExplorer();
        }
        else
        {
            Run("publish explorer host", "dotnet", "publish", "src/ServiceBusLite.Explorer.Host/ServiceBusLite.Explorer.Host.csproj",
                "-c", "Release", "-warnaserror", "--artifacts-path", build, "--disable-build-servers",
                "-p:DebugType=None", "-o", Path.Combine(work, "explorer-host"));
            Pack(tool, feed, build);
            Pack(testing, feed, build);
        }

        Inspect(tool, version);
        Inspect(testing, version);
        Run("embedded package consumer", "bash", "tests/embedded/run.sh", feed, version);
        Report("Embedded package consumer: OK");
    }
    else if (lane == "testcontainers")
    {
        if (reuse) { StagePackage(testcontainers, version, feed); }
        else { Pack(testcontainers, feed, build); }
        Inspect(testcontainers, version);
    }
    else
    {
        File.Copy("samples/Aspire/NuGet.Config", Path.Combine(work, "NuGet.Config"));
        if (reuse)
        {
            StagePackage(hosting, version, feed);
            StagePackage(tool, version, Path.Combine(work, "tools"));
            Inspect(hosting, version);
        }
        else
        {
            Pack(hosting, feed, build);
            Inspect(hosting, version);
            Pack(tool, Path.Combine(work, "tools"), Path.Combine(work, "tool-build"));
        }

        // Aspire validates the extracted layout via discovery, even with an explicit install path.
        SetEnvironmentVariable("ASPIRE_LAYOUT_PATH", Path.Combine(work, "aspire"));
        Run("Aspire 17 setup", "dotnet", "tool", "exec", "--yes", "Aspire.Cli@17.0.2", "--", "setup",
            "--install-path", Path.Combine(work, "aspire"));
    }
    Run("build broker image", "docker", "build", "-q", "-t", image, ".");
    try
    {
        var label = Run("image version", "docker", "image", "inspect", "-f",
            """{{index .Config.Labels "org.opencontainers.image.version"}}""", image);
        if (!Compatible(version, hostingVersion, testingVersion, testcontainersVersion, label))
        {
            throw new InvalidDataException("Missing or incompatible OCI version.");
        }

        ArchitectureGuard("--image", image);
        if (lane == "oci")
        {
            var smoke = Run("Docker smoke", "dotnet", "run", "--file", "tests/docker/smoke.cs", "-c", "Release",
                "--artifacts-path", Path.Combine(work, "docker"), "--", image, version);
            if (!smoke.EndsWith("Docker smoke: OK", StringComparison.Ordinal))
            {
                throw new InvalidDataException();
            }

            Report("Docker smoke: OK");
            Artifacts(version);
        }
        else if (lane == "testcontainers")
        {
            SetEnvironmentVariable("SERVICEBUSLITE_TEST_IMAGE", image);
            var config = new XDocument(new XElement("configuration",
                new XElement("packageSources", new XElement("clear"),
                    new XElement("add", new XAttribute("key", "local"), new XAttribute("value", feed)),
                    new XElement("add", new XAttribute("key", "nuget.org"), new XAttribute("value", "https://api.nuget.org/v3/index.json"))),
                new XElement("packageSourceMapping", new XElement("clear"),
                    new XElement("packageSource", new XAttribute("key", "local"), new XElement("package", new XAttribute("pattern", testcontainers))),
                    new XElement("packageSource", new XAttribute("key", "nuget.org"), new XElement("package", new XAttribute("pattern", "*"))))));
            config.Save(Path.Combine(work, "NuGet.Config"));
            Test("testcontainers/ServiceBusLite.Testcontainers.IntegrationTests.csproj", $"-p:TestcontainersPackageVersion={version}",
                $"-p:RestoreConfigFile={work}/NuGet.Config", $"-p:RestorePackagesPath={work}/packages");
            var packed = Run("packed Testcontainers consumer", "bash", "tests/testcontainers/run-packed.sh", feed, version);
            if (!packed.EndsWith("Packed Testcontainers consumer passed.", StringComparison.Ordinal))
            {
                throw new InvalidDataException("Unexpected packed Testcontainers consumer output.");
            }
            Report("Testcontainers smoke: OK");
        }
        else
        {
            SetEnvironmentVariable("ASPIRE_DCP_PATH", Path.Combine(work, "aspire", "bundle", "dcp"));
            SetEnvironmentVariable("ASPIRE_DASHBOARD_PATH", Path.Combine(work, "aspire", "bundle", "dashboard"));
            SetEnvironmentVariable("SERVICEBUSLITE_TEST_IMAGE_TAG", tag);
            SetEnvironmentVariable("SERVICEBUSLITE_TEST_TOOL_FEED", Path.Combine(work, "tools"));
            // The dashboard test uses a local repository name with an implicit latest tag.
            var explorerImage = $"servicebus-lite-explorer-{tag}";
            Run("build bundled Explorer image", "docker", "build", "-q", "-f", "Dockerfile.explorer",
                "--build-arg", $"VERSION={version}", "-t", explorerImage, ".");
            try
            {
                ArchitectureGuard("--image", explorerImage);
                SetEnvironmentVariable("SERVICEBUSLITE_TEST_EXPLORER_IMAGE", explorerImage);
                Test($"{hosting}.Tests", $"-p:HostingPackageVersion={version}",
                    $"-p:RestoreConfigFile={work}/NuGet.Config", $"-p:RestorePackagesPath={work}/packages");
            }
            finally { Run("remove bundled Explorer image", "docker", "image", "rm", explorerImage); }
            Test($"{hosting}.Azure.Tests");
            Test($"{hosting}.InProcess.Tests");
            var exports = Run("Aspire exports smoke", "bash", "tests/aspire-exports/smoke.sh", feed, version);
            if (!exports.EndsWith("Aspire exports and Node connection properties: OK", StringComparison.Ordinal))
            {
                throw new InvalidDataException("Unexpected Aspire exports smoke output.");
            }

            Report("Aspire exports and Node connection properties: OK");
            Report("Aspire smoke: OK");
        }
    }
    finally { Run("remove broker image", "docker", "image", "rm", image); }
    return 0;
}
catch (Exception ex)
{
    Console.Error.WriteLine(ci ? $"::error::{stage} failed ({ex.GetType().Name}). Run tests/integration.cs -- {lane} locally." : ex);
    return 1;
}
finally
{
    for (int retry = 0; ; retry++)
    {
        try { Directory.Delete(work, recursive: true); break; }
        catch (IOException) when (retry < 3) { Thread.Sleep(500 << retry); }
    }
}

string Project(string id) => id == tool
    ? "src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj"
    : $"src/{id}/{id}.csproj";

string PackageVersion(string id) =>
    Run($"{id} version", "dotnet", "msbuild", Project(id), "-getProperty:PackageVersion");

static bool Compatible(string version, string hostingVersion, string testingVersion, string testcontainersVersion, string label) =>
    Regex.IsMatch(version, @"^\d+\.\d+\.\d+(-[A-Za-z0-9.-]+)?\z") &&
    hostingVersion == version && testingVersion == version && testcontainersVersion == version && label == version;

void Pack(string id, string output, string artifacts) =>
    Run($"pack {id}", "dotnet", "pack", Project(id), "-c", "Release", "-warnaserror", "--disable-build-servers",
        "--artifacts-path", artifacts, "-o", output, "-p:DebugType=None", "-p:RestoreSources=https://api.nuget.org/v3/index.json");

void StagePackage(string id, string version, string output)
{
    var previous = stage;
    stage = $"stage {id}";
    var source = Path.Combine(prebuiltRoot!, "managed", "feed", $"{id}.{version}.nupkg");
    if (!File.Exists(source))
    {
        throw new FileNotFoundException($"Missing prebuilt package {id}.{version}.nupkg.", source);
    }

    Directory.CreateDirectory(output);
    File.Copy(source, Path.Combine(output, $"{id}.{version}.nupkg"), overwrite: true);
    stage = previous;
}

void CopyPrebuiltExplorer()
{
    var previous = stage;
    stage = "stage explorer host";
    var source = Path.Combine(prebuiltRoot!, "managed", "explorer");
    string[] required =
    [
        "ServiceBusLite.Explorer.Host.dll",
        "ServiceBusLite.Explorer.Host.runtimeconfig.json",
        "ServiceBusLite.Explorer.Host.deps.json",
        "ServiceBusLite.Explorer.dll",
        "ServiceBusLite.Management.dll",
        Path.Combine("wwwroot", "_framework", "blazor.web.js"),
        Path.Combine("wwwroot", "_framework", "blazor.server.js"),
        Path.Combine("wwwroot", "_content", "ServiceBusLite.Explorer", "json-editor.js"),
    ];
    foreach (var file in required)
    {
        if (!File.Exists(Path.Combine(source, file)))
        {
            throw new InvalidDataException($"Prebuilt Explorer input is missing {file}.");
        }
    }

    var destination = Path.Combine(work, "explorer-host");
    Directory.CreateDirectory(destination);
    foreach (var directory in Directory.EnumerateDirectories(source, "*", SearchOption.AllDirectories))
    {
        Directory.CreateDirectory(Path.Combine(destination, Path.GetRelativePath(source, directory)));
    }

    foreach (var file in Directory.EnumerateFiles(source, "*", SearchOption.AllDirectories))
    {
        var target = Path.Combine(destination, Path.GetRelativePath(source, file));
        File.Copy(file, target, overwrite: true);
        if (!OperatingSystem.IsWindows())
        {
            File.SetUnixFileMode(target, File.GetUnixFileMode(file));
        }
    }

    stage = previous;
}

void Test(string project, params string[] options)
{
    var log = $"{Path.GetFileName(project)}.trx";
    var trx = Path.Combine(results, log);
    if (File.Exists(trx))
    {
        File.Delete(trx);
    }

    XElement[] tests = [];
    stage = $"test {project}";
    try
    {
        Run(stage, "dotnet", ["test", $"tests/{project}", "-c", "Release", "-warnaserror",
            "--disable-build-servers", "--artifacts-path", Path.Combine(work, "test"), "--results-directory", results,
            "--logger", $"trx;LogFileName={log}", "--blame-hang-timeout", lane == "browser" ? "60s" : "180s",
            "--blame-hang-dump-type", "none", .. options, "--", "RunConfiguration.TreatNoTestsAsError=true"]);
    }
    finally
    {
        if (File.Exists(trx))
        {
            var doc = XDocument.Load(trx);
            tests = [.. doc.Descendants(doc.Root!.Name.Namespace + "UnitTestResult")];
            var passed = tests.Count(t => (string?)t.Attribute("outcome") == "Passed");
            var skipped = tests.Count(t => (string?)t.Attribute("outcome") == "NotExecuted");
            Report($"{project}: {passed} passed, {skipped} skipped, {tests.Length - passed - skipped} failed");
            foreach (var t in tests.Where(t => (string?)t.Attribute("outcome") == "Failed"))
            {
                var name = Regex.Match((string?)t.Attribute("testName") ?? "", @"^[\w.]+").Value;
                var error = t.Descendants().FirstOrDefault(e => e.Name.LocalName == "Message")?.Value ?? "";
                var trace = t.Descendants().FirstOrDefault(e => e.Name.LocalName == "StackTrace")?.Value ?? "";
                Console.Error.WriteLine($"Failed {name}: {Regex.Match(error, @"^[\w.]+")} {Regex.Match(trace, @"\w+Tests\.cs:line \d+")}");
            }
        }
    }
    if (!tests.Any(t => (string?)t.Attribute("outcome") == "Passed"))
    {
        throw new InvalidDataException("No passing tests reported.");
    }

    if (lane == "testcontainers")
    {
        if (tests.Length != 6 || tests.Any(t => (string?)t.Attribute("outcome") != "Passed"))
        {
            throw new InvalidDataException("Expected six passing Testcontainers integration tests without skips.");
        }
        string[] expected = [
            "Startup_binds_loopback_ports_and_supports_messaging_and_administration",
            "Readiness_health_endpoint_requires_loopback_host_header_and_supports_opt_in_non_loopback_host",
            "File_configuration_applies_and_routes_sql_filter_with_action",
            "Inline_configuration_creates_queue_and_last_config_wins",
            "Data_persists_across_containers",
            "Containers_are_isolated"
        ];
        foreach (var name in expected)
        {
            if (!tests.Any(t => ((string?)t.Attribute("testName"))?.EndsWith("." + name, StringComparison.Ordinal) == true))
            {
                throw new InvalidDataException($"Missing test: {name}");
            }
        }
        return;
    }
    if (lane != "aspire")
    {
        return;
    }

    if (tests.Any(t => (string?)t.Attribute("outcome") != "Passed"))
    {
        throw new InvalidDataException($"Expected {project} to run without skips.");
    }

    string[] required = project switch
    {
        $"{hosting}.Tests" =>
        [
            "WaitFor_reports_failed_startup_and_releases_healthy_sdk_consumers",
            "AppHosts_isolate_ports_and_storage_and_restart_the_packed_tool",
            "Missing_sdk_reports_the_required_version_and_blocks_the_consumer",
            "Occupied_port_fails_readiness",
            "Concurrent_apphosts_isolate_brokers_and_route_project_and_container_clients"
        ],
        $"{hosting}.Azure.Tests" =>
        [
            "End_to_end_send_receive_and_admin_work_with_local_image"
        ],
        $"{hosting}.InProcess.Tests" =>
        [
            "End_to_end_messaging_topic_routing_and_waitfor_readiness_without_docker",
            "Virtual_clock_advances_scheduled_delivery_deterministically",
            "Dashboard_commands_snapshots_logs_and_fast_reset_work_end_to_end",
            "WithConfigFile_seeds_topology_and_concurrent_apphosts_isolate_state",
            "WithManagementUi_starts_ExplorerHostServer_and_exposes_clickable_links"
        ],
        _ => throw new InvalidOperationException($"Unexpected Aspire test project: {project}")
    };
    foreach (var name in required)
    {
        if (!tests.Any(t => ((string?)t.Attribute("testName"))?.EndsWith("." + name, StringComparison.Ordinal) == true))
        {
            throw new InvalidDataException($"Missing test: {name}");
        }
    }
}

void ArchitectureGuard(params string[] options)
{
    var previous = stage;
    stage = "architecture guard";
    var info = new ProcessStartInfo("dotnet")
    {
        RedirectStandardOutput = true,
        RedirectStandardError = true
    };
    string[] guardArguments = ["run", "--file", "tests/architecture/guard.cs", "-c", "Release", "--", .. options];
    foreach (var argument in guardArguments)
    {
        info.ArgumentList.Add(argument);
    }

    using var process = Process.Start(info)!;
    var errors = process.StandardError.ReadToEndAsync();
    var output = process.StandardOutput.ReadToEnd();
    process.WaitForExit();
    if (process.ExitCode != 0)
    {
        foreach (var line in (output + errors.Result).Split('\n').Where(l => l.StartsWith("Architecture guard:", StringComparison.Ordinal)))
        {
            Console.Error.WriteLine(line.Trim());
        }

        throw new InvalidOperationException("Architecture guard refused emulated or mismatched execution.");
    }
    foreach (var line in output.Split('\n').Where(l => l.StartsWith("Architecture guard:", StringComparison.Ordinal)))
    {
        Report(line.Trim());
    }

    stage = previous;
}

void Artifacts(string version)
{
    var platform = Run("image platform", "docker", "image", "inspect", "-f", "{{.Os}}/{{.Architecture}}", image);
    File.Copy("global.json", Path.Combine(work, "global.json"));
    File.WriteAllLines(Path.Combine(work, "assets"), Directory.EnumerateFiles("src/ServiceBusLite.Explorer/wwwroot")
        .Where(f => Path.GetExtension(f) is ".css" or ".js").Select(f => Path.GetFileName(f)));
    var repo = CurrentDirectory;
    CurrentDirectory = work;
    SetEnvironmentVariable("DOTNET_CLI_HOME", work);
    SetEnvironmentVariable("DOTNET_GENERATE_ASPNET_CERTIFICATE", "false");
    SetEnvironmentVariable("DOTNET_CLI_TELEMETRY_OPTOUT", "1");
    SetEnvironmentVariable("SERVICEBUSLITE_ARTIFACT_EXPLORER_DOTNET", reuse ? "true" : "");
    try
    {
        SetEnvironmentVariable("NUGET_PACKAGES", Path.Combine(work, "packages-tool"));
        Run("install local tool", "dotnet", "tool", "install", tool, "--version", version, "--source", "feed",
            "--tool-path", "tool");
        if (!OperatingSystem.IsWindows())
        {
            Run("protect installs", "chmod", "-R", "a-w", "published", "tool", "explorer-host");
            if (OperatingSystem.IsLinux() && Run("check permissions", "find", "published", "tool", "explorer-host",
                "-writable", "-print", "-quit") != "")
            {
                throw new InvalidOperationException("Writable install.");
            }

            Report("Artifact install: published broker, tool and Explorer host are read-only.");
        }
        var id = Run("create broker", "docker", "create", "--pull=never", "--read-only", "--tmpfs", "/tmp",
            "--tmpfs", "/data:mode=1777", "-e", "SERVICEBUSLITE_METADATA_PATH=/data/broker.db",
            "-e", "SERVICEBUSLITE_CONTAINER_BIND=true", "-e", "SERVICEBUSLITE_UI_ENABLED=false",
            "-p", "127.0.0.1::5672", "-p", "127.0.0.1::5300", image);
        try
        {
            Run("start broker", "docker", "start", id);
            var user = Run("container user", "docker", "inspect", "-f", "{{.Config.User}}", id);
            if (user is not ("1654" or "1654:1654"))
            {
                throw new InvalidOperationException($"Unexpected container user {user}.");
            }

            var http = Run("HTTP port", "docker", "port", id, "5300");
            var amqp = Run("AMQP port", "docker", "port", id, "5672");
            var output = Run("artifact probe", "dotnet", "probe/smoke.dll", http, amqp, version);
            foreach (var line in output.Split('\n').Where(l => l.StartsWith("Artifact host: ", StringComparison.Ordinal)))
            {
                Report(line.Trim());
            }
        }
        finally { Run("remove broker", "docker", "rm", "-f", id); }
        Report($"Artifact smoke: OK ({version}, published broker, tool, OCI {platform} and separate Explorer host)");
    }
    finally
    {
        CurrentDirectory = repo;
        if (!OperatingSystem.IsWindows() && Directory.Exists(Path.Combine(work, "tool")))
        {
            Run("restore permissions", "chmod", "-R", "u+w",
                $"{work}/published", $"{work}/tool", $"{work}/explorer-host");
        }
    }
}

void Inspect(string id, string version)
{
    stage = $"inspect {id}";
    using var zip = ZipFile.OpenRead(Path.Combine(feed, $"{id}.{version}.nupkg"));
    using var spec = zip.GetEntry($"{id}.nuspec")!.Open();
    var root = XDocument.Load(spec).Root!;
    var ns = root.Name.Namespace;
    var meta = root.Element(ns + "metadata")!;
    if ((string?)meta.Element(ns + "id") != id || (string?)meta.Element(ns + "version") != version)
    {
        throw new InvalidDataException("Package metadata mismatch.");
    }

    var licenseNode = meta.Element(ns + "license");
    if ((string?)licenseNode?.Attribute("type") != "expression" || licenseNode.Value != "Apache-2.0" ||
        (string?)meta.Element(ns + "readme") != "README.md")
    {
        throw new InvalidDataException($"Missing license or README metadata in {id}.");
    }

    foreach (var file in new[] { "README.md", "LICENSE", "THIRD-PARTY-NOTICES.md" })
    {
        var source = file != "README.md" ? file
            : id == testing ? "docs/testing.md"
            : id == tool ? "src/ServiceBusLite.Tool/README.md"
            : $"src/{id}/README.md";
        using var entry = new StreamReader((zip.GetEntry(file) ?? throw new InvalidDataException($"Missing {file} in {id}.")).Open());
        if (entry.ReadToEnd() != File.ReadAllText(source))
        {
            throw new InvalidDataException($"Incorrect {file} in {id}.");
        }
    }
    if (zip.Entries.Any(e => Regex.IsMatch(e.Name,
        @"^\.env($|\.)|^(appsettings.*|config|secrets)\.json$|\.(db|sqlite3?)(-.*)?$|\.(log|trx|pem|pfx|key|pdb|dbg|PackageAssets\.json)$",
        RegexOptions.IgnoreCase)))
    {
        throw new InvalidDataException("Unexpected data in package.");
    }
    var entryNames = zip.Entries.Select(e => e.FullName).ToHashSet(StringComparer.Ordinal);
    string[] requiredFiles;
    if (id == tool)
    {
        if (!meta.Descendants(ns + "packageType").Any(t => (string?)t.Attribute("name") == "DotnetTool"))
        {
            throw new InvalidDataException("Incomplete tool package.");
        }

        requiredFiles =
        [
            "tools/net11.0/any/ServiceBusLite.Tool.dll",
            "tools/net11.0/any/ServiceBusLite.Tool.runtimeconfig.json",
            "tools/net11.0/any/ServiceBusLite.Native.dll",
            "tools/net11.0/any/ServiceBusLite.Broker.dll",
            "tools/net11.0/any/ServiceBusLite.Management.dll",
            "tools/net11.0/any/DotnetToolSettings.xml",
        ];
    }
    else if (id == testing)
    {
        requiredFiles =
        [
            "lib/net11.0/ServiceBusLite.Testing.dll",
            "lib/net11.0/ServiceBusLite.Native.dll",
            "lib/net11.0/ServiceBusLite.Broker.dll",
            "lib/net11.0/ServiceBusLite.Management.dll",
        ];
    }
    else if (id == testcontainers)
    {
        requiredFiles =
        [
            $"lib/net11.0/{id}.dll", $"lib/net10.0/{id}.dll",
            $"lib/net11.0/{id}.xml", $"lib/net10.0/{id}.xml",
        ];
    }
    else
    {
        requiredFiles =
        [
            $"lib/net11.0/{id}.dll",
            $"lib/net10.0/{id}.dll",
        ];
    }
    if (requiredFiles.Any(required => !entryNames.Contains(required)))
    {
        throw new InvalidDataException("Incomplete package.");
    }
    if (entryNames.Any(name =>
        name.EndsWith("/ServiceBusLite.dll", StringComparison.OrdinalIgnoreCase) ||
        name.EndsWith("/Amqp.Net.dll", StringComparison.OrdinalIgnoreCase) ||
        name.Contains("ServiceBusLite.Explorer", StringComparison.OrdinalIgnoreCase) ||
        name.Contains("/wwwroot/", StringComparison.OrdinalIgnoreCase) ||
        name.EndsWith(".staticwebassets.endpoints.json", StringComparison.OrdinalIgnoreCase)))
    {
        throw new InvalidDataException("Legacy or Explorer payload in package.");
    }

    Report($"Artifact package: {id} {version}, {zip.Entries.Count} entries, license {(meta.Element(ns + "license") == null ? "undeclared" : "declared")}.");
    var projectName = Path.GetFileNameWithoutExtension(Project(id));
    var assetsPath = Path.Combine(build, "obj", projectName, "project.assets.json");
    if (!File.Exists(assetsPath))
    {
        Run($"restore {id} assets", "dotnet", "restore", Project(id), "-warnaserror", "--disable-build-servers",
            "--artifacts-path", build, "--source", "https://api.nuget.org/v3/index.json");
    }

    using var assets = JsonDocument.Parse(File.ReadAllBytes(assetsPath));
    var packages = assets.RootElement.GetProperty("project").GetProperty("restore").GetProperty("packagesPath").GetString()!;
    foreach (var item in assets.RootElement.GetProperty("libraries").EnumerateObject())
    {
        if (item.Value.GetProperty("type").GetString() != "package")
        {
            continue;
        }

        var parts = item.Name.Split('/');
        if (id != hosting && parts[1].Contains('-'))
        {
            throw new InvalidDataException($"Prerelease dependency {item.Name}.");
        }

        var path = Path.Combine(packages, item.Value.GetProperty("path").GetString()!, parts[0].ToLowerInvariant() + ".nuspec");
        var license = XDocument.Load(path).Descendants().FirstOrDefault(e => e.Name.LocalName == "license");
        var label = (string?)license?.Attribute("type") switch
        {
            "expression" => Regex.IsMatch(license.Value, @"^[a-zA-Z0-9.+() -]+\z") ? license.Value : "review-required",
            "file" => "license-file",
            _ => "undeclared"
        };
        Report($"Artifact dependency: {item.Name} {label}");
    }
}

void RunFramework(string script)
{
    var output = Run(script, "bash", script);
    if (!ci)
    {
        Console.WriteLine(output);
    }
    Report($"Passed: {script}");
}

string Run(string name, string command, params string[] arguments)
{
    var previous = stage;
    stage = name;
    Console.WriteLine($"Running {name}");
    var info = new ProcessStartInfo(command) { RedirectStandardOutput = true, RedirectStandardError = true };
    foreach (var argument in arguments)
    {
        info.ArgumentList.Add(argument);
    }

    using var process = Process.Start(info)!;
    var errors = process.StandardError.ReadToEndAsync();
    var output = process.StandardOutput.ReadToEnd();
    process.WaitForExit();
    if (process.ExitCode != 0)
    {
        var stderr = errors.Result;
        var log = string.IsNullOrEmpty(stderr) ? output
            : string.IsNullOrEmpty(output) ? stderr
            : $"{output}\n{stderr}";
        if (ci && command == "dotnet" && arguments.FirstOrDefault() == "probe/smoke.dll")
        {
            // Exclude raw probe output, which can contain credentials, URLs or payloads.
            foreach (var line in output.Split('\n', StringSplitOptions.TrimEntries))
            {
                if (Regex.IsMatch(line, @"^Probe: (container|published|tool|explorer) (startup|administration|send|peek|disabled|assets|browser|navigate|reload|interactive|inspect|compose|offline)\z"))
                {
                    Console.Error.WriteLine(line);
                }
            }
        }
        else if (ci && command == "bash" && arguments.FirstOrDefault() is { } script &&
            Regex.IsMatch(script, @"^tests/(?:masstransit|wolverine)/[A-Za-z0-9_-]+\.sh\z"))
        {
            // Forward only fixed stage markers, harness statuses and allowlisted exception tokens.
            foreach (var line in output.Split('\n', StringSplitOptions.TrimEntries))
            {
                if (Regex.IsMatch(line, @"^(PROVISIONED queue topic billing shipping|(?:ORDER HANDLED|FAIL SEND|FAIL HANDLED|QUERY HANDLED|REQUEST REPLY OK|SCHEDULED OK|FLOW OK|PENDING) wolverine-[0-9-]+-(?:first|second|pending)|WAIT TIMEOUT (?:wolverine-orders|wolverine-order-errors) wolverine-[0-9-]+-(?:first|second|pending)|EVENT HANDLED wolverine-[0-9-]+-(?:first|second|pending) asb://topic/wolverine-order-events/(?:billing|shipping)|ERROR DESTINATION wolverine-order-errors wolverine-[0-9-]+-(?:first|second)|wolverine: OK|MassTransit [^:\n]{1,60}: OK)\z"))
                {
                    Console.Error.WriteLine(line);
                }
            }
            foreach (var phrase in Regex.Matches(log, @"(?:was moved to the error queue|Could not move envelope|Failure while trying to move message|Error while trying to retrieve messages|The Azure Service Bus entity|Timed out waiting for expected response)")
                .Select(m => m.Value).Distinct())
            {
                Console.Error.WriteLine($"wolverine-log: {phrase}");
            }
            foreach (var line in log.Split('\n', StringSplitOptions.TrimEntries))
            {
                var status = Regex.Match(line, @"^(?:wolverine|masstransit): (?:broker exited before readiness|timed out waiting for broker readiness|broker did not stop)\b");
                if (status.Success)
                {
                    Console.Error.WriteLine(status.Value);
                }
            }
            foreach (var exception in Regex.Matches(log, @"\b(?:TimeoutException|InvalidOperationException|ArgumentException|ServiceBusException|TaskCanceledException|OperationCanceledException|SocketException|HttpRequestException|TransientOrderException|TerminalOrderException)\b")
                .Select(m => m.Value).Distinct())
            {
                Console.Error.WriteLine(exception);
            }
        }
        if (!ci)
        {
            Console.Error.WriteLine(log);
        }
        else
        {
            foreach (var code in Regex.Matches(log, @"\b(?:NU|CS|MSB|NETSDK|TS)\d{4,5}\b").Select(m => m.Value).Distinct())
            {
                Console.Error.WriteLine(code);
            }
        }

        throw new InvalidOperationException($"{name} exited {process.ExitCode}.");
    }
    stage = previous;
    return output.Trim();
}

static void Report(string text)
{
    Console.WriteLine(text);
    if (GetEnvironmentVariable("GITHUB_STEP_SUMMARY") is { Length: > 0 } summary)
    {
        File.AppendAllText(summary, $"    {text}\n");
    }
}

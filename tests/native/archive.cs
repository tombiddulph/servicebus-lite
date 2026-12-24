#:property PublishAot=false

using System.Buffers.Binary;
using System.Diagnostics;
using System.Formats.Tar;
using System.IO.Compression;
using System.Reflection.PortableExecutable;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Xml.Linq;

if (args is ["--self-test"])
{
    SelfTest();
    return 0;
}

string? probes = null;
List<string> positional = [];
for (var i = 0; i < args.Length; i++)
{
    if (args[i] == "--probes")
    {
        if (i + 1 >= args.Length || probes is not null)
        {
            throw new ArgumentException("Expected a single --probes directory.");
        }

        probes = Path.GetFullPath(args[++i]);
    }
    else
    {
        positional.Add(args[i]);
    }
}

if (probes is not null)
{
    foreach (string required in new[] { "driver", "interop", "management" })
    {
        var assembly = ProbeAssembly(probes, required);
        if (!File.Exists(assembly))
        {
            throw new FileNotFoundException($"Missing prebuilt probe assembly: {assembly}", assembly);
        }
    }
}

var standalone = positional.Count == 0;
var release = positional is ["--release", _, _];
var build = standalone || release;
DirectoryInfo? tempBuild = null;
try
{
    string rid, publish, destination;
    string? artifacts = null;
    if (standalone)
    {
        var host = RuntimeInformation.RuntimeIdentifier;
        var output = Path.GetFullPath(Path.Combine("bin", "native", host, Guid.NewGuid().ToString("N")[..8]));
        rid = host;
        publish = Path.Combine(output, "publish");
        destination = Path.Combine(output, "package");
        artifacts = Path.Combine(output, "artifacts");
    }
    else if (release)
    {
        tempBuild = Directory.CreateTempSubdirectory("sbl-archive-build-");
        rid = positional[1];
        publish = Path.Combine(tempBuild.FullName, "publish");
        destination = positional[2];
        artifacts = Path.Combine(tempBuild.FullName, "artifacts");
    }
    else if (positional is [var targetRid, var existingPublish, var archiveDestination] &&
        !targetRid.StartsWith('-'))
    {
        rid = targetRid;
        publish = existingPublish;
        destination = archiveDestination;
    }
    else
    {
        throw new ArgumentException(
            "Expected [--probes DIR] ([--release RID ARCHIVE_DIR] | [RID PUBLISH_DIR ARCHIVE_DIR]) or --self-test. Run from the repository root.");
    }

    if (rid != RuntimeInformation.RuntimeIdentifier || RuntimeInformation.OSArchitecture != RuntimeInformation.ProcessArchitecture)
    {
        throw new InvalidOperationException($"Package {rid} on a matching native host; current runtime: {RuntimeInformation.RuntimeIdentifier}.");
    }

    var sqlite = SqliteLibraryName(rid);
    var windows = OperatingSystem.IsWindows();
    var broker = windows ? "ServiceBusLite.Native.exe" : "ServiceBusLite.Native";
    if (Directory.Exists(destination))
    {
        throw new IOException($"Use a fresh archive directory: {destination}");
    }

    Console.WriteLine($"Native check: {rid}, {RuntimeInformation.OSDescription}, {RuntimeInformation.FrameworkDescription}");
    if (build)
    {
        try
        {
            // Pass this across the project graph: the Windows SDK otherwise downloads
            // WindowsDesktop for referenced projects even though the broker is headless.
            string[] frameworkOptions = windows ? ["-p:DisableTransitiveFrameworkReferenceDownloads=true"] : [];
            Run(["publish", "src/ServiceBusLite.Native", "-c", "Release", "-r", rid, "--self-contained", "true",
                .. frameworkOptions,
                "--disable-build-servers", "--artifacts-path", artifacts!, "-o", publish,
                "-p:PublishAot=true", "-p:PublishTrimmed=true",
                "-p:TreatWarningsAsErrors=true", "-p:IlcTreatWarningsAsErrors=true",
                "-p:TrimmerSingleWarn=false", "-p:EnableTrimAnalyzer=true", "-p:EnableAotAnalyzer=true",
                "-p:SuppressTrimAnalysisWarnings=false",
                // Native AOT can still generate a macOS dSYM when managed symbols are disabled.
                "-p:CopyOutputSymbolsToPublishDirectory=false",
                "-p:DebugType=None", "-p:DebugSymbols=false", "-p:ContinuousIntegrationBuild=true",
                "-warnaserror"]);
            if (Environment.GetEnvironmentVariable("SBL_VERIFY_NATIVE_NOTICES") == "true")
            {
                RunCommand(OperatingSystem.IsWindows() ? "python" : "python3",
                    "tools/release/generate_notices.py", "--check", "--rid", rid,
                    "--assets", Path.Combine(artifacts!, "obj", "ServiceBusLite.Native", "project.assets.json"));
            }
        }
        finally
        {
            if (artifacts is not null && Directory.Exists(artifacts))
            {
                Directory.Delete(artifacts, true);
            }
        }
    }

    VerifyPublishDirectory(publish, rid, expectNoDebugSymbols: build);

    var version = XDocument.Load("src/ServiceBusLite.Native/ServiceBusLite.Native.csproj")
        .Descendants("Version").Single().Value;
    var name = $"servicebus-lite-{version}-{rid}" + (windows ? ".zip" : ".tar.gz");
    var archive = Path.Combine(destination, name);
    var extracted = Path.Combine(destination, "extracted");
    Directory.CreateDirectory(destination);
    var staging = Directory.CreateTempSubdirectory("sbl-package-");
    try
    {
        foreach (string file in new[] { broker, sqlite })
        {
            File.Copy(Path.Combine(publish, file), Path.Combine(staging.FullName, file));
            Console.WriteLine($"{file}: {new FileInfo(Path.Combine(publish, file)).Length:N0} bytes");
        }

        foreach (string file in new[] { "LICENSE", "THIRD-PARTY-NOTICES.md" })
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

        var stagedFiles = staging.GetFiles();
        var extractedEntries = new DirectoryInfo(extracted).GetFileSystemInfos();
        if (extractedEntries.Length != stagedFiles.Length ||
            extractedEntries.Any(entry => entry is not FileInfo || entry.LinkTarget is not null))
        {
            throw new InvalidDataException("Extracted archive entries did not match staged payload.");
        }

        foreach (var file in stagedFiles)
        {
            using var original = file.OpenRead();
            using var copy = File.OpenRead(Path.Combine(extracted, file.Name));
            if (!SHA256.HashData(original).SequenceEqual(SHA256.HashData(copy)))
            {
                throw new InvalidDataException($"Archive changed {file.Name}.");
            }
        }

        var brokerKind = VerifyBinary(Path.Combine(extracted, broker), rid, isLibrary: false);
        var sqliteKind = VerifyBinary(Path.Combine(extracted, sqlite), rid, isLibrary: true);
        Console.WriteLine($"Verified {rid} archive binaries: {broker} ({brokerKind}), {sqlite} ({sqliteKind})");

        using var stream = File.OpenRead(archive);
        var checksum = $"{Convert.ToHexStringLower(SHA256.HashData(stream))}  {name}\n";
        File.WriteAllText(archive + ".sha256", checksum);
        Console.Write(checksum);
    }
    finally
    {
        staging.Delete(true);
    }

    var extractedBroker = Path.GetFullPath(Path.Combine(extracted, broker));
    foreach (string probe in new[] { "interop", "management" })
    {
        // Management also exercises the disabled queue configured by the listener fixture.
        var mode = probe == "interop" ? "--broker" : "--listener";
        if (probes is not null)
        {
            Run(ProbeAssembly(probes, "driver"), mode, extractedBroker,
                "--", "dotnet", ProbeAssembly(probes, probe), "{port}");
        }
        else
        {
            Run("run", "--file", "tests/native/driver.cs", "-c", "Release", "--", mode, extractedBroker,
                "--", "dotnet", "run", "--file", $"tests/native/{probe}.cs", "-c", "Release", "--", "{port}");
        }
    }

    Console.WriteLine($"PASS {rid}: {archive} ({new FileInfo(archive).Length:N0} bytes)");
    return 0;
}
finally
{
    tempBuild?.Delete(true);
}

static string SqliteLibraryName(string rid) => rid switch
{
    "linux-x64" or "linux-arm64" => "libe_sqlite3.so",
    "win-x64" or "win-arm64" => "e_sqlite3.dll",
    "osx-arm64" => "libe_sqlite3.dylib",
    _ => throw new ArgumentException($"Unsupported RID: {rid}", nameof(rid))
};

static string ProbeAssembly(string probesDirectory, string name) =>
    Path.Combine(probesDirectory, name, $"{name}.dll");

static void VerifyPublishDirectory(string publishDirectory, string rid, bool expectNoDebugSymbols)
{
    var sqliteFileName = SqliteLibraryName(rid);
    var directory = new DirectoryInfo(publishDirectory);
    if (!directory.Exists || directory.LinkTarget is not null)
    {
        throw new InvalidDataException($"Expected a native publish directory: {publishDirectory}");
    }

    foreach (var entry in directory.EnumerateFileSystemInfos("*", SearchOption.AllDirectories))
    {
        if (entry.LinkTarget is not null)
        {
            throw new InvalidDataException($"Publish directory contains a symbolic link: {entry.Name}");
        }

        var name = entry.Name;
        // The Windows ASP.NET Core runtime pack also publishes a native IIS
        // module. Validate it here; only the broker and SQLite are staged.
        if (rid is "win-x64" or "win-arm64" && name == "aspnetcorev2_inprocess.dll" &&
            entry is FileInfo file && file.DirectoryName == directory.FullName)
        {
            VerifyBinary(file.FullName, rid, isLibrary: true);
            continue;
        }
        if (name.EndsWith(".runtimeconfig.json", StringComparison.OrdinalIgnoreCase) ||
            name.EndsWith(".deps.json", StringComparison.OrdinalIgnoreCase) ||
            (name.EndsWith(".dll", StringComparison.OrdinalIgnoreCase) &&
             !name.Equals(sqliteFileName, StringComparison.OrdinalIgnoreCase)))
        {
            throw new InvalidDataException($"Publish directory contains managed runtime artifact: {name}");
        }

        if (expectNoDebugSymbols &&
            (name.EndsWith(".pdb", StringComparison.OrdinalIgnoreCase) ||
             name.EndsWith(".dbg", StringComparison.OrdinalIgnoreCase) ||
             name.EndsWith(".dSYM", StringComparison.OrdinalIgnoreCase)))
        {
            throw new InvalidDataException($"Release publish emitted debug symbols: {name}");
        }
    }
}

static string VerifyBinary(string path, string rid, bool isLibrary)
{
    var info = new FileInfo(path);
    if (!info.Exists || info.LinkTarget is not null || info.Length == 0)
    {
        throw new InvalidDataException($"Missing or invalid binary file: {path}");
    }

    return rid switch
    {
        "linux-x64" => VerifyElf(path, expectedMachine: 0x003E, expectedArch: "x64", isLibrary),
        "linux-arm64" => VerifyElf(path, expectedMachine: 0x00B7, expectedArch: "arm64", isLibrary),
        "win-x64" => VerifyPe(path, Machine.Amd64, expectedArch: "x64", isLibrary),
        "win-arm64" => VerifyPe(path, Machine.Arm64, expectedArch: "arm64", isLibrary),
        "osx-arm64" => VerifyMachO(path, expectedCpuType: 0x0100000Cu, expectedArch: "arm64", isLibrary),
        _ => throw new ArgumentException($"Unsupported RID: {rid}", nameof(rid))
    };
}

static string VerifyElf(string path, ushort expectedMachine, string expectedArch, bool isLibrary)
{
    Span<byte> header = stackalloc byte[20];
    using (var stream = File.OpenRead(path))
    {
        if (stream.ReadAtLeast(header, header.Length, throwOnEndOfStream: false) < header.Length ||
            header[0] != 0x7F || header[1] != (byte)'E' || header[2] != (byte)'L' || header[3] != (byte)'F')
        {
            throw new InvalidDataException($"{Path.GetFileName(path)} is not an ELF binary.");
        }
    }

    if (header[4] != 2 || header[5] != 1)
    {
        throw new InvalidDataException($"{Path.GetFileName(path)} is not a 64-bit little-endian ELF binary.");
    }

    var elfType = BinaryPrimitives.ReadUInt16LittleEndian(header.Slice(16, 2));
    if (isLibrary ? elfType != 3 : elfType is not (2 or 3))
    {
        throw new InvalidDataException($"{Path.GetFileName(path)} has unexpected ELF type {elfType}.");
    }

    var machine = BinaryPrimitives.ReadUInt16LittleEndian(header.Slice(18, 2));
    if (machine != expectedMachine)
    {
        throw new InvalidDataException(
            $"{Path.GetFileName(path)} ELF machine is 0x{machine:x4}, expected 0x{expectedMachine:x4} ({expectedArch}).");
    }

    if (!isLibrary && !OperatingSystem.IsWindows() &&
        (File.GetUnixFileMode(path) & UnixFileMode.UserExecute) == 0)
    {
        throw new InvalidDataException($"{Path.GetFileName(path)} is not marked executable.");
    }

    return $"ELF {expectedArch}";
}

static string VerifyPe(string path, Machine expectedMachine, string expectedArch, bool isLibrary)
{
    try
    {
        using var stream = File.OpenRead(path);
        using var pe = new PEReader(stream);
        var headers = pe.PEHeaders;
        if (headers.PEHeader is not { Magic: PEMagic.PE32Plus })
        {
            throw new InvalidDataException($"{Path.GetFileName(path)} is not a 64-bit PE32+ binary.");
        }

        if (headers.CorHeader is not null)
        {
            throw new InvalidDataException($"{Path.GetFileName(path)} contains a managed CLR header.");
        }

        if ((headers.CoffHeader.Characteristics & Characteristics.ExecutableImage) == 0 ||
            headers.IsDll != isLibrary)
        {
            throw new InvalidDataException(
                $"{Path.GetFileName(path)} PE image kind mismatch (isDll={headers.IsDll}, expected={isLibrary}).");
        }

        if (headers.CoffHeader.Machine != expectedMachine)
        {
            throw new InvalidDataException(
                $"{Path.GetFileName(path)} PE machine is {headers.CoffHeader.Machine}, expected {expectedMachine} ({expectedArch}).");
        }

        return $"PE32+ {expectedArch}";
    }
    catch (BadImageFormatException ex)
    {
        throw new InvalidDataException($"{Path.GetFileName(path)} is not a valid PE binary: {ex.Message}", ex);
    }
}

static string VerifyMachO(string path, uint expectedCpuType, string expectedArch, bool isLibrary)
{
    Span<byte> header = stackalloc byte[32];
    using (var stream = File.OpenRead(path))
    {
        if (stream.ReadAtLeast(header, header.Length, throwOnEndOfStream: false) < header.Length)
        {
            throw new InvalidDataException($"{Path.GetFileName(path)} is too small to be a 64-bit Mach-O binary.");
        }
    }

    var magic = BinaryPrimitives.ReadUInt32LittleEndian(header[..4]);
    if (magic != 0xFEEDFACFu)
    {
        throw new InvalidDataException(
            $"{Path.GetFileName(path)} is not a 64-bit little-endian Mach-O binary (magic 0x{magic:x8}).");
    }

    var cpuType = BinaryPrimitives.ReadUInt32LittleEndian(header.Slice(4, 4));
    if (cpuType != expectedCpuType)
    {
        throw new InvalidDataException(
            $"{Path.GetFileName(path)} Mach-O CPU type is 0x{cpuType:x8}, expected 0x{expectedCpuType:x8} ({expectedArch}).");
    }

    var fileType = BinaryPrimitives.ReadUInt32LittleEndian(header.Slice(12, 4));
    var expectedFileType = isLibrary ? 6u : 2u;
    if (fileType != expectedFileType)
    {
        throw new InvalidDataException(
            $"{Path.GetFileName(path)} Mach-O file type is {fileType}, expected {expectedFileType}.");
    }

    if (!isLibrary && !OperatingSystem.IsWindows() &&
        (File.GetUnixFileMode(path) & UnixFileMode.UserExecute) == 0)
    {
        throw new InvalidDataException($"{Path.GetFileName(path)} is not marked executable.");
    }

    return $"Mach-O {expectedArch}";
}

static void SelfTest()
{
    var root = Directory.CreateTempSubdirectory("sbl-archive-selftest-");
    try
    {
        var elfX64Exe = WriteElf(Path.Combine(root.FullName, "elf-x64-exe"), 2, 1, 2, 0x003E, executable: true);
        var elfX64Pie = WriteElf(Path.Combine(root.FullName, "elf-x64-pie"), 2, 1, 3, 0x003E, executable: true);
        var elfX64So = WriteElf(Path.Combine(root.FullName, "elf-x64.so"), 2, 1, 3, 0x003E, executable: false);
        var elfArm64Exe = WriteElf(Path.Combine(root.FullName, "elf-arm64-exe"), 2, 1, 3, 0x00B7, executable: true);
        var elfArm64So = WriteElf(Path.Combine(root.FullName, "elf-arm64.so"), 2, 1, 3, 0x00B7, executable: false);
        var elfNoExec = WriteElf(Path.Combine(root.FullName, "elf-noexec"), 2, 1, 3, 0x003E, executable: false);
        var elf32 = WriteElf(Path.Combine(root.FullName, "elf32"), 1, 1, 3, 0x003E, executable: true);

        if (VerifyBinary(elfX64Exe, "linux-x64", isLibrary: false) != "ELF x64" ||
            VerifyBinary(elfX64Pie, "linux-x64", isLibrary: false) != "ELF x64" ||
            VerifyBinary(elfX64So, "linux-x64", isLibrary: true) != "ELF x64" ||
            VerifyBinary(elfArm64Exe, "linux-arm64", isLibrary: false) != "ELF arm64" ||
            VerifyBinary(elfArm64So, "linux-arm64", isLibrary: true) != "ELF arm64")
        {
            throw new InvalidOperationException("Valid ELF verification returned unexpected summary.");
        }

        ExpectInvalidData("ELF wrong executable arch", () => VerifyBinary(elfArm64Exe, "linux-x64", isLibrary: false));
        ExpectInvalidData("ELF wrong library arch", () => VerifyBinary(elfX64So, "linux-arm64", isLibrary: true));
        ExpectInvalidData("ELF ET_EXEC as shared library", () => VerifyBinary(elfX64Exe, "linux-x64", isLibrary: true));
        ExpectInvalidData("ELF 32-bit class", () => VerifyBinary(elf32, "linux-x64", isLibrary: false));
        if (!OperatingSystem.IsWindows())
        {
            ExpectInvalidData("ELF non-executable mode", () => VerifyBinary(elfNoExec, "linux-x64", isLibrary: false));
        }

        var peX64Exe = WritePe(Path.Combine(root.FullName, "win-x64.exe"), 0x8664, 0x020B, 0x0022, includeCorHeader: false);
        var peX64Dll = WritePe(Path.Combine(root.FullName, "win-x64.dll"), 0x8664, 0x020B, 0x2022, includeCorHeader: false);
        var peArm64Exe = WritePe(Path.Combine(root.FullName, "win-arm64.exe"), 0xAA64, 0x020B, 0x0022, includeCorHeader: false);
        var peArm64Dll = WritePe(Path.Combine(root.FullName, "win-arm64.dll"), 0xAA64, 0x020B, 0x2022, includeCorHeader: false);
        var pe32Exe = WritePe(Path.Combine(root.FullName, "win-x86.exe"), 0x014C, 0x010B, 0x0102, includeCorHeader: false);
        var peManaged = WritePe(Path.Combine(root.FullName, "managed.exe"), 0x8664, 0x020B, 0x0022, includeCorHeader: true);

        if (VerifyBinary(peX64Exe, "win-x64", isLibrary: false) != "PE32+ x64" ||
            VerifyBinary(peX64Dll, "win-x64", isLibrary: true) != "PE32+ x64" ||
            VerifyBinary(peArm64Exe, "win-arm64", isLibrary: false) != "PE32+ arm64" ||
            VerifyBinary(peArm64Dll, "win-arm64", isLibrary: true) != "PE32+ arm64")
        {
            throw new InvalidOperationException("Valid PE verification returned unexpected summary.");
        }

        ExpectInvalidData("PE wrong executable arch", () => VerifyBinary(peArm64Exe, "win-x64", isLibrary: false));
        ExpectInvalidData("PE wrong library arch", () => VerifyBinary(peX64Dll, "win-arm64", isLibrary: true));
        ExpectInvalidData("PE DLL as executable", () => VerifyBinary(peX64Dll, "win-x64", isLibrary: false));
        ExpectInvalidData("PE executable as DLL", () => VerifyBinary(peX64Exe, "win-x64", isLibrary: true));
        ExpectInvalidData("PE32 32-bit binary", () => VerifyBinary(pe32Exe, "win-x64", isLibrary: false));
        ExpectInvalidData("PE32+ managed CLR header", () => VerifyBinary(peManaged, "win-x64", isLibrary: false));
        if (typeof(Program).Assembly.Location is { Length: > 0 } currentAssembly && File.Exists(currentAssembly))
        {
            ExpectInvalidData("current managed assembly as native PE", () => VerifyBinary(currentAssembly, "win-x64", isLibrary: true));
        }

        var machArm64Exe = WriteMachO(Path.Combine(root.FullName, "osx-arm64-exe"), 0xFEEDFACFu, 0x0100000Cu, 2u, executable: true);
        var machArm64Dylib = WriteMachO(Path.Combine(root.FullName, "osx-arm64.dylib"), 0xFEEDFACFu, 0x0100000Cu, 6u, executable: false);
        var machX64Exe = WriteMachO(Path.Combine(root.FullName, "osx-x64-exe"), 0xFEEDFACFu, 0x01000007u, 2u, executable: true);
        var machNoExec = WriteMachO(Path.Combine(root.FullName, "osx-noexec"), 0xFEEDFACFu, 0x0100000Cu, 2u, executable: false);
        var machFat = WriteMachO(Path.Combine(root.FullName, "osx-fat"), 0xBEBAFECAu, 0x0100000Cu, 2u, executable: true);

        if (VerifyBinary(machArm64Exe, "osx-arm64", isLibrary: false) != "Mach-O arm64" ||
            VerifyBinary(machArm64Dylib, "osx-arm64", isLibrary: true) != "Mach-O arm64")
        {
            throw new InvalidOperationException("Valid Mach-O verification returned unexpected summary.");
        }

        ExpectInvalidData("Mach-O x64 on osx-arm64", () => VerifyBinary(machX64Exe, "osx-arm64", isLibrary: false));
        ExpectInvalidData("Mach-O dylib as executable", () => VerifyBinary(machArm64Dylib, "osx-arm64", isLibrary: false));
        ExpectInvalidData("Mach-O executable as dylib", () => VerifyBinary(machArm64Exe, "osx-arm64", isLibrary: true));
        ExpectInvalidData("Mach-O fat header", () => VerifyBinary(machFat, "osx-arm64", isLibrary: false));
        if (!OperatingSystem.IsWindows())
        {
            ExpectInvalidData("Mach-O non-executable mode", () => VerifyBinary(machNoExec, "osx-arm64", isLibrary: false));
        }

        ExpectInvalidData("ELF given to PE verifier", () => VerifyBinary(elfX64Exe, "win-x64", isLibrary: false));
        ExpectInvalidData("PE given to Mach-O verifier", () => VerifyBinary(peArm64Exe, "osx-arm64", isLibrary: false));
        ExpectInvalidData("Mach-O given to ELF verifier", () => VerifyBinary(machArm64Exe, "linux-arm64", isLibrary: false));

        var publishDir = Directory.CreateDirectory(Path.Combine(root.FullName, "publish"));
        File.Copy(peX64Exe, Path.Combine(publishDir.FullName, "ServiceBusLite.Native.exe"));
        File.Copy(peX64Dll, Path.Combine(publishDir.FullName, "e_sqlite3.dll"));
        var iis = Path.Combine(publishDir.FullName, "aspnetcorev2_inprocess.dll");
        File.Copy(peX64Dll, iis);
        VerifyPublishDirectory(publishDir.FullName, "win-x64", expectNoDebugSymbols: true);
        ExpectInvalidData("wrong IIS module architecture", () =>
            VerifyPublishDirectory(publishDir.FullName, "win-arm64", expectNoDebugSymbols: true));
        File.Copy(peArm64Dll, iis, overwrite: true);
        VerifyPublishDirectory(publishDir.FullName, "win-arm64", expectNoDebugSymbols: true);
        File.Copy(peManaged, iis, overwrite: true);
        ExpectInvalidData("managed file named as IIS module", () =>
            VerifyPublishDirectory(publishDir.FullName, "win-x64", expectNoDebugSymbols: true));
        File.Delete(iis);

        var pdbPath = Path.Combine(publishDir.FullName, "ServiceBusLite.Native.pdb");
        File.WriteAllBytes(pdbPath, [1]);
        VerifyPublishDirectory(publishDir.FullName, "win-x64", expectNoDebugSymbols: false);
        ExpectInvalidData("debug symbol in release build", () =>
            VerifyPublishDirectory(publishDir.FullName, "win-x64", expectNoDebugSymbols: true));
        File.Delete(pdbPath);

        var dsym = publishDir.CreateSubdirectory("ServiceBusLite.Native.dSYM");
        ExpectInvalidData("macOS symbol bundle in release build", () =>
            VerifyPublishDirectory(publishDir.FullName, "osx-arm64", expectNoDebugSymbols: true));
        dsym.Delete();

        var managedDll = Path.Combine(publishDir.FullName, "ServiceBusLite.Broker.dll");
        File.WriteAllBytes(managedDll, [1]);
        ExpectInvalidData("unexpected managed dll", () =>
            VerifyPublishDirectory(publishDir.FullName, "win-x64", expectNoDebugSymbols: false));

        Console.WriteLine("PASS archive architecture self-test (ELF, PE, Mach-O)");
    }
    finally
    {
        root.Delete(true);
    }
}

static string WriteElf(string path, byte elfClass, byte encoding, ushort elfType, ushort machine, bool executable)
{
    var bytes = new byte[64];
    bytes[0] = 0x7F;
    bytes[1] = (byte)'E';
    bytes[2] = (byte)'L';
    bytes[3] = (byte)'F';
    bytes[4] = elfClass;
    bytes[5] = encoding;
    bytes[6] = 1;
    BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(16, 2), elfType);
    BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(18, 2), machine);
    File.WriteAllBytes(path, bytes);
    SetExecutableMode(path, executable);
    return path;
}

static string WritePe(string path, ushort machine, ushort optionalMagic, ushort characteristics, bool includeCorHeader)
{
    var optionalSize = optionalMagic == 0x020B ? 240 : 224;
    var bytes = new byte[0x400];
    bytes[0] = (byte)'M';
    bytes[1] = (byte)'Z';
    BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(0x3C, 4), 0x40);
    Encoding.ASCII.GetBytes("PE\0\0").CopyTo(bytes.AsSpan(0x40, 4));
    BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(0x44, 2), machine);
    BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(0x46, 2), 1);
    BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(0x54, 2), (ushort)optionalSize);
    BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(0x56, 2), characteristics);

    var optional = bytes.AsSpan(0x58, optionalSize);
    BinaryPrimitives.WriteUInt16LittleEndian(optional[..2], optionalMagic);
    var dataDirsOffset = optionalMagic == 0x020B ? 112 : 96;
    BinaryPrimitives.WriteInt32LittleEndian(optional.Slice(dataDirsOffset - 4, 4), 16);
    if (includeCorHeader)
    {
        var corDir = optional.Slice(dataDirsOffset + (14 * 8), 8);
        BinaryPrimitives.WriteInt32LittleEndian(corDir[..4], 0x1000);
        BinaryPrimitives.WriteInt32LittleEndian(corDir.Slice(4, 4), 72);
    }

    var section = bytes.AsSpan(0x58 + optionalSize, 40);
    Encoding.ASCII.GetBytes(".text").CopyTo(section);
    BinaryPrimitives.WriteInt32LittleEndian(section.Slice(8, 4), 0x200);
    BinaryPrimitives.WriteInt32LittleEndian(section.Slice(12, 4), 0x1000);
    BinaryPrimitives.WriteInt32LittleEndian(section.Slice(16, 4), 0x200);
    BinaryPrimitives.WriteInt32LittleEndian(section.Slice(20, 4), 0x200);
    BinaryPrimitives.WriteUInt32LittleEndian(section.Slice(36, 4), 0x60000020u);

    if (includeCorHeader)
    {
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(0x200, 4), 72);
        BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(0x204, 2), 2);
        BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(0x206, 2), 5);
    }

    File.WriteAllBytes(path, bytes);
    return path;
}

static string WriteMachO(string path, uint magic, uint cpuType, uint fileType, bool executable)
{
    var bytes = new byte[32];
    BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(0, 4), magic);
    BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(4, 4), cpuType);
    BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(12, 4), fileType);
    File.WriteAllBytes(path, bytes);
    SetExecutableMode(path, executable);
    return path;
}

static void SetExecutableMode(string path, bool executable)
{
    if (OperatingSystem.IsWindows())
    {
        return;
    }

    var mode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
    if (executable)
    {
        mode |= UnixFileMode.UserExecute;
    }

    File.SetUnixFileMode(path, mode);
}

static void ExpectInvalidData(string scenario, Action action)
{
    try
    {
        action();
    }
    catch (InvalidDataException)
    {
        return;
    }

    throw new InvalidOperationException($"Expected rejection succeeded: {scenario}");
}

static void Run(params string[] arguments) => RunCommand("dotnet", arguments);

static void RunCommand(string command, params string[] arguments)
{
    var start = new ProcessStartInfo(command) { UseShellExecute = false };
    foreach (var argument in arguments)
    {
        start.ArgumentList.Add(argument);
    }

    using var child = Process.Start(start)!;
    child.WaitForExit();
    if (child.ExitCode != 0)
    {
        throw new InvalidOperationException($"{command} {arguments[0]} failed with exit code {child.ExitCode}.");
    }
}

using System.Diagnostics;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class PackagedToolTests
{
    [Fact]
    public async Task Installed_tool_validates_settings_and_runs_independent_brokers_across_restart()
    {
        var directory = Directory.CreateTempSubdirectory("servicebus lite ");
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        try
        {
            var tool = await InstallAsync(directory, ct);
            // The cold pack/install and the independent broker scenarios each need
            // their own budget on shared runners.
            timeout.CancelAfter(TimeSpan.FromSeconds(50));
            var (amqp, adminPort, otherAmqp, otherAdminPort) = FreePorts();
            await CheckFailure("SERVICEBUSLITE_AMQP_PORT", "0", "1 to 65535");
            await CheckFailure("SERVICEBUSLITE_ADMIN_PORT", "65536", "1 to 65535");
            await CheckFailure("SERVICEBUSLITE_UI_ENABLED", "secret", "true or false");
            await CheckFailure("SERVICEBUSLITE_UI_ENABLED", "true", "headless broker", namesVariable: false);
            await CheckFailure("SERVICEBUSLITE_AMQP_PORT", "secret", "1 to 65535");
            await CheckFailure("SERVICEBUSLITE_AMQP_PORT", adminPort.ToString(System.Globalization.CultureInfo.InvariantCulture), "distinct", namesVariable: false);
            await CheckFailure("SERVICEBUSLITE_CONFIG_PATH", "secret.json", "configuration", namesVariable: false);
            await CheckFailure("SERVICEBUSLITE_METADATA_PATH", "secret/missing.db", "SERVICEBUSLITE_METADATA_PATH");
            await CheckFailure("SERVICEBUSLITE_SAS_POLICIES_PATH", "secret.json", "SERVICEBUSLITE_TLS_CERT_PATH");
            await CheckFailure("SERVICEBUSLITE_SAS_NAMESPACE_HOST", "secret.host", "SERVICEBUSLITE_TLS_CERT_PATH");
            await CheckFailure("SERVICEBUSLITE_TLS_KEY_PATH", "secret.key", "SERVICEBUSLITE_TLS_CERT_PATH");
            await CheckFailure("SERVICEBUSLITE_TLS_CERT_PATH", "secret.pem", "TLS certificate");

            await CheckTuiFailure("false", "interactive terminal");
            await CheckTuiFailure("true", "SERVICEBUSLITE_OPERATION_LOGS");

            const string database = "first broker.db";
            var first = Broker(tool, directory.FullName, amqp, adminPort);
            first.Environment["SERVICEBUSLITE_METADATA_PATH"] = database;
            var second = Broker(tool, directory.FullName, otherAmqp, otherAdminPort);
            second.Environment["SERVICEBUSLITE_UI_ENABLED"] = "false";
            File.Copy(Path.Combine(AppContext.BaseDirectory, "Config.json"), Path.Combine(directory.FullName, "test config.json"));
            second.Environment["SERVICEBUSLITE_CONFIG_PATH"] = "test config.json";
            using var other = new Child(second);
            await other.WaitForHealthAsync(otherAdminPort, ct);
            using var http = new HttpClient();
            using var disabled = await http.GetAsync($"http://127.0.0.1:{otherAdminPort}/$explorer/", ct);
            Assert.Equal(HttpStatusCode.NotFound, disabled.StatusCode);
            using var disabledMetrics = await http.GetAsync($"http://127.0.0.1:{otherAdminPort}/metrics", ct);
            Assert.Equal(HttpStatusCode.NotFound, disabledMetrics.StatusCode);
            var otherAdmin = new ServiceBusAdministrationClient(ConnectionString(otherAdminPort));
            Assert.True((await otherAdmin.TopicExistsAsync("events", ct)).Value);
            using (var original = new Child(first))
            {
                await original.WaitForHealthAsync(adminPort, ct);
                using var explorer = await http.GetAsync($"http://127.0.0.1:{adminPort}/$explorer/", ct);
                Assert.Equal(HttpStatusCode.NotFound, explorer.StatusCode);
                using var metrics = await http.GetAsync($"http://127.0.0.1:{adminPort}/metrics", ct);
                Assert.Equal(HttpStatusCode.NotFound, metrics.StatusCode);
                var admin = new ServiceBusAdministrationClient(ConnectionString(adminPort));
                await admin.CreateQueueAsync("durable", ct);
                Assert.False((await otherAdmin.QueueExistsAsync("durable", ct)).Value);
                await SendAsync(amqp, "durable", "before restart", ct);
                await SendAsync(otherAmqp, "orders", "other broker", ct);
                await original.StopAsync(ct);
            }
            using (File.Open(Path.Combine(directory.FullName, database), FileMode.Open, FileAccess.ReadWrite, FileShare.None)) { }
            using var restarted = new Child(first);
            await restarted.WaitForHealthAsync(adminPort, ct);
            await ReceiveAsync(amqp, "durable", "before restart", ct);
            await ReceiveAsync(otherAmqp, "orders", "other broker", ct);
            await restarted.StopAsync(ct);
            await other.StopAsync(ct);

            var (tlsAmqp, tlsAdmin, _, _) = FreePorts();
            var certPath = Path.Combine(directory.FullName, "tls cert.pem");
            var keyPath = Path.Combine(directory.FullName, "tls key.pem");
            var policyPath = Path.Combine(directory.FullName, "sas policies.json");
            var syntheticKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
            using var certificateKey = RSA.Create(2048);
            var request = new CertificateRequest("CN=localhost", certificateKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
            var names = new SubjectAlternativeNameBuilder();
            names.AddDnsName("localhost");
            names.AddIpAddress(IPAddress.Loopback);
            request.CertificateExtensions.Add(names.Build());
            using var certificate = request.CreateSelfSigned(
                DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
            File.WriteAllText(certPath, certificate.ExportCertificatePem());
            File.WriteAllText(keyPath, certificateKey.ExportPkcs8PrivateKeyPem());
            File.WriteAllText(policyPath,
                $$"""{"Policies":[{"Name":"root","Key":"{{syntheticKey}}","Rights":["Manage","Send","Listen"]}]}""");
            var securedInfo = Broker(tool, directory.FullName, tlsAmqp, tlsAdmin);
            securedInfo.Environment["SERVICEBUSLITE_TLS_CERT_PATH"] = certPath;
            securedInfo.Environment["SERVICEBUSLITE_TLS_KEY_PATH"] = keyPath;
            securedInfo.Environment["SERVICEBUSLITE_SAS_POLICIES_PATH"] = policyPath;
            securedInfo.Environment["SERVICEBUSLITE_SAS_NAMESPACE_HOST"] = "127.0.0.1";
            using (var secured = new Child(securedInfo))
            {
                await secured.WaitForHealthAsync(tlsAdmin, ct);
                await using var client = new ServiceBusClient(
                    $"Endpoint=sb://127.0.0.1;SharedAccessKeyName=root;SharedAccessKey={syntheticKey};",
                    new ServiceBusClientOptions
                    {
                        CustomEndpointAddress = new Uri($"amqps://127.0.0.1:{tlsAmqp}"),
                        CertificateValidationCallback = (_, remote, _, _) =>
                            remote is not null &&
                            remote.GetCertHashString(HashAlgorithmName.SHA256) == certificate.GetCertHashString(HashAlgorithmName.SHA256),
                        RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(5) }
                    });
                await using var sender = client.CreateSender("orders");
                await using var receiver = client.CreateReceiver("orders");
                await sender.SendMessageAsync(new ServiceBusMessage("secured"), ct);
                var securedMessage = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                Assert.NotNull(securedMessage);
                Assert.Equal("secured", securedMessage.Body.ToString());
                await receiver.CompleteMessageAsync(securedMessage, ct);
                var shutdown = await secured.StopAsync(ct);
                Assert.DoesNotContain(syntheticKey, shutdown.Output + shutdown.Error, StringComparison.Ordinal);
                Assert.DoesNotContain("SharedAccessSignature", shutdown.Output + shutdown.Error, StringComparison.Ordinal);
            }

            async Task CheckTuiFailure(string logs, string hint)
            {
                var start = Broker(tool, directory.FullName, amqp, adminPort);
                start.ArgumentList.Add("--tui");
                start.Environment["SERVICEBUSLITE_OPERATION_LOGS"] = logs;
                using var child = new Child(start);
                var (_, error) = await child.WaitForExitAsync(2, ct);
                Assert.Contains(hint, error);
            }

            async Task CheckFailure(string variable, string value, string hint, bool namesVariable = true)
            {
                var start = Broker(tool, directory.FullName, amqp, adminPort);
                start.Environment[variable] = value;
                using var child = new Child(start);
                var (output, error) = await child.WaitForExitAsync(1, ct);
                if (namesVariable)
                {
                    Assert.Contains(variable, error);
                }
                Assert.Contains(hint, error);
                Assert.DoesNotContain("secret", output + error);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static async Task<string> InstallAsync(DirectoryInfo directory, CancellationToken ct, [CallerFilePath] string source = "")
    {
        var root = Path.GetFullPath("../..", Path.GetDirectoryName(source)!);
        var feed = directory.CreateSubdirectory("feed").FullName;
        // The test project's restore has already populated the NuGet cache. Keep the pack offline.
        var pack = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = root,
            ArgumentList = { "pack", "src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj", "-c", "Release", "-o", feed,
                "--disable-build-servers", "--artifacts-path", Path.Combine(directory.FullName, "artifacts"), $"-p:RestoreSources={feed}" }
        };
        using (var build = new Child(pack))
        {
            await build.WaitForExitAsync(0, ct);
        }

        var package = Directory.GetFiles(feed, "ServiceBusLite.*.nupkg").Single();
        using (var archive = ZipFile.OpenRead(package))
        {
            var entries = archive.Entries.Select(entry => entry.FullName).ToArray();
            Assert.Contains("tools/net11.0/any/ServiceBusLite.Tool.dll", entries);
            Assert.Contains("tools/net11.0/any/ServiceBusLite.Native.dll", entries);
            Assert.Contains("tools/net11.0/any/DotnetToolSettings.xml", entries);
            Assert.DoesNotContain(entries, entry => entry.EndsWith("/Amqp.Net.dll", StringComparison.OrdinalIgnoreCase));
            Assert.DoesNotContain(entries, entry => entry.Contains("ServiceBusLite.Explorer", StringComparison.OrdinalIgnoreCase));
            Assert.DoesNotContain(entries, entry => entry.EndsWith("/ServiceBusLite.dll", StringComparison.OrdinalIgnoreCase));
            using var settings = new StreamReader(archive.GetEntry("tools/net11.0/any/DotnetToolSettings.xml")!.Open());
            Assert.Contains("Name=\"servicebus-lite\"", await settings.ReadToEndAsync(ct));
        }

        var install = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = directory.FullName,
            ArgumentList = { "tool", "install", "ServiceBusLite", "--version",
                Path.GetFileNameWithoutExtension(package)["ServiceBusLite.".Length..], "--source", feed, "--tool-path", "tools" },
            Environment =
            {
                ["DOTNET_CLI_HOME"] = directory.FullName,
                ["DOTNET_GENERATE_ASPNET_CERTIFICATE"] = "false",
                ["NUGET_PACKAGES"] = Path.Combine(directory.FullName, "packages")
            }
        };
        using var installer = new Child(install);
        await installer.WaitForExitAsync(0, ct);
        return Path.Combine(directory.FullName, "tools", OperatingSystem.IsWindows() ? "servicebus-lite.exe" : "servicebus-lite");
    }

    private static (int, int, int, int) FreePorts()
    {
        using var a = new TcpListener(IPAddress.Loopback, 0);
        using var b = new TcpListener(IPAddress.Loopback, 0);
        using var c = new TcpListener(IPAddress.Loopback, 0);
        using var d = new TcpListener(IPAddress.Loopback, 0);
        return (Reserve(a), Reserve(b), Reserve(c), Reserve(d));

        static int Reserve(TcpListener listener)
        {
            listener.Start();
            return ((IPEndPoint)listener.LocalEndpoint).Port;
        }
    }

    private static ProcessStartInfo Broker(string tool, string directory, int amqp, int admin)
    {
        var start = new ProcessStartInfo(tool) { WorkingDirectory = directory };
        if (OperatingSystem.IsWindows())
        {
            start.CreateNewProcessGroup = true;
        }

        foreach (var key in start.Environment.Keys.Where(k => k.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase)).ToArray())
        {
            start.Environment.Remove(key);
        }

        start.Environment["SERVICEBUSLITE_AMQP_PORT"] = amqp.ToString(System.Globalization.CultureInfo.InvariantCulture);
        start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = admin.ToString(System.Globalization.CultureInfo.InvariantCulture);
        return start;
    }

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static async Task SendAsync(int port, string queue, string body, CancellationToken ct)
    {
        await using var client = new ServiceBusClient(ConnectionString(port));
        await using var sender = client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage(body), ct);
    }

    private static async Task ReceiveAsync(int port, string queue, string body, CancellationToken ct)
    {
        await using var client = new ServiceBusClient(ConnectionString(port));
        await using var receiver = client.CreateReceiver(queue);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(message);
        Assert.Equal(body, message.Body.ToString());
        await receiver.CompleteMessageAsync(message, ct);
    }

    private sealed class Child : IDisposable
    {
        private readonly Process _process;
        private readonly Task<string> _output;
        private readonly Task<string> _error;

        public Child(ProcessStartInfo start)
        {
            start.RedirectStandardOutput = start.RedirectStandardError = true;
            _process = Process.Start(start)!;
            _output = _process.StandardOutput.ReadToEndAsync();
            _error = _process.StandardError.ReadToEndAsync();
        }

        public async Task<(string Output, string Error)> WaitForExitAsync(int expected, CancellationToken ct)
        {
            await _process.WaitForExitAsync(ct);
            var output = await _output.WaitAsync(ct);
            var error = await _error.WaitAsync(ct);
            Assert.True(_process.ExitCode == expected, output + error);
            return (output, error);
        }

        public async Task WaitForHealthAsync(int port, CancellationToken ct)
        {
            using var http = new HttpClient();
            while (!_process.HasExited)
            {
                try
                {
                    using var response = await http.GetAsync($"http://127.0.0.1:{port}/health", ct);
                    if (response.StatusCode == HttpStatusCode.OK)
                    {
                        Assert.Contains("\"ready\":true", await response.Content.ReadAsStringAsync(ct));
                        return;
                    }
                    Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
                }
                catch (HttpRequestException ex) when (ex.InnerException is SocketException) { }
                await Task.Delay(100, ct);
            }
            Assert.Fail(await _output.WaitAsync(ct) + await _error.WaitAsync(ct));
        }

        public async Task<(string Output, string Error)> StopAsync(CancellationToken ct)
        {
            Assert.False(_process.HasExited);
            if (OperatingSystem.IsWindows())
            {
                // CTRL_BREAK targets only this process group. Headless Windows runners may have no console.
                if (!GenerateConsoleCtrlEvent(1, _process.Id))
                {
                    _process.Kill();
                    await _process.WaitForExitAsync(ct);
                    return (await _output.WaitAsync(ct), await _error.WaitAsync(ct));
                }
            }
            else
            {
                Assert.Equal(0, Kill(_process.Id, 15)); // SIGTERM
            }
            return await WaitForExitAsync(0, ct);
        }

        [DllImport("kernel32.dll")]
        private static extern bool GenerateConsoleCtrlEvent(int ctrlEvent, int processGroup);

        [DllImport("libc", EntryPoint = "kill")]
        private static extern int Kill(int processId, int signal);

        public void Dispose()
        {
            if (!_process.HasExited)
            {
                _process.Kill(entireProcessTree: true);
                _process.WaitForExit();
            }
            _process.Dispose();
        }
    }
}

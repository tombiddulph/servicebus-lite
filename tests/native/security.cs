#:property PublishAot=false
#:package Azure.Messaging.ServiceBus@7.21.0

using System.Diagnostics; using System.Globalization; using System.Net; using System.Net.Sockets;
using System.Security.Cryptography; using System.Security.Cryptography.X509Certificates; using Azure.Messaging.ServiceBus;

if (args.Length != 1 || !File.Exists(args[0]))
{
    Console.Error.WriteLine("Usage: security.cs /path/to/ServiceBusLite.Native");
    return 2;
}
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(60));
try
{
    await RunAsync(Path.GetFullPath(args[0]), deadline.Token);
    Console.WriteLine("PASS native TLS/SAS security black box");
    return 0;
}
catch (Exception ex) { Console.Error.WriteLine($"FAIL {ex.GetType().Name}: {ex.Message}"); return 1; }

static async Task RunAsync(string executable, CancellationToken ct)
{
    var sandbox = Directory.CreateTempSubdirectory("sbl-security-");
    Process? broker = null;
    try
    {
        int adminPort = FreePort(), amqpPort = FreePort();
        if (adminPort == amqpPort) { throw new InvalidOperationException("Loopback port allocation collided."); }
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder(); names.AddDnsName("localhost"); names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
        string certPath = Path.Combine(sandbox.FullName, "tls.pem");
        string policyPath = Path.Combine(sandbox.FullName, "policies.json");
        File.WriteAllText(certPath, certificate.ExportCertificatePem() + "\n" + key.ExportPkcs8PrivateKeyPem());
        string fullKey = NewKey(), sendKey = NewKey(), listenKey = NewKey();
        File.WriteAllText(policyPath, $$"""{"Policies":[{"Name":"full","Key":"{{fullKey}}","Rights":["Manage","Send","Listen"]},{"Name":"send-only","Key":"{{sendKey}}","Rights":["Send"]},{"Name":"listen-only","Key":"{{listenKey}}","Rights":["Listen"]}]}""");
        broker = StartBroker(executable, sandbox.FullName, amqpPort, adminPort, certPath, policyPath);
        await WaitReadyAsync(broker, adminPort, ct);
        Exception? failure = null;
        try
        {
            // Negative cases first; every connection is fresh and isolated.
            await ExpectUnauthorizedAsync("send-only cannot listen", Client(amqpPort, "send-only", sendKey, certificate), listen: true, ct);
            await ExpectUnauthorizedAsync("listen-only cannot send", Client(amqpPort, "listen-only", listenKey, certificate), listen: false, ct);
            await ExpectUnauthorizedAsync("bad key cannot send", Client(amqpPort, "full", NewKey(), certificate), listen: false, ct);
            await ExpectUnauthorizedAsync("bad key cannot listen", Client(amqpPort, "full", NewKey(), certificate), listen: true, ct);
            Console.WriteLine("PASS negative: missing rights and bad credentials rejected on isolated connections");
            // Kept strict for final native queue integration.
            await ExpectValidSendListenAsync(Client(amqpPort, "full", fullKey, certificate), ct);
            Console.WriteLine("PASS positive: valid TLS/SAS send and listen");
        }
        catch (Exception ex) { failure = ex; }
        await StopBrokerAsync(broker);
        sandbox.Delete(recursive: true);
        if (Directory.Exists(sandbox.FullName)) { throw new InvalidOperationException("Temporary folder was not removed."); }
        Console.WriteLine("PASS teardown: SIGTERM exit 0 and temporary files removed");
        if (failure is not null) { throw failure; }
    }
    finally
    {
        if (broker is not null)
        {
            try { if (!broker.HasExited) { broker.Kill(entireProcessTree: true); broker.WaitForExit(5000); } }
            catch (Exception) { }
            broker.Dispose();
        }
        if (Directory.Exists(sandbox.FullName)) { sandbox.Delete(recursive: true); }
    }
}

static ServiceBusClient Client(int port, string policy, string key, X509Certificate2 certificate) => new(
    $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName={policy};SharedAccessKey={key};",
    new ServiceBusClientOptions { CustomEndpointAddress = new Uri($"amqps://127.0.0.1:{port}"), RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(5) }, CertificateValidationCallback = (_, remote, _, _) => remote is not null && remote.GetRawCertData().AsSpan().SequenceEqual(certificate.RawData) });

static async Task ExpectUnauthorizedAsync(string scenario, ServiceBusClient client, bool listen, CancellationToken ct)
{
    await using (client)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        if (listen)
        {
            await using var receiver = client.CreateReceiver("native-smoke");
            await RequireUnauthorizedAsync(scenario, () => receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2), timeout.Token));
        }
        else
        {
            await using var sender = client.CreateSender("native-smoke");
            await RequireUnauthorizedAsync(scenario, () => sender.SendMessageAsync(new ServiceBusMessage("denied"), timeout.Token));
        }
    }
}

static async Task RequireUnauthorizedAsync(string scenario, Func<Task> operation)
{
    try { await operation(); }
    catch (UnauthorizedAccessException) { return; }
    catch (OperationCanceledException) { throw new TimeoutException($"{scenario}: timed out."); }
    catch (Exception ex) when (ex is not InvalidOperationException) { throw new InvalidOperationException($"{scenario}: expected UnauthorizedAccessException, got {ex.GetType().Name}."); }
    throw new InvalidOperationException($"{scenario}: operation unexpectedly succeeded.");
}

static async Task ExpectValidSendListenAsync(ServiceBusClient client, CancellationToken ct)
{
    await using (client)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(15));
        try
        {
            await using var sender = client.CreateSender("native-smoke");
            await using var receiver = client.CreateReceiver("native-smoke");
            await sender.SendMessageAsync(new ServiceBusMessage("security-roundtrip"), timeout.Token);
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
            if (message is null || message.Body.ToString() != "security-roundtrip") { throw new InvalidOperationException("Valid send/listen did not return the sent message."); }
            await receiver.CompleteMessageAsync(message, timeout.Token);
        }
        catch (OperationCanceledException) { throw new TimeoutException("Valid send/listen timed out."); }
        catch (ServiceBusException ex) { throw new InvalidOperationException($"Valid send/listen failed: {ex.Reason}."); }
        catch (Exception ex) when (ex is not InvalidOperationException) { throw new InvalidOperationException($"Valid send/listen failed: {ex.GetType().Name}."); }
    }
}

static Process StartBroker(string executable, string sandbox, int amqpPort, int adminPort, string certPath, string policyPath)
{
    var start = new ProcessStartInfo(executable)
    {
        WorkingDirectory = sandbox, UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true
    };
    start.Environment.Clear();
    foreach (var variable in new[] { "PATH", "DOTNET_ROOT", "LANG", "LD_LIBRARY_PATH" }) { if (Environment.GetEnvironmentVariable(variable) is { } value) { start.Environment[variable] = value; } }
    start.Environment["HOME"] = start.Environment["TMPDIR"] = sandbox;
    start.Environment["SERVICEBUSLITE_AMQP_PORT"] = amqpPort.ToString(CultureInfo.InvariantCulture);
    start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = adminPort.ToString(CultureInfo.InvariantCulture);
    start.Environment["SERVICEBUSLITE_METADATA_PATH"] = Path.Combine(sandbox, "broker.db");
    start.Environment["SERVICEBUSLITE_TLS_CERT_PATH"] = certPath;
    start.Environment["SERVICEBUSLITE_SAS_POLICIES_PATH"] = policyPath;
    start.Environment["SERVICEBUSLITE_SAS_NAMESPACE_HOST"] = "127.0.0.1";
    start.ArgumentList.Add("--listener-smoke");
    var broker = Process.Start(start)!;
    _ = broker.StandardOutput.BaseStream.CopyToAsync(Stream.Null);
    _ = broker.StandardError.BaseStream.CopyToAsync(Stream.Null);
    return broker;
}

static async Task WaitReadyAsync(Process broker, int adminPort, CancellationToken ct)
{
    using var http = new HttpClient(new HttpClientHandler { UseProxy = false, AllowAutoRedirect = false })
    {
        BaseAddress = new Uri($"http://127.0.0.1:{adminPort}/"), Timeout = TimeSpan.FromSeconds(2)
    };
    var watch = Stopwatch.StartNew();
    while (watch.Elapsed < TimeSpan.FromSeconds(15))
    {
        ct.ThrowIfCancellationRequested();
        if (broker.HasExited) { throw new InvalidOperationException($"Native broker exited early with code {broker.ExitCode}."); }
        try
        {
            using var response = await http.GetAsync("health", ct);
            if (response.StatusCode == HttpStatusCode.OK && await response.Content.ReadAsStringAsync(ct) == """{"status":"listener"}""") { return; }
        }
        catch (HttpRequestException) when (!ct.IsCancellationRequested) { }
        catch (TaskCanceledException) when (!ct.IsCancellationRequested) { }
        await Task.Delay(50, ct);
    }
    throw new TimeoutException("Native broker readiness timed out.");
}

static async Task StopBrokerAsync(Process broker)
{
    if (!broker.HasExited)
    {
        using var signal = Process.Start("kill", ["-TERM", broker.Id.ToString(CultureInfo.InvariantCulture)])!;
        await signal.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(3));
        try { await broker.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10)); }
        catch (TimeoutException) { broker.Kill(entireProcessTree: true); throw new TimeoutException("Native broker did not stop on SIGTERM."); }
    }
    if (broker.ExitCode != 0) { throw new InvalidOperationException($"Native broker exited with code {broker.ExitCode}."); }
}

static int FreePort()
{
    using var listener = new TcpListener(IPAddress.Loopback, 0);
    listener.Start();
    return ((IPEndPoint)listener.LocalEndpoint).Port;
}

static string NewKey() => Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));

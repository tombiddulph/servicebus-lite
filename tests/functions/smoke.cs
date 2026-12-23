#:package Azure.Messaging.ServiceBus@7.21.0

using System.Diagnostics;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

const string azuriteImage = "mcr.microsoft.com/azure-storage/azurite@sha256:c26024d62bf4a5b88a40968afd217234c00e1fc9a4790dc6105d1ca7979f6eec";
const string aliasConnection = "Endpoint=sb://messaging;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
const string storageConnection = "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://azurite:10000/devstoreaccount1;QueueEndpoint=http://azurite:10001/devstoreaccount1;TableEndpoint=http://azurite:10002/devstoreaccount1;";

if (!File.Exists("src/ServiceBusLite.Native/ServiceBusLite.Native.csproj") || !File.Exists("tests/functions/Config.json"))
{
    Console.Error.WriteLine("Run from the repository root: dotnet run --file tests/functions/smoke.cs -c Release");
    return 2;
}

var run = Guid.NewGuid().ToString("N")[..12];
var ownerLabel = $"sbl-functions.run={run}";
var prefix = $"sbl-functions-{run}";
var network = $"{prefix}-net";
var brokerName = $"{prefix}-broker";
var azuriteName = $"{prefix}-azurite";
var hostName = $"{prefix}-host";
var functionImage = $"sbl-functions:functions-{run}";
var brokerImage = $"servicebus-lite:functions-{run}";
var configPath = Path.GetFullPath("tests/functions/Config.json");
var probeCount = 0;
var stage = "prerequisites";
var failed = false;
var cleanupErrors = new List<string>();
var functionImageBuilt = false;
var brokerImageBuilt = false;
var networkCreated = false;
using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(5));
var token = deadline.Token;

try
{
    Console.WriteLine($"Functions workflow {run} ({await Docker("docker info", ["info", "--format", "{{.OSType}}/{{.Architecture}}"], TimeSpan.FromSeconds(15))})");
    var (sdkExit, sdkVersion, sdkError, sdkTimedOut) = await RunAsync("dotnet", ["--version"], TimeSpan.FromSeconds(15), token);
    Check(!sdkTimedOut && sdkExit == 0, $"dotnet --version failed: {sdkError}");
    Console.WriteLine($"SDK {sdkVersion.Trim()}");

    stage = "build function image";
    await Docker($"build {functionImage}", ["build", "--quiet", "-t", functionImage, "tests/functions"], TimeSpan.FromMinutes(5));
    functionImageBuilt = true;

    stage = "build broker image";
    await Docker($"build {brokerImage}", ["build", "--quiet", "-t", brokerImage, "."], TimeSpan.FromMinutes(5));
    brokerImageBuilt = true;

    stage = "create private network";
    // Docker 29 does not publish host ports on --internal networks, so use an isolated user-defined network.
    await Docker("network create", ["network", "create", "--label", ownerLabel, network], TimeSpan.FromSeconds(15));
    networkCreated = true;

    stage = "start Azurite";
    await Docker("start Azurite", [
        "run", "-d", "--name", azuriteName, "--label", ownerLabel,
        "--network", network, "--network-alias", "azurite",
        azuriteImage, "azurite", "--blobHost", "0.0.0.0", "--queueHost", "0.0.0.0",
        "--tableHost", "0.0.0.0", "--skipApiVersionCheck", "--loose"], TimeSpan.FromSeconds(20));
    await WaitUntilAsync(async () =>
            (await Docker("Azurite logs", ["logs", azuriteName], TimeSpan.FromSeconds(10))).Contains("successfully listening", StringComparison.OrdinalIgnoreCase),
        TimeSpan.FromSeconds(15), "Azurite readiness", token);

    stage = "start broker";
    await Docker("start broker", [
        "run", "-d", "--name", brokerName, "--label", ownerLabel,
        "--network", network, "--network-alias", "messaging",
        "-e", "SERVICEBUSLITE_CONTAINER_BIND=true",
        "-e", "SERVICEBUSLITE_ADMIN_ALIAS=messaging",
        "-e", "SERVICEBUSLITE_CONFIG_PATH=/app/Config.json",
        "-v", $"{configPath}:/app/Config.json:ro",
        "-p", "127.0.0.1::5672", "-p", "127.0.0.1::5300", brokerImage], TimeSpan.FromSeconds(20));
    var adminAddress = await HostPort(brokerName, "5300/tcp");
    var amqpAddress = await HostPort(brokerName, "5672/tcp");

    stage = "wait for broker readiness";
    using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
    await WaitUntilAsync(async () =>
    {
        try
        {
            using var response = await http.GetAsync($"http://{adminAddress}/health", token);
            return response.IsSuccessStatusCode && (await response.Content.ReadAsStringAsync(token)) == "{\"ready\":true}";
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException) { return false; }
    }, TimeSpan.FromSeconds(20), "broker /health", token);
    Console.WriteLine($"Broker ready on host loopback {amqpAddress} (AMQP) and {adminAddress} (HTTP).");

    stage = "verify broker administration and configured mixed-case entities";
    var admin = new ServiceBusAdministrationClient(Connection(adminAddress));
    var ordersProperties = (await admin.GetQueueAsync("Orders", token)).Value;
    Check(ordersProperties.Name == "Orders" && ordersProperties.MaxDeliveryCount == 3,
        $"Unexpected Orders configuration: {ordersProperties.Name}/{ordersProperties.MaxDeliveryCount}");
    var eventsProperties = (await admin.GetSubscriptionAsync("Events", "MixedCaseSub", token)).Value;
    Check(eventsProperties.TopicName == "Events" && eventsProperties.SubscriptionName == "MixedCaseSub" &&
        eventsProperties.MaxDeliveryCount == 3,
        $"Unexpected Events/MixedCaseSub configuration: {eventsProperties.TopicName}/{eventsProperties.SubscriptionName}/{eventsProperties.MaxDeliveryCount}");
    Check((await admin.QueueExistsAsync("Receipts", token)).Value, "Receipts queue is missing.");

    stage = "start Functions host";
    await Docker("start Functions host", [
        "run", "-d", "--name", hostName, "--label", ownerLabel,
        "--network", network, "--network-alias", "functions",
        "-e", $"ServiceBus={aliasConnection}",
        "-e", $"AzureWebJobsStorage={storageConnection}",
        "-e", "FUNCTIONS_WORKER_RUNTIME=dotnet-isolated",
        "-p", "127.0.0.1::80", functionImage], TimeSpan.FromSeconds(20));
    var functionAddress = await HostPort(hostName, "80/tcp");
    await WaitForHostAsync(functionAddress, http, token);
    Console.WriteLine($"Functions host ready on host loopback {functionAddress}.");

    await using var client = new ServiceBusClient(Connection(amqpAddress));

    stage = "send initial queue and topic messages from another container";
    var initialExpected = new Dictionary<string, ExpectedReceipt>
    {
        ["order-success"] = new("Orders", [(1, "completed")]),
        ["order-transient"] = new("Orders", [(1, "abandoned"), (2, "completed")]),
        ["order-poison"] = new("Orders", [(1, "abandoned"), (2, "abandoned"), (3, "abandoned")]),
        ["event-success"] = new("Events/Subscriptions/MixedCaseSub", [(1, "completed")]),
        ["event-transient"] = new("Events/Subscriptions/MixedCaseSub", [(1, "abandoned"), (2, "completed")]),
        ["event-poison"] = new("Events/Subscriptions/MixedCaseSub", [(1, "abandoned"), (2, "abandoned"), (3, "abandoned")])
    };
    await Probe(token,
        "queue:orders:order-success:success",
        "queue:orders:order-transient:transient",
        "queue:orders:order-poison:poison",
        "topic:events:event-success:success",
        "topic:events:event-transient:transient",
        "topic:events:event-poison:poison");

    stage = "verify initial receipts, settlements and dead letters";
    await WaitForReceiptLogsAsync([
        ("order-success", 1), ("order-transient", 2), ("order-poison", 3),
        ("event-success", 1), ("event-transient", 2), ("event-poison", 3)
    ], token);
    var initialReceipts = await ReceiveReceiptsAsync(client, initialExpected, token);
    ValidateReceipts(initialReceipts, initialExpected, "initial");
    await VerifyEmptyAsync(client, "Orders", null, token);
    await VerifyEmptyAsync(client, "Events", "MixedCaseSub", token);
    await VerifyDeadLetterAsync(client, "Orders", null, "order-poison", token);
    await VerifyDeadLetterAsync(client, "Events", "MixedCaseSub", "event-poison", token);
    Console.WriteLine($"Initial phase: {initialReceipts.Count} deliveries verified (queue + mixed-case subscription, retry and DLQ).");

    stage = "stop Functions host for restart";
    var hostStop = await TimedAsync(() => Docker("stop Functions host", ["stop", "--time", "20", hostName], TimeSpan.FromSeconds(25)));
    Check((await Docker("host running state", ["inspect", "-f", "{{.State.Running}}", hostName], TimeSpan.FromSeconds(10))) == "false",
        "Functions host did not stop.");
    Console.WriteLine($"Functions host stopped in {hostStop.TotalSeconds:F1}s.");

    stage = "send restart messages while Functions host is stopped";
    await Probe(token,
        "queue:orders:order-restart:success",
        "topic:events:event-restart:success");

    stage = "verify messages are pending while Functions host is stopped";
    await VerifyPeekAsync(client, "Orders", null, "order-restart", token);
    await VerifyPeekAsync(client, "Events", "MixedCaseSub", "event-restart", token);
    await VerifyEmptyAsync(client, "Receipts", null, token);

    stage = "restart Functions host";
    await Docker("start Functions host", ["start", hostName], TimeSpan.FromSeconds(20));
    functionAddress = await HostPort(hostName, "80/tcp");
    await WaitForHostAsync(functionAddress, http, token);
    Console.WriteLine($"Functions host restarted on host loopback {functionAddress}.");

    stage = "verify restart receipts";
    await WaitForReceiptLogsAsync([("order-restart", 1), ("event-restart", 1)], token);
    var restartExpected = new Dictionary<string, ExpectedReceipt>
    {
        ["order-restart"] = new("Orders", [(1, "completed")]),
        ["event-restart"] = new("Events/Subscriptions/MixedCaseSub", [(1, "completed")])
    };
    var restartReceipts = await ReceiveReceiptsAsync(client, restartExpected, token);
    ValidateReceipts(restartReceipts, restartExpected, "restart");
    await VerifyEmptyAsync(client, "Orders", null, token);
    await VerifyEmptyAsync(client, "Events", "MixedCaseSub", token);
    await VerifyEmptyAsync(client, "Receipts", null, token);
    Console.WriteLine($"Restart phase: {restartReceipts.Count} pending deliveries verified after host restart.");

    stage = "shutdown Functions host";
    var finalHostStop = await TimedAsync(() => Docker("stop Functions host", ["stop", "--time", "15", hostName], TimeSpan.FromSeconds(20)));
    var hostExit = await Docker("host exit code", ["inspect", "-f", "{{.State.ExitCode}}", hostName], TimeSpan.FromSeconds(10));
    Check(hostExit == "0", $"Functions host did not exit cleanly on SIGTERM (exit {hostExit}).");
    Console.WriteLine($"Functions host shutdown in {finalHostStop.TotalSeconds:F1}s (exit {hostExit}).");

    stage = "shutdown broker";
    var brokerStop = await TimedAsync(() => Docker("stop broker", ["stop", "--time", "15", brokerName], TimeSpan.FromSeconds(20)));
    var brokerExit = await Docker("broker exit code", ["inspect", "-f", "{{.State.ExitCode}}", brokerName], TimeSpan.FromSeconds(10));
    Check(brokerExit == "0", $"Broker did not exit cleanly on SIGTERM (exit {brokerExit}).");
    Console.WriteLine($"Broker shutdown in {brokerStop.TotalSeconds:F1}s (exit {brokerExit}).");

    Console.WriteLine("Functions isolated Docker smoke: OK");
}
catch (Exception ex)
{
    failed = true;
    Console.Error.WriteLine($"FAILED at [{stage}]: {ex.Message}");
    await DumpEvidenceAsync(ownerLabel, stage);
}
finally
{
    stage = "cleanup";
    var names = new List<string>();
    try
    {
        var listed = await Docker("list owned containers", ["ps", "-aq", "--filter", $"label={ownerLabel}"], TimeSpan.FromSeconds(10));
        names.AddRange(listed.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
    }
    catch (Exception ex) { cleanupErrors.Add($"list containers: {ex.Message}"); }
    foreach (var name in names)
    {
        try { await Docker("remove container", ["rm", "-f", name], TimeSpan.FromSeconds(15)); }
        catch (Exception ex) { cleanupErrors.Add($"remove {name}: {ex.Message}"); }
    }
    if (networkCreated)
    {
        try { await Docker("remove network", ["network", "rm", network], TimeSpan.FromSeconds(15)); }
        catch (Exception ex) { cleanupErrors.Add($"remove network {network}: {ex.Message}"); }
    }
    if (brokerImageBuilt)
    {
        try { await Docker("remove broker image", ["image", "rm", brokerImage], TimeSpan.FromSeconds(20)); }
        catch (Exception ex) { cleanupErrors.Add($"remove image {brokerImage}: {ex.Message}"); }
    }
    if (functionImageBuilt)
    {
        try { await Docker("remove function image", ["image", "rm", functionImage], TimeSpan.FromSeconds(20)); }
        catch (Exception ex) { cleanupErrors.Add($"remove image {functionImage}: {ex.Message}"); }
    }
    foreach (var error in cleanupErrors)
    {
        Console.Error.WriteLine($"CLEANUP_FAILED: {error}");
    }

    if (cleanupErrors.Count > 0)
    {
        failed = true;
    }
}

return failed ? 1 : 0;

async Task WaitForHostAsync(string address, HttpClient http, CancellationToken cancellationToken)
{
    await WaitUntilAsync(async () =>
    {
        if ((await Docker("host running state", ["inspect", "-f", "{{.State.Running}}", hostName], TimeSpan.FromSeconds(10))) != "true")
        {
            throw new InvalidOperationException("Functions host exited before becoming ready.");
        }

        try
        {
            using var response = await http.GetAsync($"http://{address}/", cancellationToken);
            if (!response.IsSuccessStatusCode)
            {
                return false;
            }

            var body = await response.Content.ReadAsStringAsync(cancellationToken);
            if (!body.Contains("up and running", StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException) { return false; }
        var logs = await Docker("host logs", ["logs", hostName], TimeSpan.FromSeconds(10));
        return logs.Contains("Host started", StringComparison.Ordinal);
    }, TimeSpan.FromSeconds(30), "Functions host startup", cancellationToken);
}

async Task<string> Probe(CancellationToken cancellationToken, params string[] specs)
{
    var name = $"{prefix}-probe-{++probeCount}";
    var arguments = new List<string> {
        "run", "--rm", "--name", name, "--label", ownerLabel, "--network", network,
        "-e", $"ServiceBus={aliasConnection}", "--entrypoint", "dotnet", functionImage,
        "/app/probe/Probe.dll", "send"
    };
    arguments.AddRange(specs);
    try
    {
        var output = await Docker("probe container send", arguments, TimeSpan.FromSeconds(30), cancellationToken);
        var sent = output.Split('\n', StringSplitOptions.RemoveEmptyEntries).Count(line => line.StartsWith("SENT ", StringComparison.Ordinal));
        Check(sent == specs.Length, $"Probe reported {sent} sends, expected {specs.Length}.");
        Console.WriteLine($"Probe container sent {sent} messages via network alias.");
        return output;
    }
    finally
    {
        await TryDocker(["rm", "-f", name], TimeSpan.FromSeconds(10));
    }
}

async Task WaitForReceiptLogsAsync((string Id, int Count)[] expected, CancellationToken cancellationToken)
{
    await WaitUntilAsync(async () =>
    {
        var logs = await Docker("host logs", ["logs", hostName], TimeSpan.FromSeconds(10));
        return expected.All(item => CountOccurrences(logs, $"id={item.Id} delivery=") >= item.Count);
    }, TimeSpan.FromSeconds(20), "expected function attempts", cancellationToken);
}

async Task<List<ReceiptRecord>> ReceiveReceiptsAsync(ServiceBusClient client, Dictionary<string, ExpectedReceipt> expected, CancellationToken cancellationToken)
{
    var received = new List<ReceiptRecord>();
    var end = DateTime.UtcNow + TimeSpan.FromSeconds(30);
    while (DateTime.UtcNow < end)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await using var receiver = client.CreateReceiver("Receipts");
        var messages = await receiver.ReceiveMessagesAsync(50, TimeSpan.FromSeconds(1), cancellationToken);
        foreach (var message in messages)
        {
            var body = message.Body.ToString();
            ReceiptRecord receipt;
            try
            {
                using var document = JsonDocument.Parse(body);
                var root = document.RootElement;
                receipt = new ReceiptRecord(
                    root.GetProperty("source").GetString() ?? "",
                    root.GetProperty("originalMessageId").GetString(),
                    root.GetProperty("deliveryCount").GetInt32(),
                    root.GetProperty("action").GetString() ?? "");
            }
            catch (Exception ex) when (ex is JsonException or KeyNotFoundException or InvalidOperationException)
            {
                throw new InvalidOperationException($"Malformed receipt body: {body}", ex);
            }
            received.Add(receipt);
            await receiver.CompleteMessageAsync(message, cancellationToken);
        }
        if (Complete(received, expected))
        {
            return received;
        }
    }
    throw new InvalidOperationException($"Timed out waiting for receipts. Expected {expected.Count} message IDs, observed {Describe(received)}.");
}

static bool Complete(List<ReceiptRecord> received, Dictionary<string, ExpectedReceipt> expected) =>
    expected.All(pair => received.Count(r => r.OriginalMessageId == pair.Key) >= pair.Value.Steps.Length);

void ValidateReceipts(List<ReceiptRecord> receipts, Dictionary<string, ExpectedReceipt> expected, string phase)
{
    var groups = receipts.GroupBy(r => r.OriginalMessageId ?? "", StringComparer.Ordinal)
        .ToDictionary(g => g.Key, g => g.OrderBy(r => r.DeliveryCount).ToArray(), StringComparer.Ordinal);
    foreach (var key in groups.Keys)
    {
        Check(expected.ContainsKey(key), $"{phase}: unexpected receipt for '{key}'.");
    }

    foreach (var (id, wanted) in expected)
    {
        Check(groups.TryGetValue(id, out var actual), $"{phase}: missing receipt for '{id}'.");
        Check(actual!.Length == wanted.Steps.Length, $"{phase}: '{id}' expected {wanted.Steps.Length} deliveries, observed {Describe(actual)}.");
        for (var i = 0; i < wanted.Steps.Length; i++)
        {
            Check(actual[i].Source == wanted.Source && actual[i].DeliveryCount == wanted.Steps[i].DeliveryCount &&
                actual[i].Action == wanted.Steps[i].Action,
                $"{phase}: '{id}' delivery {i + 1} expected {wanted.Source}/delivery {wanted.Steps[i].DeliveryCount}/{wanted.Steps[i].Action}, observed {Describe(actual)}.");
        }
    }
    Check(receipts.Count == expected.Values.Sum(e => e.Steps.Length),
        $"{phase}: expected {expected.Values.Sum(e => e.Steps.Length)} deliveries, observed {Describe(receipts)}.");
}

async Task VerifyEmptyAsync(ServiceBusClient client, string entity, string? subscription, CancellationToken cancellationToken)
{
    await WaitUntilAsync(async () =>
    {
        await using var receiver = subscription is null ? client.CreateReceiver(entity) : client.CreateReceiver(entity, subscription);
        return await receiver.PeekMessageAsync(cancellationToken: cancellationToken) is null;
    }, TimeSpan.FromSeconds(8), $"{entity}{(subscription is null ? "" : "/Subscriptions/" + subscription)} is empty", cancellationToken);
}

async Task VerifyPeekAsync(ServiceBusClient client, string entity, string? subscription, string expectedId, CancellationToken cancellationToken)
{
    await WaitUntilAsync(async () =>
    {
        await using var receiver = subscription is null ? client.CreateReceiver(entity) : client.CreateReceiver(entity, subscription);
        var message = await receiver.PeekMessageAsync(cancellationToken: cancellationToken);
        if (message is null)
        {
            return false;
        }

        Check(message.MessageId == expectedId, $"Expected pending '{expectedId}' on {entity}, observed '{message.MessageId}'.");
        return true;
    }, TimeSpan.FromSeconds(8), $"{entity} pending message {expectedId}", cancellationToken);
}

async Task VerifyDeadLetterAsync(ServiceBusClient client, string entity, string? subscription, string expectedId, CancellationToken cancellationToken)
{
    await using var receiver = subscription is null
        ? client.CreateReceiver(entity, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter })
        : client.CreateReceiver(entity, subscription, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
    var messages = await receiver.PeekMessagesAsync(4, cancellationToken: cancellationToken);
    Check(messages.Count == 1, $"{entity} DLQ expected 1 message, observed {messages.Count}.");
    var dead = messages[0];
    Check(dead.MessageId == expectedId, $"{entity} DLQ expected '{expectedId}', observed '{dead.MessageId}'.");
    Check(dead.DeadLetterReason == "MaxDeliveryCountExceeded",
        $"{entity} DLQ expected MaxDeliveryCountExceeded, observed '{dead.DeadLetterReason}'.");
    Check(dead.Body.ToString() == "poison", $"{entity} DLQ expected poison body.");
}

async Task DumpEvidenceAsync(string label, string failedStage)
{
    Console.Error.WriteLine($"--- failure evidence: stage={failedStage} ---");
    try
    {
        var containers = await Docker("evidence containers", ["ps", "-a", "--filter", $"label={label}", "--format", "{{.Names}} {{.Status}}"], TimeSpan.FromSeconds(10));
        foreach (var line in containers.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            Console.Error.WriteLine($"container: {line.Trim()}");
        }

        foreach (var line in containers.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            var container = line.Trim().Split(' ', 2)[0];
            try
            {
                var logs = await Docker($"logs {container}", ["logs", "--tail", "80", container], TimeSpan.FromSeconds(10));
                Console.Error.WriteLine($"--- {container} logs (tail 80) ---");
                foreach (var logLine in logs.Split('\n').TakeLast(80))
                {
                    Console.Error.WriteLine(logLine.Length <= 500 ? logLine : logLine[..500] + "…");
                }
            }
            catch (Exception ex) { Console.Error.WriteLine($"--- {container} logs unavailable: {ex.Message}"); }
        }
    }
    catch (Exception ex) { Console.Error.WriteLine($"Evidence collection failed: {ex.Message}"); }
}

async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan timeout, string description, CancellationToken cancellationToken)
{
    var end = DateTime.UtcNow + timeout;
    while (true)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (await condition())
        {
            return;
        }

        if (DateTime.UtcNow >= end)
        {
            throw new TimeoutException($"Timed out after {timeout.TotalSeconds:F0}s waiting for {description}.");
        }

        await Task.Delay(250, cancellationToken);
    }
}

async Task<string> HostPort(string container, string port)
{
    var value = await Docker("published port", ["port", container, port], TimeSpan.FromSeconds(10));
    var line = value.Split('\n', StringSplitOptions.RemoveEmptyEntries).FirstOrDefault()
        ?? throw new InvalidOperationException($"No published port {port} for {container}.");
    Check(line.StartsWith("127.0.0.1:", StringComparison.Ordinal), $"Port {port} is not bound to host loopback: {line}");
    return line.Trim();
}

async Task<TimeSpan> TimedAsync(Func<Task> action)
{
    var started = Stopwatch.GetTimestamp();
    await action();
    return Stopwatch.GetElapsedTime(started);
}

async Task<string> Docker(string name, IReadOnlyList<string> arguments, TimeSpan timeout, CancellationToken cancellationToken = default)
{
    var (exit, output, errors, timedOut) = await RunAsync("docker", arguments, timeout, cancellationToken);
    if (timedOut)
    {
        throw new TimeoutException($"{name} timed out after {timeout.TotalSeconds:F0}s.");
    }

    if (exit != 0)
    {
        var detail = (output + "\n" + errors).Trim();
        if (detail.Length > 4000)
        {
            detail = detail[..4000] + "…";
        }

        throw new InvalidOperationException($"{name} exited {exit}: {detail}");
    }
    return errors.Length == 0 ? output.Trim() : (output + "\n" + errors).Trim();
}

async Task TryDocker(string[] arguments, TimeSpan timeout)
{
    try { await RunAsync("docker", arguments, timeout, default); } catch { }
}

static async Task<(int Exit, string Output, string Errors, bool TimedOut)> RunAsync(
    string command, IReadOnlyList<string> arguments, TimeSpan timeout, CancellationToken cancellationToken)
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

    using var process = Process.Start(info) ?? throw new InvalidOperationException($"Could not start {command}.");
    var stdout = process.StandardOutput.ReadToEndAsync(CancellationToken.None);
    var stderr = process.StandardError.ReadToEndAsync(CancellationToken.None);
    using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
    timeoutSource.CancelAfter(timeout);
    var timedOut = false;
    try
    {
        await process.WaitForExitAsync(timeoutSource.Token);
    }
    catch (OperationCanceledException)
    {
        timedOut = !cancellationToken.IsCancellationRequested;
        try { process.Kill(entireProcessTree: true); } catch { }
        try { await process.WaitForExitAsync(CancellationToken.None); } catch { }
        cancellationToken.ThrowIfCancellationRequested();
    }
    return (process.ExitCode, await stdout, await stderr, timedOut);
}

static string Connection(string address) =>
    $"Endpoint=sb://{address};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

static string Describe(IEnumerable<ReceiptRecord> receipts) =>
    "[" + string.Join(", ", receipts.Select(r => $"{r.OriginalMessageId}:{r.DeliveryCount}:{r.Action}")) + "]";

static int CountOccurrences(string text, string value)
{
    var count = 0;
    var index = 0;
    while ((index = text.IndexOf(value, index, StringComparison.Ordinal)) >= 0) { count++; index += value.Length; }
    return count;
}

static void Check(bool condition, string message)
{
    if (!condition)
    {
        throw new InvalidOperationException(message);
    }
}

internal sealed record ReceiptRecord(string Source, string? OriginalMessageId, int DeliveryCount, string Action);

internal sealed record ExpectedReceipt(string Source, (int DeliveryCount, string Action)[] Steps);

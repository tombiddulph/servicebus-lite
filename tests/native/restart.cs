#:property PublishAot=false
#:package Azure.Messaging.ServiceBus

using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;
using System.Transactions;
using Azure.Messaging.ServiceBus;

if (args.Length is not (2 or 3) || args.Any(path => !File.Exists(path)))
{
    throw new ArgumentException("Expected the published broker and Explorer executables, optionally followed by a previous broker.");
}
var brokerPath = Path.GetFullPath(args[0]);
var explorerPath = Path.GetFullPath(args[1]);
var sandbox = Directory.CreateTempSubdirectory("sbl-restart-");
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(75));
var ct = deadline.Token;
using var http = new HttpClient(new HttpClientHandler { UseProxy = false, AllowAutoRedirect = false })
{
    Timeout = TimeSpan.FromSeconds(3)
};
var config = Path.Combine(sandbox.FullName, "Config.json");
try
{
    await File.WriteAllTextAsync(config, """
        {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
          {"Name":"orders"},{"Name":"sessions","Properties":{"RequiresSession":true}},
          {"Name":"forward","Properties":{"ForwardTo":"orders"}}],
          "Topics":[{"Name":"events","Subscriptions":[{"Name":"west","Rules":[
            {"Name":"western","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"region = 'west'"},
            "Action":{"SqlExpression":"SET routed = 'yes'"}}}]}]}]}]}}
        """, ct);
    await RunAsync(false);
    await RunAsync(true);
    Console.WriteLine("PASS native restart, transaction rollback/commit, forwarding, SQL routing, session state and separate Explorer");
}
finally
{
    sandbox.Delete(true);
}

async Task RunAsync(bool reopened)
{
    using var amqp = Reserve();
    using var admin = Reserve();
    using var ui = Reserve();
    int port = Port(amqp), adminPort = Port(admin), uiPort = Port(ui);
    var address = $"http://127.0.0.1:{adminPort}";
    var browser = $"http://127.0.0.1:{uiPort}";
    amqp.Stop();
    admin.Stop();
    var previous = !reopened && args.Length == 3;
    bool checkMetrics = !reopened && !previous;
    using var broker = Start(previous ? Path.GetFullPath(args[2]) : brokerPath, port, adminPort, uiPort,
        management: !previous, prometheus: checkMetrics);
    try
    {
        await ReadyAsync(broker, address);
        if (!reopened && !previous)
        {
            using var secondAmqp = Reserve();
            using var secondAdmin = Reserve();
            var otherAmqp = Port(secondAmqp);
            var otherAdmin = Port(secondAdmin);
            secondAmqp.Stop();
            secondAdmin.Stop();
            using var contender = Start(brokerPath, otherAmqp, otherAdmin, uiPort, management: false);
            try
            {
                await contender.WaitForExitAsync(ct).WaitAsync(TimeSpan.FromSeconds(5), ct);
                Require(contender.ExitCode == 1, "Expected exclusive SQLite ownership.");
            }
            finally { await StopAsync(contender); }
        }
        using var disabled = await http.GetAsync(address + "/$explorer/api/v1/namespace", ct);
        Require(disabled.StatusCode == HttpStatusCode.NotFound, "Broker exposed the JSON API.");
        await using var client = new ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(5) } });
        if (checkMetrics)
        {
            await VerifyStartupMetricsAsync(client, address);
        }
        if (!reopened)
        {
            await using var transactionSender = client.CreateSender("events");
            foreach (var commit in new[] { false, true })
            {
                using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
                await transactionSender.SendMessageAsync(new ServiceBusMessage(commit ? "kept" : "rolled-back")
                {
                    ApplicationProperties = { ["region"] = "west" }
                }, ct);
                if (commit) { scope.Complete(); }
            }
            await using var forward = client.CreateSender("forward");
            await forward.SendMessageAsync(new ServiceBusMessage("forwarded"), ct);
            await using var sessions = client.CreateSender("sessions");
            await sessions.SendMessageAsync(new ServiceBusMessage("session") { SessionId = "alpha" }, ct);
            await using var session = await client.AcceptSessionAsync("sessions", "alpha", cancellationToken: ct);
            await session.SetSessionStateAsync(BinaryData.FromString("state"), ct);
            if (previous)
            {
                // The previous process has no local IPC server. Verify its writes
                // through the new broker, after a clean stop and SQLite reopen.
                return;
            }
        }
        else
        {
            await using var receiver = client.CreateReceiver("events", "west");
            var routed = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Require(routed?.Body.ToString() == "kept" && routed.ApplicationProperties["routed"] is "yes",
                "Transaction or routing changed across restart.");
            await receiver.CompleteMessageAsync(routed!, ct);
            Require(await receiver.PeekMessageAsync(cancellationToken: ct) is null, "Unexpected second copy.");
            await using var session = await client.AcceptSessionAsync("sessions", "alpha", cancellationToken: ct);
            Require((await session.GetSessionStateAsync(ct))?.ToString() == "state", "Missing session state.");
            var item = await session.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Require(item?.Body.ToString() == "session", "Missing session delivery.");
            await session.CompleteMessageAsync(item!, ct);
        }
        ui.Stop();
        using var explorer = Start(explorerPath, port, adminPort, uiPort);
        try
        {
            await ReadyAsync(explorer, browser);
            var api = browser + "/$explorer/api/v1/";
            using var summary = JsonDocument.Parse(await http.GetStringAsync(api + "namespace", ct));
            Require(summary.RootElement.GetProperty("storageMode").GetString() == "SQLite", "Wrong storage mode.");
            using var entities = JsonDocument.Parse(await http.GetStringAsync(api + "entities?kind=Queue&search=orders&exactName=true", ct));
            var id = entities.RootElement.GetProperty("items")[0].GetProperty("id").GetProperty("instanceId").GetGuid();
            using var counts = JsonDocument.Parse(await http.GetStringAsync(api + $"counts?kind=Queue&name=orders&instanceId={id}", ct));
            Require(counts.RootElement.GetProperty("active").GetInt32() == 1, "Expected one forwarded message.");
            using var owner = await OpenOwnerAsync(browser, api);
            using var other = await OpenOwnerAsync(browser, api);
            var entity = new { kind = "Queue", name = "orders", instanceId = id };
            using var received = await owner.PostAsJsonAsync("receive", new { entity, maxMessages = 1 }, ct);
            received.EnsureSuccessStatusCode();
            using var result = JsonDocument.Parse(await received.Content.ReadAsStringAsync(ct));
            var handle = result.RootElement.GetProperty("items")[0].GetProperty("handle").GetGuid();
            foreach (var actor in new[] { other, owner })
            {
                using var response = await actor.PostAsJsonAsync("settle",
                    new { entity, handles = new[] { handle }, action = "Abandon" }, ct);
                response.EnsureSuccessStatusCode();
                using var outcomes = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
                Require(outcomes.RootElement[0].GetProperty("outcome").GetString() ==
                    (actor == owner ? "Succeeded" : "LockLost"), "Explorer receive ownership mismatch.");
            }
            using var asset = await http.GetAsync(browser + "/$explorer/_framework/blazor.web.js", ct);
            asset.EnsureSuccessStatusCode();
        }
        finally { await StopAsync(explorer); }
        await using var orders = client.CreateReceiver("orders");
        Require((await orders.PeekMessageAsync(cancellationToken: ct))?.Body.ToString() == "forwarded",
            "Explorer shutdown affected the broker or consumed a message.");
    }
    finally { await StopAsync(broker); }
}

async Task VerifyStartupMetricsAsync(ServiceBusClient client, string address)
{
    // No warm-up scrape: the standalone broker must observe operations from startup.
    await using var sender = client.CreateSender("orders");
    await using var receiver = client.CreateReceiver("orders");
    for (int count = 1; count <= 2; count++)
    {
        await sender.SendMessageAsync(new ServiceBusMessage("metrics"), ct);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Require(message is not null, "Missing metrics probe message.");
        await receiver.CompleteMessageAsync(message!, ct);
        Require(await receiver.PeekMessageAsync(cancellationToken: ct) is null, "Metrics probe left a message.");

        await CheckScrapeAsync(count);
    }
    // A scrape without any additional AMQP traffic must not change the counts.
    await CheckScrapeAsync(2);
    Console.WriteLine("PASS Prometheus counters and durations from the first operation");

    async Task CheckScrapeAsync(int count)
    {
        var metrics = await http.GetStringAsync(address + "/metrics", ct);
        foreach (var operation in new[] { "publish", "receive", "settlement" })
        {
            var sample = $"{{operation=\"{operation}\",outcome=\"success\"}} {count}\n";
            Require(metrics.Contains("servicebuslite_operations_total" + sample, StringComparison.Ordinal),
                $"Expected {count} successful {operation} operations.");
            Require(metrics.Contains("servicebuslite_operation_duration_seconds_count" + sample, StringComparison.Ordinal),
                $"Expected {count} successful {operation} durations.");
        }
    }
}

async Task<HttpClient> OpenOwnerAsync(string origin, string api)
{
    var client = new HttpClient(new HttpClientHandler { UseProxy = false }) { BaseAddress = new Uri(api) };
    try
    {
        client.DefaultRequestHeaders.Add("Origin", origin);
        using var proof = JsonDocument.Parse(await client.GetStringAsync("antiforgery", ct));
        client.DefaultRequestHeaders.Add("RequestVerificationToken", proof.RootElement.GetProperty("requestToken").GetString());
        return client;
    }
    catch
    {
        client.Dispose();
        throw;
    }
}

Process Start(string executable, int amqp, int admin, int ui, bool management = true, bool prometheus = false)
{
    var dll = executable.EndsWith(".dll", StringComparison.OrdinalIgnoreCase);
    var info = new ProcessStartInfo(dll ? "dotnet" : executable) { WorkingDirectory = Path.GetDirectoryName(executable)! };
    if (dll)
    {
        info.ArgumentList.Add(executable);
    }
    foreach (var key in info.Environment.Keys.Where(k => k.StartsWith("SERVICEBUSLITE_", StringComparison.Ordinal)).ToArray())
    {
        info.Environment.Remove(key);
    }
    info.Environment["XDG_DATA_HOME"] = info.Environment["TMPDIR"] = sandbox.FullName;
    info.Environment["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"] = management ? "true" : "false";
    if (prometheus)
    {
        info.Environment["SERVICEBUSLITE_PROMETHEUS_ENABLED"] = "true";
    }
    info.Environment["SERVICEBUSLITE_UI_ENABLED"] = "false";
    info.Environment["SERVICEBUSLITE_AMQP_PORT"] = amqp.ToString(CultureInfo.InvariantCulture);
    info.Environment["SERVICEBUSLITE_ADMIN_PORT"] = admin.ToString(CultureInfo.InvariantCulture);
    info.Environment["SERVICEBUSLITE_EXPLORER_PORT"] = ui.ToString(CultureInfo.InvariantCulture);
    info.Environment["SERVICEBUSLITE_METADATA_PATH"] = Path.Combine(sandbox.FullName, "broker.db");
    info.Environment["SERVICEBUSLITE_CONFIG_PATH"] = config;
    return Process.Start(info)!;
}

async Task ReadyAsync(Process process, string address)
{
    while (!process.HasExited)
    {
        try
        {
            using var response = await http.GetAsync(address + "/health", ct);
            if (response.IsSuccessStatusCode) { return; }
        }
        catch (HttpRequestException) { }
        await Task.Delay(50, ct);
    }
    throw new InvalidOperationException($"Early exit {process.ExitCode}.");
}

static async Task StopAsync(Process process)
{
    if (process.HasExited) { return; }
    try
    {
        using var signal = Process.Start("kill", $"-TERM {process.Id}")!;
        await signal.WaitForExitAsync();
        await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
        Require(process.ExitCode == 0, $"Exit {process.ExitCode} after SIGTERM.");
    }
    finally
    {
        if (!process.HasExited) { process.Kill(true); await process.WaitForExitAsync(); }
    }
}

static TcpListener Reserve()
{
    var listener = new TcpListener(IPAddress.Loopback, 0);
    listener.Start();
    return listener;
}

static int Port(TcpListener listener) => ((IPEndPoint)listener.LocalEndpoint).Port;
static void Require(bool condition, string error)
{
    if (!condition) { throw new InvalidOperationException(error); }
}

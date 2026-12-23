#:package Azure.Messaging.ServiceBus@7.21.0

using System.Diagnostics;
using System.Xml.Linq;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

var name = $"servicebus-lite-smoke-{Guid.NewGuid():N}";
var version = XDocument.Load("src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj").Descendants("PackageVersion").Single().Value;
var image = $"{name}:{version}";
var config = Path.GetFullPath("samples/Config.json");
using var http = new HttpClient();
DateTimeOffset? scheduledDue = null;

Docker("build", "--quiet", "-t", image, ".");
try
{
    var platform = Docker("image", "inspect", "-f", "{{.Os}}/{{.Architecture}}", image);
    Console.WriteLine($"Testing {image} on {platform}");
    Check(Docker("image", "inspect", "-f", """{{index .Config.Labels "org.opencontainers.image.version"}}""", image) == version,
        "Image version must match PackageVersion.");
    Check(Docker("image", "inspect", "-f", """{{index .Config.Labels "org.opencontainers.image.licenses"}}""", image) == "Apache-2.0",
        "Unexpected project license.");
    foreach (var file in new[] { "LICENSE", "THIRD-PARTY-NOTICES.md" })
    {
        var contents = Docker("run", "--rm", "--network", "none", "--read-only", "--entrypoint", "cat", image, $"/app/{file}");
        Check(contents == File.ReadAllText(file).Trim(), $"Missing, unreadable or incorrect {file}.");
    }
    ArchitectureGuard(image);
    Docker("volume", "create", name);
    try
    {
        await Run("read-only");
        await Run("SQLite");
        await Run("SQLite", replacement: true);
        await Run("memory");
        await Run("memory", replacement: true);
    }
    finally { Docker("volume", "rm", name); }
}
finally { Docker("image", "rm", image); }
Console.WriteLine("Docker smoke: OK");

async Task Run(string mode, bool replacement = false)
{
    Console.WriteLine($"{mode}: {(replacement ? "replacement" : "first start")}");
    var volume = mode == "read-only" ? $"{name}:/data:ro" : $"{name}:/data";
    string[] storage = mode == "memory" ? [] : ["-e", "SERVICEBUSLITE_METADATA_PATH=/data/broker.db"];
    string[] explorer = replacement ? ["-e", "SERVICEBUSLITE_UI_ENABLED=true"] : [];
    var id = Docker(["create", "--pull=never", "--ulimit", "core=0",
        "-p", "127.0.0.1::5672", "-p", "127.0.0.1::5300",
        "-e", "SERVICEBUSLITE_CONTAINER_BIND=true", "-e", "SERVICEBUSLITE_CONFIG_PATH=/app/Config.json",
        "-e", "SERVICEBUSLITE_ADMIN_ALIAS=messaging",
        "-v", $"{config}:/app/Config.json:ro", "-v", volume, ..storage, ..explorer, image]);
    try
    {
        Docker("start", id);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        if (mode == "read-only")
        {
            while (Docker("inspect", "-f", "{{.State.Running}}", id) == "true")
            {
                await Task.Delay(200, token);
            }

            Check(Docker("wait", id) != "0" && Docker("logs", id).Contains("SQLite error", StringComparison.OrdinalIgnoreCase),
                "Expected SQLite startup failure on a read-only volume.");
            return;
        }

        var adminAddress = Docker("port", id, "5300");
        var amqpAddress = Docker("port", id, "5672");
        while (true)
        {
            try
            {
                if (await http.GetStringAsync($"http://{adminAddress}/health", token) == """{"ready":true}""")
                {
                    break;
                }
            }
            catch (HttpRequestException) { }
            await Task.Delay(200, token);
        }

        var root = $"http://{adminAddress}/$explorer/";
        using var page = await http.GetAsync(root, token);
        Check(page.StatusCode == (replacement ? System.Net.HttpStatusCode.OK : System.Net.HttpStatusCode.NotFound),
            "Explorer must require container opt-in.");
        if (replacement)
        {
            var script = await http.GetStringAsync(root + "_framework/blazor.web.js", token);
            Check(script.Length > 1000, "Missing local Blazor script.");
            using var sdk = new HttpRequestMessage(HttpMethod.Get, $"http://{adminAddress}/orders");
            sdk.Headers.Host = "messaging:5300";
            using var entity = await http.SendAsync(sdk, token);
            entity.EnsureSuccessStatusCode();
            using var browser = new HttpRequestMessage(HttpMethod.Get, root);
            browser.Headers.Host = sdk.Headers.Host;
            using var denied = await http.SendAsync(browser, token);
            Check(denied.StatusCode == System.Net.HttpStatusCode.BadRequest, "SDK alias exposed Explorer.");
        }
        Docker("exec", id, "sh", "-ec", """
            test "$(id -u)" != 0
            test -r /app/Config.json
            test ! -w /app/Config.json
            test -w /data
            if [ -n "$SERVICEBUSLITE_METADATA_PATH" ]; then
                test -w /data/broker.db
                test "$(stat -c %u /data/broker.db)" = "$(id -u)"
            fi
            """.ReplaceLineEndings("\n"));
        var admin = new ServiceBusAdministrationClient(Connection(adminAddress));
        Check((await admin.GetQueueAsync("orders", token)).Value.MaxDeliveryCount == 3, "Config.json was not applied.");
        await using var client = new ServiceBusClient(Connection(amqpAddress));
        if (!replacement)
        {
            await admin.CreateQueueAsync("smoke", token);
            await using var sender = client.CreateSender("orders");
            await sender.SendMessageAsync(new ServiceBusMessage(mode), token);
            if (mode == "SQLite")
            {
                scheduledDue = DateTimeOffset.UtcNow.AddSeconds(6);
                await sender.ScheduleMessageAsync(new ServiceBusMessage($"{mode}-scheduled"), scheduledDue.Value, token);
                await admin.CreateQueueAsync("deadletter", token);
                await using var poisonSender = client.CreateSender("deadletter");
                await poisonSender.SendMessageAsync(new ServiceBusMessage("poison"), token);
                await using var poisonReceiver = client.CreateReceiver("deadletter");
                var poison = await poisonReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3), token);
                Check(poison?.Body.ToString() == "poison", "Missing dead-letter message before replacement.");
                await poisonReceiver.DeadLetterMessageAsync(poison, "invalid", "smoke dead letter", token);
            }
        }
        else
        {
            Check((await admin.QueueExistsAsync("smoke", token)).Value == (mode == "SQLite"),
                "Unexpected queue metadata after replacement.");
            Check((await admin.QueueExistsAsync("deadletter", token)).Value == (mode == "SQLite"),
                "Unexpected dead-letter queue metadata after replacement.");
            if (mode == "SQLite")
            {
                await admin.DeleteQueueAsync("smoke", token);
            }

            await using var receiver = client.CreateReceiver("orders");
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3), token);
            if (mode == "memory")
            {
                Check(message is null, "Message leaked between in-memory containers.");
            }
            else
            {
                Check(message?.Body.ToString() == mode, "Message did not survive container replacement.");
                await receiver.CompleteMessageAsync(message, token);
                var untilDue = scheduledDue!.Value - DateTimeOffset.UtcNow;
                var scheduled = await receiver.ReceiveMessageAsync(
                    (untilDue > TimeSpan.Zero ? untilDue : TimeSpan.Zero) + TimeSpan.FromSeconds(3), token);
                Check(scheduled?.Body.ToString() == $"{mode}-scheduled", "Scheduled message did not survive container replacement.");
                await receiver.CompleteMessageAsync(scheduled, token);
                await using var dead = client.CreateReceiver("deadletter", new ServiceBusReceiverOptions
                {
                    SubQueue = SubQueue.DeadLetter,
                    ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete,
                });
                var poison = await dead.ReceiveMessageAsync(TimeSpan.FromSeconds(3), token);
                Check(poison?.Body.ToString() == "poison" && poison.DeadLetterReason == "invalid"
                    && poison.DeadLetterErrorDescription == "smoke dead letter",
                    "Dead-lettered message did not survive container replacement.");
                await admin.DeleteQueueAsync("deadletter", token);
            }
        }
    }
    catch
    {
        Console.Error.WriteLine(Docker("logs", id));
        throw;
    }
    finally { Docker("rm", "-f", id); }
}

static string Connection(string address) =>
    $"Endpoint=sb://{address};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

static void ArchitectureGuard(string image)
{
    var info = new ProcessStartInfo("dotnet")
    {
        RedirectStandardOutput = true,
        RedirectStandardError = true
    };
    foreach (var argument in new[] { "run", "--file", "tests/architecture/guard.cs", "-c", "Release", "--", "--image", image })
    {
        info.ArgumentList.Add(argument);
    }

    using var process = Process.Start(info)!;
    var errors = process.StandardError.ReadToEndAsync();
    var output = process.StandardOutput.ReadToEnd();
    process.WaitForExit();
    if (process.ExitCode != 0)
    {
        Console.Error.WriteLine((output + errors.Result).Trim());
        throw new InvalidOperationException("Architecture guard refused emulated or mismatched execution.");
    }
    foreach (var line in output.Split('\n').Where(l => l.StartsWith("Architecture guard:", StringComparison.Ordinal)))
    {
        Console.WriteLine(line.Trim());
    }
}

static string Docker(params string[] arguments)
{
    var info = new ProcessStartInfo("docker") { RedirectStandardOutput = true, RedirectStandardError = arguments[0] == "logs" };
    foreach (var argument in arguments)
    {
        info.ArgumentList.Add(argument);
    }

    using var process = Process.Start(info)!;
    var errors = info.RedirectStandardError ? process.StandardError.ReadToEndAsync() : null;
    var output = process.StandardOutput.ReadToEnd();
    process.WaitForExit();
    Check(process.ExitCode == 0, $"docker {arguments[0]} failed: {output}");
    return (output + errors?.Result).Trim();
}

static void Check(bool condition, string error)
{
    if (!condition)
    {
        throw new InvalidOperationException(error);
    }
}

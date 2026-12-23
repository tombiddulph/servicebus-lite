using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Native.Administration;
using ServiceBusLite.Native.Diagnostics;
using Xunit;

namespace ServiceBusLite.Conformance;

[Collection("telemetry")]
public sealed class OperationLogTests
{
    private const string Marker = "private-marker-logs-4821";
    private const string Credential = "credential-logs-9182";
    private const string TraceParent = "00-33333333333333333333333333333333-4444444444444444-01";
    private const string TraceId = "33333333333333333333333333333333";

    [Fact]
    public async Task Opt_in_logs_are_redacted_bounded_and_work_without_otlp()
    {
        using var environment = new LogEnvironment("true", otelEnabled: "false", sdkDisabled: "true");
        using var capture = new LogCapture();
        using (var providers = Telemetry.StartIfEnabled())
        {
            Assert.Null(providers);
        }

        Assert.False(Telemetry.ActivitySource.HasListeners());
        Assert.False(Telemetry.MetricsEnabled);

        var port = FreePort();
        using (var host = new AmqpHost(port))
        {
            host.Start();
            var connectionString =
                $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey={Credential};UseDevelopmentEmulator=true;";
            await using var client = new ServiceBusClient(connectionString, new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });
            await using var sender = client.CreateSender("orders");
            await using var receiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions
            {
                ReceiveMode = ServiceBusReceiveMode.PeekLock
            });

            await sender.SendMessageAsync(new ServiceBusMessage(Marker)
            {
                CorrelationId = Marker,
                Subject = Marker,
                ApplicationProperties =
                {
                    ["private"] = Marker,
                    ["traceparent"] = TraceParent
                }
            });
            var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(first);
            Assert.Equal(Marker, first.Body.ToString());
            Assert.Equal(Marker, first.ApplicationProperties["private"]);
            await receiver.AbandonMessageAsync(first);
            var second = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(second);
            await receiver.CompleteMessageAsync(second);
        }

        var missingPath = "/orders-missing-" + Marker;
        var badPath = "/bad-queue-" + Marker;
        await using (var server = await QueueAdministrationServer.StartAsync(hooks: new NativeAdministrationHooks
        {
            StartOperation = NativeTelemetry.StartHttpOperation
        }))
        using (var client = new HttpClient { BaseAddress = server.Endpoint })
        {
            client.DefaultRequestHeaders.Add("Cookie", "session=" + Marker);
            client.DefaultRequestHeaders.Add("Authorization", "Bearer " + Marker);
            using var missing = await client.GetAsync(missingPath + "?code=" + Marker);
            Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);

            using var bad = await client.PutAsync(badPath.TrimStart('/'), new StringContent("<not-xml " + Marker));
            Assert.Equal(HttpStatusCode.BadRequest, bad.StatusCode);
            using var huge = await client.GetAsync(new string('x', 600) + Marker + "?token=" + Marker);
            Assert.Equal(HttpStatusCode.NotFound, huge.StatusCode);
        }

        // An oversized client-controlled target is replaced, never echoed.
        using (var operation = Telemetry.StartOperation("publish", deferTrace: true,
            targetKind: "queue", targetIdentity: new string('z', 600)))
        {
            operation!.StartTrace();
        }

        var raw = capture.Raw;
        var lines = capture.OperationLines();
        Assert.NotEmpty(lines);
        Assert.DoesNotContain(Marker, raw, StringComparison.Ordinal);
        Assert.DoesNotContain(Credential, raw, StringComparison.Ordinal);
        Assert.DoesNotContain("code=", raw, StringComparison.Ordinal);
        Assert.DoesNotContain("session=", raw, StringComparison.Ordinal);
        Assert.DoesNotContain("Bearer", raw, StringComparison.Ordinal);

        var logs = lines.Select(line => line.Document.RootElement).ToArray();
        var ordersTarget = "queue:" + ShortHash("orders");
        Assert.Contains(logs, log =>
            log.GetProperty("operation").GetString() == "publish" &&
            log.GetProperty("target").GetString() == ordersTarget &&
            log.GetProperty("outcome").GetString() == "success" &&
            log.GetProperty("trace_id").GetString() == TraceId);
        Assert.Equal(2, logs.Count(log =>
            log.GetProperty("operation").GetString() == "receive" &&
            log.GetProperty("target").GetString() == ordersTarget &&
            log.GetProperty("outcome").GetString() == "success" &&
            log.GetProperty("trace_id").GetString() == TraceId));
        Assert.Equal(2, logs.Count(log =>
            log.GetProperty("operation").GetString() == "settlement" &&
            log.GetProperty("target").GetString() == ordersTarget &&
            log.GetProperty("outcome").GetString() == "success"));
        Assert.Contains(logs, log =>
            log.GetProperty("operation").GetString() == "admin_http" &&
            log.GetProperty("target").GetString() == "http:GET:" + ShortHash(missingPath) &&
            log.GetProperty("outcome").GetString() == "failure");
        Assert.Contains(logs, log =>
            log.GetProperty("operation").GetString() == "admin_http" &&
            log.GetProperty("target").GetString() == "http:PUT:" + ShortHash(badPath) &&
            log.GetProperty("outcome").GetString() == "failure");
        Assert.Contains(logs, log =>
            log.GetProperty("operation").GetString() == "admin_http" &&
            log.GetProperty("target").GetString() == "http:GET:invalid" &&
            log.GetProperty("outcome").GetString() == "failure");
        Assert.Contains(logs, log =>
            log.GetProperty("operation").GetString() == "publish" &&
            log.GetProperty("target").GetString() == "queue:invalid" &&
            log.GetProperty("outcome").GetString() == "failure");

        Assert.All(logs, log =>
        {
            Assert.Equal(
            [
                "duration_ms", "event", "operation", "outcome", "span_id", "target", "timestamp", "trace_id"
            ], log.EnumerateObject().Select(property => property.Name).Order(StringComparer.Ordinal));
            Assert.Equal("operation", log.GetProperty("event").GetString());
            Assert.True(log.GetProperty("duration_ms").GetDouble() >= 0);
            Assert.True(double.IsFinite(log.GetProperty("duration_ms").GetDouble()));
            Assert.Matches("^[0-9a-f]{32}$", log.GetProperty("trace_id").GetString());
            Assert.NotEqual(new string('0', 32), log.GetProperty("trace_id").GetString());
            Assert.Matches("^[0-9a-f]{16}$", log.GetProperty("span_id").GetString());
            Assert.Matches(
                "^(queue:[0-9a-f]{8}|queue:invalid|topic:[0-9a-f]{8}|topic:invalid|http:(GET|PUT|DELETE|POST|PATCH|HEAD|OPTIONS|OTHER):([0-9a-f]{8}|invalid)|unknown)$",
                log.GetProperty("target").GetString());
            Assert.InRange(log.GetProperty("target").GetString()!.Length, 1, 128);
        });
        Assert.All(lines, line => Assert.InRange(line.Raw.Length, 2, 512));
    }

    [Fact]
    public void Unicode_targets_are_hashed_from_utf8()
    {
        using var environment = new LogEnvironment("true", otelEnabled: "false", sdkDisabled: "true");
        using var capture = new LogCapture();
        using (var operation = Telemetry.StartOperation("publish", targetKind: "queue", targetIdentity: "orders-😀"))
        {
            operation!.Succeed();
        }

        var line = Assert.Single(capture.OperationLines());
        Assert.Equal("queue:" + ShortHash("orders-😀"), line.Document.RootElement.GetProperty("target").GetString());
    }

    [Fact]
    public async Task Default_and_invalid_settings_leave_logs_disabled()
    {
        foreach (var setting in new[] { null, "", "not-a-boolean", "false" })
        {
            using var environment = new LogEnvironment(setting, otelEnabled: "false", sdkDisabled: "true");
            using var capture = new LogCapture();
            Assert.Null(Telemetry.StartOperation("publish", targetKind: "queue", targetIdentity: "orders"));
            await using var server = await QueueAdministrationServer.StartAsync(hooks: new NativeAdministrationHooks
            {
                StartOperation = NativeTelemetry.StartHttpOperation
            });
            using var client = new HttpClient { BaseAddress = server.Endpoint };
            using var response = await client.PutAsync("orders", new StringContent("bad"));
            Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
            Assert.Empty(capture.OperationLines());
        }
    }

    private static string ShortHash(string identity) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(identity)).AsSpan(0, 4));

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class LogEnvironment : IDisposable
    {
        private static readonly string[] Variables =
        [
            "SERVICEBUSLITE_OPERATION_LOGS",
            "SERVICEBUSLITE_OTEL_ENABLED",
            "OTEL_SDK_DISABLED"
        ];

        private readonly Dictionary<string, string?> _original = Variables.ToDictionary(
            variable => variable, Environment.GetEnvironmentVariable);

        internal LogEnvironment(string? logs, string? otelEnabled, string? sdkDisabled)
        {
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_OPERATION_LOGS", logs);
            Environment.SetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED", otelEnabled);
            Environment.SetEnvironmentVariable("OTEL_SDK_DISABLED", sdkDisabled);
        }

        public void Dispose()
        {
            foreach (var (variable, value) in _original)
            {
                Environment.SetEnvironmentVariable(variable, value);
            }
        }
    }

    private sealed class LogCapture : IDisposable
    {
        private readonly TextWriter _original = Console.Out;
        private readonly StringWriter _writer = new();

        internal LogCapture() => Console.SetOut(TextWriter.Synchronized(_writer));

        internal string Raw => _writer.ToString();

        internal List<(JsonDocument Document, string Raw)> OperationLines()
        {
            var lines = new List<(JsonDocument, string)>();
            foreach (var line in Raw.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                try
                {
                    var document = JsonDocument.Parse(line);
                    if (document.RootElement.TryGetProperty("event", out var value) && value.GetString() == "operation")
                    {
                        lines.Add((document, line));
                    }
                    else
                    {
                        document.Dispose();
                    }
                }
                catch (JsonException)
                {
                    // Ignore unrelated console output from other test collections.
                }
            }
            return lines;
        }

        public void Dispose() => Console.SetOut(_original);
    }
}

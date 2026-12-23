using System.Globalization;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Data.Sqlite;
using Xunit;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace ServiceBusLite.IsolatedReset;

internal static class TestSupport
{
    public const string ScenarioConfig = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "reset-fixture",
              "Queues": [{
                "Name": "orders",
                "Properties": {
                  "LockDuration": "PT1M",
                  "MaxDeliveryCount": 3
                }
              }],
              "Topics": [{
                "Name": "events",
                "Subscriptions": [
                  { "Name": "all" },
                  {
                    "Name": "west",
                    "Rules": [{
                      "Name": "western",
                      "Properties": {
                        "FilterType": "Sql",
                        "SqlFilter": { "SqlExpression": "region = 'west'" },
                        "Action": { "SqlExpression": "SET routed = 'yes'" }
                      }
                    }]
                  }
                ]
              }]
            }]
          }
        }
        """;

    public static string NamespaceConfig(string name) => $$"""
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "{{name}}",
              "Queues": [{ "Name": "orders" }],
              "Topics": [{
                "Name": "events",
                "Subscriptions": [{ "Name": "all" }]
              }]
            }]
          }
        }
        """;

    public static ServiceBusClient CreateClient(int port, TimeSpan? tryTimeout = null) => new(
        ConnectionString(port),
        new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions
            {
                MaxRetries = 0,
                TryTimeout = tryTimeout ?? TimeSpan.FromSeconds(5)
            }
        });

    public static ServiceBusAdministrationClient CreateAdminClient(int port) => new(
        ConnectionString(port),
        new ServiceBusAdministrationClientOptions
        {
            Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(5) }
        });

    public static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    public static async Task SendAsync(int amqpPort, string entity, string body, CancellationToken ct)
    {
        await using var client = CreateClient(amqpPort);
        await using var sender = client.CreateSender(entity);
        await sender.SendMessageAsync(new ServiceBusMessage(body), ct);
    }

    public static async Task<string?> PeekBodyAsync(int amqpPort, string entity, CancellationToken ct, string? subscription = null)
    {
        await using var client = CreateClient(amqpPort);
        await using var receiver = subscription is null
            ? client.CreateReceiver(entity)
            : client.CreateReceiver(entity, subscription);
        var message = await receiver.PeekMessageAsync(cancellationToken: ct);
        return message?.Body.ToString();
    }

    public static async Task<long> ScalarAsync(string databasePath, string sql, CancellationToken ct)
    {
        await using var connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = databasePath,
            Mode = SqliteOpenMode.ReadWrite,
            Pooling = false,
            DefaultTimeout = 5
        }.ToString());
        await connection.OpenAsync(ct);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    public static async Task<bool> AdminHealthFailsAsync(int adminPort, CancellationToken ct)
    {
        using var http = new HttpClient { Timeout = TimeSpan.FromMilliseconds(500) };
        try
        {
            using var response = await http.GetAsync($"http://127.0.0.1:{adminPort}/health", ct);
            return !response.IsSuccessStatusCode;
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or OperationCanceledException)
        {
            ct.ThrowIfCancellationRequested();
            return true;
        }
    }

    public static async Task WaitForHttpFailureAsync(int port, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            using var tcp = new TcpClient();
            try
            {
                using var connect = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));
                await tcp.ConnectAsync(IPAddress.Loopback, port, connect.Token);
            }
            catch (Exception ex) when (ex is SocketException or OperationCanceledException)
            {
                ct.ThrowIfCancellationRequested();
                return;
            }
            await Task.Delay(50, ct);
        }
        Assert.Fail($"Listener on loopback port {port} did not stop.");
    }
}

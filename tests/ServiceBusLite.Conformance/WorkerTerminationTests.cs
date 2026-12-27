using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class WorkerTerminationTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Killed_worker_delivery_is_redelivered(bool durable, bool session)
    {
        var directory = Directory.CreateTempSubdirectory("sbl-worker-");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        try
        {
            var port = FreePort();
            using var store = durable
                ? new QueueMetadataStore(Path.Combine(directory.FullName, "broker.db"))
                : new QueueMetadataStore();
            using var host = new AmqpHost(port, store);
            await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () =>
                host.IsReady
            );
            host.Start();
            var admin = new ServiceBusAdministrationClient(Connection(http.Port));
            await admin.CreateQueueAsync(
                new CreateQueueOptions("lifecycle")
                {
                    RequiresSession = session,
                    LockDuration = TimeSpan.FromSeconds(4),
                },
                timeout.Token
            );
            await using var client = new ServiceBusClient(
                Connection(port),
                new ServiceBusClientOptions
                {
                    RetryOptions = new ServiceBusRetryOptions
                    {
                        MaxRetries = 0,
                        TryTimeout = TimeSpan.FromSeconds(10),
                    },
                }
            );
            await using var sender = client.CreateSender("lifecycle");
            await sender.SendMessageAsync(
                new ServiceBusMessage("held") { SessionId = session ? "worker-session" : null },
                timeout.Token
            );

            var workerPath = typeof(WorkerTerminationTests)
                .Assembly.GetCustomAttributes<AssemblyMetadataAttribute>()
                .Single(item => item.Key == "LifecycleWorkerPath")
                .Value!;
            var start = new ProcessStartInfo("dotnet")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            start.ArgumentList.Add(Path.GetFullPath(workerPath));
            start.ArgumentList.Add(Connection(port));
            start.ArgumentList.Add(session ? "session" : "queue");
            using var worker = Process.Start(start)!;
            string line;
            try
            {
                line = await worker.StandardOutput.ReadLineAsync(timeout.Token)
                    ?? throw new InvalidOperationException(
                        "Worker exited before receiving: "
                            + await worker.StandardError.ReadToEndAsync(timeout.Token)
                    );
            }
            finally
            {
                if (!worker.HasExited)
                {
                    worker.Kill(entireProcessTree: true);
                    await worker.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
            }
            var fields = line.Split('|');
            var sequence = long.Parse(fields[0], CultureInfo.InvariantCulture);
            Assert.Equal("1", fields[1]);
            var lockedUntil = DateTimeOffset.Parse(fields[2], CultureInfo.InvariantCulture);
            var remaining = lockedUntil - DateTimeOffset.UtcNow;
            if (remaining > TimeSpan.Zero)
            {
                await Task.Delay(remaining + TimeSpan.FromMilliseconds(150), timeout.Token);
            }

            if (session)
            {
                await using var receiver = await client.AcceptSessionAsync(
                    "lifecycle",
                    "worker-session",
                    cancellationToken: timeout.Token
                );
                var message = await receiver.ReceiveMessageAsync(
                    TimeSpan.FromSeconds(5),
                    timeout.Token
                );
                Assert.NotNull(message);
                Assert.Equal(sequence, message.SequenceNumber);
                Assert.Equal(2, message.DeliveryCount);
                await receiver.CompleteMessageAsync(message, timeout.Token);
            }
            else
            {
                await using var receiver = client.CreateReceiver("lifecycle");
                var message = await receiver.ReceiveMessageAsync(
                    TimeSpan.FromSeconds(5),
                    timeout.Token
                );
                Assert.NotNull(message);
                Assert.Equal(sequence, message.SequenceNumber);
                Assert.Equal(2, message.DeliveryCount);
                await receiver.CompleteMessageAsync(message, timeout.Token);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static string Connection(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

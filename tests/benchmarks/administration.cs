#:package Azure.Messaging.ServiceBus
#:project ../../src/ServiceBusLite.Native/ServiceBusLite.Native.csproj
#:property PublishAot=false
#:property Nullable=enable

using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Administration;
using QueueProperties = ServiceBusLite.Broker.Configuration.QueueProperties;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
Console.WriteLine("operation,queues,topology,KiB,ms");
foreach (var policy in new[] { "disabled", "mixed", "enabled" })
{
    foreach (var count in new[] { 25, 50, 100, 200 })
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(Configuration(count, policy), Fail);
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var host = new AmqpHost(((IPEndPoint)listener.LocalEndpoint).Port, store);
        listener.Stop();
        host.Start();
        await using var server = await NativeAdministrationServer.StartAsync(store);
        var admin = new ServiceBusAdministrationClient(
            $"Endpoint=sb://127.0.0.1:{server.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions { Retry = { MaxRetries = 0 } }
        );
        await Sample("get", _ => admin.GetQueueAsync("q0000"));
        await Sample("create", i => admin.CreateQueueAsync($"new{i}"));

        async Task Sample(string name, Func<int, Task> request)
        {
            await request(0);
            var elapsed = new double[5];
            long before = GC.GetTotalAllocatedBytes(true);
            for (int i = 0; i < elapsed.Length; i++)
            {
                long start = Stopwatch.GetTimestamp();
                await request(i + 1);
                elapsed[i] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            }
            double kib = (GC.GetTotalAllocatedBytes(true) - before) / 1024d / elapsed.Length;
            Array.Sort(elapsed);
            Console.WriteLine($"{name},{count},{policy},{kib:F1},{elapsed[2]:F3}");
        }
    }
}

foreach (var topology in new[] { "disabled", "linked" })
{
    foreach (var count in new[] { 10, 100, 200, 400, 800 })
    {
        var config = Configuration(count, topology);
        using var seed = new QueueMetadataStore();
        using var incremental = new QueueMetadataStore();
        Measure("seed", () => seed.SeedQueues(config, Fail));
        var queues = seed.GetAll();
        Measure("add", () =>
        {
            foreach (var queue in queues)
            {
                if (!incremental.TryAdd(queue))
                {
                    Fail(queue.Name);
                }
            }
        });

        void Measure(string name, Action action)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            long start = Stopwatch.GetTimestamp();
            action();
            double ms = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            double kib = (GC.GetAllocatedBytesForCurrentThread() - before) / 1024d;
            if (count > 10)
            {
                Console.WriteLine($"{name},{count},{topology},{kib:F1},{ms:F3}");
            }
        }
    }
}

static void Fail(string message) => throw new InvalidOperationException(message);

static BrokerConfiguration Configuration(int count, string topology) =>
    new(
        "local",
        [
            .. Enumerable
                .Range(0, count)
                .Select(i => new QueueConfiguration(
                    $"q{i:D4}",
                    new QueueProperties(
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        ForwardDeadLetteredMessagesTo: topology == "linked" && i % 4 == 3
                            ? "q0000"
                            : null,
                        ForwardTo: topology == "linked" && i % 4 == 1 ? "q0000" : null,
                        AutoDeleteOnIdle: topology == "enabled"
                        || (topology == "mixed" && i % 2 == 0)
                            ? TimeSpan.FromMinutes(5)
                            : null
                    )
                )),
        ],
        [],
        null
    );

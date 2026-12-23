#:package Azure.Messaging.ServiceBus@7.21.0
#:project ../../src/ServiceBusLite.Native/ServiceBusLite.Native.csproj
#:project ../../src/ServiceBusLite.Management/ServiceBusLite.Management.csproj
#:property PublishAot=false
#:property Nullable=enable

using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite;
using ServiceBusLite.Administration;
using QueueAdministrationServer = ServiceBusLite.Native.Administration.NativeAdministrationServer;

return await QueueBenchmarkApplication.RunAsync(args);

internal static class QueueBenchmarkApplication
{
    private const int BacklogCount = 100_000;
    private const int SmallPayloadLength = 256;
    private const int LargePayloadLength = 250 * 1024;

    public static async Task<int> RunAsync(string[] args)
    {
        QueueBenchmarkOptions? options;
        try
        {
            options = QueueBenchmarkOptions.Parse(args);
        }
        catch (ArgumentException ex)
        {
            Console.Error.WriteLine($"Queue benchmark: {ex.Message}");
            return 2;
        }
        if (options is null)
        {
            return 0;
        }

        try
        {
            await RunAsync(options);
            return 0;
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"Queue benchmark failed: {ex.Message}");
            if (ex.InnerException is not null)
            {
                Console.Error.WriteLine($"Inner: {ex.InnerException.Message}");
            }

            return 1;
        }
    }

    private static async Task RunAsync(QueueBenchmarkOptions options)
    {
        using var store = new QueueMetadataStore(null);
        store.TryAdd(new("orders", """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>"""));
        using var reservation = new TcpListener(IPAddress.Loopback, 0);
        reservation.Start();
        var port = ((IPEndPoint)reservation.LocalEndpoint).Port;
        using var host = new AmqpHost(port, store);
        reservation.Stop();
        host.Start();
        await using var client = new ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0 } });
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        var small = new string('s', SmallPayloadLength);
        var large = new string('L', LargePayloadLength);
        for (int end = 200; end <= BacklogCount; end += 200)
        {
            bool nearLimit = end % 1000 == 0;
            await sender.SendMessagesAsync(Enumerable.Range(end - 199, nearLimit ? 199 : 200)
                .Select(i => new ServiceBusMessage(small) { MessageId = $"m{i}" }));
            if (nearLimit)
            {
                await sender.SendMessageAsync(new ServiceBusMessage(large) { MessageId = $"m{end}" });
            }
        }
        ((ServiceBusLite.Management.IActivityCapture)host.CreateManagementReader()).SetCapture(false);

        async Task PairAsync()
        {
            var send = sender.SendMessageAsync(new ServiceBusMessage(new byte[256]));
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
                ?? throw new InvalidOperationException("Receive timed out.");
            await Task.WhenAll(send, receiver.CompleteMessageAsync(message));
        }

        List<double> samples = [];
        double rate;
        double cpuMillisecondsPerPair;
        double allocationKibPerPair;
        double allocationMib;
        using var process = Process.GetCurrentProcess();
        await using (var disabled = await QueueAdministrationServer.StartAsync(store))
        {
            for (int i = 0; i < options.Warmup; i++)
            {
                await PairAsync();
            }

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            process.Refresh();
            var cpuBefore = process.TotalProcessorTime;
            var allocatedBefore = GC.GetTotalAllocatedBytes(true);
            var watch = Stopwatch.StartNew();
            for (int i = 0; i < options.Pairs; i++)
            {
                var start = Stopwatch.GetTimestamp();
                await PairAsync();
                samples.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
            }
            var elapsed = watch.Elapsed.TotalSeconds;
            var allocated = GC.GetTotalAllocatedBytes(true) - allocatedBefore;
            process.Refresh();
            var cpu = process.TotalProcessorTime - cpuBefore;
            rate = options.Pairs / elapsed;
            cpuMillisecondsPerPair = cpu.TotalMilliseconds / options.Pairs;
            allocationKibPerPair = allocated / 1024.0 / options.Pairs;
            allocationMib = allocated / 1048576.0;
        }

        samples.Sort();
        var p95 = samples[Math.Min(samples.Count - 1, (int)Math.Ceiling(samples.Count * 0.95) - 1)];
        Console.WriteLine(
            $"storage=memory total={BacklogCount} warmup={options.Warmup} pairs={options.Pairs}" +
            $" rate={rate:F1} pairs/s p95={p95:F1} ms cpu_ms_per_pair={cpuMillisecondsPerPair:F3}" +
            $" alloc_kib_per_pair={allocationKibPerPair:F2} alloc_mib={allocationMib:F2}");
    }
}

internal sealed record QueueBenchmarkOptions(int Warmup, int Pairs)
{
    public const string UsageText = """
        Usage:
          dotnet run --file tests/benchmarks/queue-throughput.cs -c Release -- [options]

        Opt-in in-memory queue benchmark. It seeds 100,000 messages (99,900 x 256 B and
        100 x 250 KiB) on the default orders queue, runs warm-up send/receive/complete
        pairs, then measures the same pair loop. Use DOTNET_TieredCompilation=0 when
        comparing revisions.

        Options:
          --warmup <count>   Warm-up pairs before timing. Default: 200.
          --pairs <count>    Measured pairs. Default: 3000.
          --help             Show this help.

        Reports completed pairs/s, pair p95 (ms), process CPU per pair (ms), managed
        allocation per pair (KiB) and total measured allocation (MiB).
        """;

    public static QueueBenchmarkOptions? Parse(string[] args)
    {
        if (args.Any(argument => argument is "--help" or "-h" or "/?"))
        {
            Console.WriteLine(UsageText);
            return null;
        }

        var warmup = 200;
        var pairs = 3000;
        for (var index = 0; index < args.Length; index++)
        {
            var argument = args[index];
            string name;
            string? value = null;
            if (argument.StartsWith("--", StringComparison.Ordinal))
            {
                var equals = argument.IndexOf('=');
                if (equals >= 0)
                {
                    name = argument[..equals];
                    value = argument[(equals + 1)..];
                }
                else
                {
                    name = argument;
                }
            }
            else
            {
                throw new ArgumentException($"Unexpected argument '{argument}'. Use --help.");
            }

            string NextValue()
            {
                if (value is not null)
                {
                    return value;
                }

                if (index + 1 >= args.Length)
                {
                    throw new ArgumentException($"{name} requires a value.");
                }

                return args[++index];
            }

            switch (name)
            {
                case "--warmup":
                    warmup = ParseInt(name, NextValue(), 0, 100_000);
                    break;
                case "--pairs":
                    pairs = ParseInt(name, NextValue(), 1, 1_000_000);
                    break;
                default:
                    throw new ArgumentException($"Unknown option '{name}'. Use --help.");
            }
        }

        return new QueueBenchmarkOptions(warmup, pairs);
    }

    private static int ParseInt(string name, string value, int minimum, int maximum)
    {
        if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) ||
            parsed < minimum || parsed > maximum)
        {
            throw new ArgumentException($"{name} must be an integer from {minimum} to {maximum}.");
        }

        return parsed;
    }
}

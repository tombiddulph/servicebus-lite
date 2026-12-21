using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;
using Xunit;
using Xunit.Abstractions;

namespace ServiceBusLite.UI.Tests;

// Run alone: the Blazor circuit counters and managed heap belong to the test process.
public sealed class ManagementPerformance(ITestOutputHelper output)
{
    private sealed class BenchmarkAttribute : TheoryAttribute
    {
        public BenchmarkAttribute()
        {
            if (Environment.GetEnvironmentVariable("SBL_BENCHMARK") != "1")
                Skip = "Opt in with SBL_BENCHMARK=1; see docs/management-performance.md.";
        }
    }

    [Benchmark]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Backlog(bool sqlite)
    {
        var directory = Directory.CreateTempSubdirectory("sbl-benchmark-");
        try
        {
            using var store = new QueueMetadataStore(sqlite ? Path.Combine(directory.FullName, "broker.db") : null);
            Assert.True(store.TryAdd(new("orders",
                """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>""")));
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
            var reader = host.CreateManagementReader();
            var id = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
            await SeedAsync(sender);
            Assert.Equal(100_000, (await reader.GetCountsAsync(id, default)).Active);
            var history = host.History.ReadAfter(limit: 1000);
            Assert.Equal(256, history.Events.Count);
            Assert.Equal(90_000, history.Gap?.Last);
            host.History.Enabled = false;

            async Task PairAsync()
            {
                var send = sender.SendMessageAsync(new ServiceBusMessage(new byte[256]));
                var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
                Assert.NotNull(message);
                await Task.WhenAll(send, receiver.CompleteMessageAsync(message));
            }

            async Task MeasureAsync(string mode, Func<Task>? browse = null)
            {
                for (int i = 0; i < 10; i++) await PairAsync();
                List<double> pairs = [];
                var total = Stopwatch.StartNew();
                var viewer = browse?.Invoke();
                do
                {
                    var start = Stopwatch.GetTimestamp();
                    await PairAsync();
                    pairs.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
                } while (viewer is null ? pairs.Count < 100 : !viewer.IsCompleted);
                if (viewer is not null) await viewer;
                output.WriteLine($"{mode}: {pairs.Count / total.Elapsed.TotalSeconds:F1} completed/s");
                Report("pair", pairs);
                Assert.Equal(100_000, (await reader.GetCountsAsync(id, default)).Active);
            }

            await using (var disabled = await QueueAdministrationServer.StartAsync(store))
                await MeasureAsync("disabled");

            long circuits = 0;
            var disposed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, meter) =>
            {
                if (instrument.Name == "aspnetcore.components.circuit.active")
                    meter.EnableMeasurementEvents(instrument);
            };
            listener.SetMeasurementEventCallback<long>((_, delta, _, _) =>
            {
                if (Interlocked.Add(ref circuits, delta) == 0) disposed.TrySetResult();
            });
            listener.Start();
            await using var admin = await QueueAdministrationServer.StartAsync(store, reader: reader, isReady: () => host.IsReady);
            await MeasureAsync("idle");
            using var playwright = await Playwright.CreateAsync();
            await using var browser = await playwright.Chromium.LaunchAsync();
            output.WriteLine($"Chromium {browser.Version}, .NET {Environment.Version}");
            var baseline = Heap();
            var page = await browser.NewPageAsync();
            var start = Stopwatch.GetTimestamp();
            await page.GotoAsync(new Uri(admin.Endpoint, "/$explorer/entities").AbsoluteUri);
            await page.Locator("button.skip:enabled").First.WaitForAsync();
            output.WriteLine($"interactive {Stopwatch.GetElapsedTime(start).TotalMilliseconds:F1} ms");
            Assert.Equal(1, Interlocked.Read(ref circuits));
            var queue = page.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true });
            start = Stopwatch.GetTimestamp();
            await queue.PressAsync("Enter");
            await page.Locator(".message-grid tbody tr:nth-child(100)").WaitForAsync();
            output.WriteLine($"entity + 100 {Stopwatch.GetElapsedTime(start).TotalMilliseconds:F1} ms");

            var passive = await browser.NewPageAsync();
            await passive.GotoAsync(new Uri(admin.Endpoint, "/$explorer/activity").AbsoluteUri);
            await passive.Locator("button.skip:enabled").First.WaitForAsync();
            await passive.GetByRole(AriaRole.Region, new() { Name = "Activity history" }).WaitForAsync();
            var session = await passive.Context.NewCDPSessionAsync(passive);
            await session.SendAsync("Page.setWebLifecycleState", new() { ["state"] = "frozen" });
            Assert.Equal(2, Interlocked.Read(ref circuits));
            await MeasureAsync("browse", () => BrowseAsync(page));
            host.History.Enabled = true;
            var stalled = host.History.ReadAfter();
            var metrics = ((IMetricReader)reader).GetMetrics();
            Assert.Same(metrics.Samples, ((IMetricReader)host.CreateManagementReader()).GetMetrics().Samples);
            await MeasureAsync("capture", () => BrowseAsync(page));
            var events = host.History.ReadAfter(stalled.Next);
            Assert.Contains(events.Events, e => e.Kind == DiagnosticEventKind.Completed);
            GC.KeepAlive(metrics);
            var search = await reader.SearchMessagesAsync(new(id, Subject: "absent"), 0, default);
            Assert.Equal(MessageSearchOperations.MaxScanned, search.Scanned);
            Assert.NotNull(search.NextSequence);
            await MeasureAsync("cancel", () => CancelAsync(page));
            var active = Heap();
            await session.SendAsync("Page.setWebLifecycleState", new() { ["state"] = "active" });
            await passive.EvaluateAsync("Blazor.disconnect()");
            await page.EvaluateAsync("Blazor.disconnect()");
            await disposed.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await passive.CloseAsync();
            await page.CloseAsync();
            await MeasureAsync("disconnected");
            output.WriteLine($"managed MiB before={baseline:F2} open={active:F2} closed={Heap():F2}; circuits={circuits}");
            Assert.Equal(0, Interlocked.Read(ref circuits));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static async Task SeedAsync(ServiceBusSender sender)
    {
        var small = new string('s', 256);
        var large = new string('L', 250 * 1024);
        for (int end = 200; end <= 100_000; end += 200)
        {
            bool nearLimit = end % 1000 == 0;
            await sender.SendMessagesAsync(Enumerable.Range(end - 199, nearLimit ? 199 : 200)
                .Select(i => new ServiceBusMessage(small) { MessageId = $"m{i}" }));
            if (nearLimit) await sender.SendMessageAsync(new ServiceBusMessage(large) { MessageId = $"m{end}" });
        }
    }

    private async Task BrowseAsync(IPage page)
    {
        var from = page.GetByLabel("From sequence");
        List<double> pages = [], details = [], large = [];
        for (int sequence = 50_000; sequence < 70_000; sequence += 1000)
        {
            await from.FillAsync(sequence.ToString());
            var start = Stopwatch.GetTimestamp();
            await from.PressAsync("Enter");
            await using var rows = await page.WaitForFunctionAsync(
                "n => document.querySelector('.message-grid tbody tr:nth-child(100) button')?.textContent === String(n)", sequence + 99);
            pages.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
            foreach (int i in new[] { 1, 0 })
            {
                start = Stopwatch.GetTimestamp();
                await page.Locator($"button[aria-label='Inspect {sequence + i}']").PressAsync("Enter");
                await using var body = await page.WaitForFunctionAsync("n => document.querySelector('.inspector textarea')?.value.length === n",
                    i == 0 ? 250 * 1024 : 256);
                (i == 0 ? large : details).Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
            }
        }
        Report("100 rows", pages);
        Report("256 B detail", details);
        Report("250 KiB detail", large);
    }

    private async Task CancelAsync(IPage page)
    {
        var search = page.GetByRole(AriaRole.Region, new() { Name = "Message search", Exact = true });
        await search.GetByText("Search and export messages").ClickAsync();
        await search.GetByLabel("Search body").CheckAsync();
        await search.GetByLabel("Body contains").FillAsync("absent");
        await search.GetByText("Search entity").ClickAsync();
        var cancel = search.GetByRole(AriaRole.Button, new() { Name = "Cancel" });
        await cancel.WaitForAsync();
        var start = Stopwatch.GetTimestamp();
        await cancel.PressAsync("Enter");
        await search.GetByText("Operation cancelled.").WaitForAsync();
        output.WriteLine($"cancel acknowledged {Stopwatch.GetElapsedTime(start).TotalMilliseconds:F1} ms");
    }

    private static double Heap() => GC.GetTotalMemory(forceFullCollection: true) / 1048576d;

    private void Report(string name, List<double> times)
    {
        times.Sort();
        output.WriteLine($"{name} n={times.Count} p50={times[(times.Count - 1) / 2]:F1} p95={times[(int)Math.Ceiling(times.Count * .95) - 1]:F1} ms");
    }
}

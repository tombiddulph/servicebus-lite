using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Administration;
using Xunit;
using Xunit.Abstractions;

namespace ServiceBusLite.UI.Tests;

// Run alone: the Blazor circuit counters and managed heap belong to the test process.
public sealed class ManagementPerformance(ITestOutputHelper output)
{
    // Keep enough messages to exercise history eviction even in the scaled check.
    private readonly bool _small = Environment.GetEnvironmentVariable("SBL_BENCHMARK") == "small";
    private int Total => _small ? 11_000 : 100_000;
    private int Pairs => _small ? 30 : 100;

    private sealed class BenchmarkAttribute : TheoryAttribute
    {
        public BenchmarkAttribute()
        {
            if (Environment.GetEnvironmentVariable("SBL_BENCHMARK") is not ("1" or "small"))
            {
                Skip = "Opt in with SBL_BENCHMARK=1 (or =small for the scaled harness check); see docs/maintainers/management-performance.md.";
            }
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
            var activity = (IActivityReader)reader;
            var capture = (IActivityCapture)reader;
            var id = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
            await SeedAsync(sender);
            Assert.Equal(Total, (await reader.GetCountsAsync(id, default)).Active);
            var status = activity.GetActivityStatus();
            var firstPage = activity.ReadActivity(new(status.BrokerInstanceId, status.Latest));
            Assert.Equal(100, firstPage.Events.Count);
            Assert.All(firstPage.Events, item => Assert.Equal("Published", item.Result));
            Assert.Equal(Total - 10_000, status.MissingThrough);
            Assert.Equal(Total, status.Latest);
            capture.SetCapture(false);

            async Task PairAsync()
            {
                var send = sender.SendMessageAsync(new ServiceBusMessage(new byte[256]));
                var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
                Assert.NotNull(message);
                await Task.WhenAll(send, receiver.CompleteMessageAsync(message));
            }

            async Task MeasureAsync(string mode, Func<Task>? browse = null)
            {
                for (int i = 0; i < 10; i++)
                {
                    await PairAsync();
                }

                List<double> pairs = [];
                var total = Stopwatch.StartNew();
                var viewer = browse?.Invoke();
                do
                {
                    var start = Stopwatch.GetTimestamp();
                    await PairAsync();
                    pairs.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
                } while (viewer is null ? pairs.Count < Pairs : !viewer.IsCompleted);
                if (viewer is not null)
                {
                    await viewer;
                }

                output.WriteLine($"{mode}: {pairs.Count / total.Elapsed.TotalSeconds:F1} completed/s");
                Report("pair", pairs);
                Assert.Equal(Total, (await reader.GetCountsAsync(id, default)).Active);
            }

            await using (var disabled = await NativeAdministrationServer.StartAsync(store, isReady: () => host.IsReady,
                prometheusEnabled: false))
            {
                await MeasureAsync("disabled");
            }

            long circuits = 0, opened = 0;
            var disposed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, meter) =>
            {
                if (instrument.Name == "aspnetcore.components.circuit.active")
                {
                    meter.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<long>((_, delta, _, _) =>
            {
                if (delta > 0)
                {
                    Interlocked.Add(ref opened, delta);
                }

                if (Interlocked.Add(ref circuits, delta) == 0)
                {
                    disposed.TrySetResult();
                }
            });
            listener.Start();
            await using var management = await BrowserBroker.StartManagementAsync(reader, store);
            await using var admin = await BrowserBroker.StartExplorerAsync(management);
            await MeasureAsync("idle");
            using var playwright = await Playwright.CreateAsync();
            await using var browser = await playwright.Chromium.LaunchAsync();
            output.WriteLine($"Chromium {browser.Version}, .NET {Environment.Version}");
            var baseline = Heap();
            var page = await browser.NewPageAsync();
            var entities = new Uri(admin.Endpoint, "/$explorer/entities").AbsoluteUri;
            var start = Stopwatch.GetTimestamp();
            await page.GotoAsync(entities);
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
            capture.SetCapture(true);
            var stalled = activity.GetActivityStatus();
            var metrics = ((IMetricReader)reader).GetMetrics();
            Assert.Same(metrics.Samples, ((IMetricReader)host.CreateManagementReader()).GetMetrics().Samples);
            await MeasureAsync("capture", () => BrowseAsync(page));
            var events = activity.ReadActivity(new(stalled.BrokerInstanceId, activity.GetActivityStatus().Latest));
            Assert.Contains(events.Events, e => e.Result == "Completed");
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
            var warm = Heap();
            output.WriteLine($"managed MiB before={baseline:F2} open={active:F2} closed={warm:F2}; circuits={circuits}");
            Assert.Equal(0, Interlocked.Read(ref circuits));

            for (int cycle = 1; cycle <= 3; cycle++)
            {
                disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);
                var viewer = await browser.NewPageAsync();
                await viewer.AddInitScriptAsync("""
                    window.WebSocket = class extends WebSocket {
                        constructor(...args) {
                            super(...args);
                            if (this.url.includes("/_blazor")) window.hub = this;
                        }
                    };
                    """);
                await viewer.GotoAsync(entities);
                await viewer.Locator("button.skip:enabled").First.WaitForAsync();
                start = Stopwatch.GetTimestamp();
                await viewer.RunAndWaitForWebSocketAsync(() => viewer.EvaluateAsync("window.hub.close(4001)"),
                    new() { Predicate = socket => socket.Url.Contains("/_blazor") });
                var modal = viewer.Locator("#components-reconnect-modal");
                await modal.WaitForAsync(new() { State = WaitForSelectorState.Hidden });
                await viewer.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true }).PressAsync("Enter");
                await viewer.Locator(".message-grid tbody tr:nth-child(100)").WaitForAsync();
                output.WriteLine($"cycle {cycle} reconnect + 100 {Stopwatch.GetElapsedTime(start).TotalMilliseconds:F1} ms");
                Assert.Equal(2 + cycle, Interlocked.Read(ref opened));
                Assert.Equal(1, Interlocked.Read(ref circuits));
                await BrowseAsync(viewer, singlePage: true);
                var open = Heap();
                start = Stopwatch.GetTimestamp();
                if (cycle == 3)
                {
                    // Chromium can still open loopback WebSockets while emulating offline mode.
                    await viewer.RouteWebSocketAsync("**/_blazor**", socket => socket.CloseAsync());
                    await viewer.Context.SetOfflineAsync(true);
                    await viewer.EvaluateAsync("window.hub.close(4001)");
                    await modal.WaitForAsync();
                    await viewer.CloseAsync();
                    await MeasureAsync("abrupt");
                    Assert.Equal(1, Interlocked.Read(ref circuits));
                    output.WriteLine($"abrupt retained={Heap():F2} MiB; circuits={circuits}");
                    await disposed.Task.WaitAsync(TimeSpan.FromMinutes(4));
                }
                else
                {
                    await viewer.EvaluateAsync("Blazor.disconnect()");
                    await disposed.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    await viewer.CloseAsync();
                }
                var elapsed = Stopwatch.GetElapsedTime(start);
                Assert.Equal(0, Interlocked.Read(ref circuits));
                var closed = Heap();
                output.WriteLine($"cycle {cycle} disposal={elapsed.TotalSeconds:F2} s; circuits={circuits}; " +
                    $"managed MiB open={open:F2} closed={closed:F2} delta from warm={closed - warm:F2}");
                Assert.True(closed <= warm + 4, $"Retained {closed - warm:F2} MiB above the warm disconnected heap.");
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private async Task SeedAsync(ServiceBusSender sender)
    {
        var small = new string('s', 256);
        var large = new string('L', 250 * 1024);
        for (int end = 200; end <= Total; end += 200)
        {
            bool nearLimit = end % 1000 == 0;
            await sender.SendMessagesAsync(Enumerable.Range(end - 199, nearLimit ? 199 : 200)
                .Select(i => new ServiceBusMessage(small) { MessageId = $"m{i}" }));
            if (nearLimit)
            {
                await sender.SendMessageAsync(new ServiceBusMessage(large) { MessageId = $"m{end}" });
            }
        }
    }

    private async Task BrowseAsync(IPage page, bool singlePage = false)
    {
        var from = page.GetByLabel("From sequence");
        List<double> pages = [], details = [], large = [];
        var first = _small ? 8_000 : 50_000;
        var pagesToRead = singlePage ? 1 : _small ? 3 : 20;
        for (int sequence = first; sequence < first + pagesToRead * 1000; sequence += 1000)
        {
            await from.FillAsync(sequence.ToString(CultureInfo.InvariantCulture));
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
        if (singlePage)
        {
            return;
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
        // A bounded search can finish before the next Playwright round trip.
        await search.EvaluateAsync("""
            el => {
                const observer = new MutationObserver(() => {
                    const button = [...el.querySelectorAll("button")].find(b => b.textContent === "Cancel");
                    if (button) {
                        observer.disconnect();
                        window.cancelStart = performance.now();
                        button.click();
                    }
                });
                observer.observe(el, { childList: true, subtree: true });
                window.stopObserver = () => observer.disconnect();
            }
            """);
        await search.GetByText("Search entity").ClickAsync();
        var status = search.GetByRole(AriaRole.Status);
        await search.GetByText("Operation cancelled.").Or(search.GetByText("Search paused.")).WaitForAsync();
        await page.EvaluateAsync("window.stopObserver()");
        if (await status.InnerTextAsync() == "Operation cancelled.")
        {
            var elapsed = await page.EvaluateAsync<double>("performance.now() - window.cancelStart");
            output.WriteLine($"cancel acknowledged {elapsed:F1} ms");
        }
        else
        {
            await search.GetByText("Partial results.", new() { Exact = false }).WaitForAsync();
            output.WriteLine("bounded search finished before cancellation");
        }
    }

    private static double Heap() => GC.GetTotalMemory(forceFullCollection: true) / 1048576d;

    private void Report(string name, List<double> times)
    {
        times.Sort();
        output.WriteLine($"{name} n={times.Count} p50={times[(times.Count - 1) / 2]:F1} p95={times[(int)Math.Ceiling(times.Count * .95) - 1]:F1} ms");
    }
}

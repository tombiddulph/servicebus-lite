using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Clock;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ManualBrokerClockTests
{
    private static readonly DateTimeOffset FixedStart = new(2026, 12, 26, 8, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Defaults_leave_manual_clock_disabled()
    {
        ManualClockCliArgs cli = ManualClockEnvironment.ParseArguments([]);
        Assert.False(cli.Enabled);
        Assert.Null(cli.InitialTime);

        ManualClockOptions? options = ManualClockEnvironment.Load(_ => null, cli, metadataPath: null);
        Assert.Null(options);
    }

    [Fact]
    public void Enables_manual_clock_via_environment_variable_or_cli_flag()
    {
        var fakeSystem = new ManualBrokerClock(FixedStart);

        ManualClockOptions? fromEnv = ManualClockEnvironment.Load(
            name => name == ManualClockEnvironment.EnabledVariable ? "true" : null,
            ManualClockEnvironment.ParseArguments([]),
            metadataPath: null,
            systemClock: fakeSystem);
        Assert.NotNull(fromEnv);
        Assert.Equal(FixedStart, fromEnv.InitialTime);

        ManualClockOptions? fromCli = ManualClockEnvironment.Load(
            _ => null,
            ManualClockEnvironment.ParseArguments(["--manual-clock"]),
            metadataPath: ":memory:",
            systemClock: fakeSystem);
        Assert.NotNull(fromCli);
        Assert.Equal(FixedStart, fromCli.InitialTime);
    }

    [Fact]
    public void Parses_explicit_initial_time_from_cli_or_environment()
    {
        ManualClockCliArgs splitCli = ManualClockEnvironment.ParseArguments(
            ["--manual-clock", "--manual-clock-initial-time", "2027-01-02T09:30:00Z"]);
        ManualClockOptions? fromSplitCli = ManualClockEnvironment.Load(_ => null, splitCli, metadataPath: null);
        Assert.NotNull(fromSplitCli);
        Assert.Equal(new DateTimeOffset(2027, 1, 2, 9, 30, 0, TimeSpan.Zero), fromSplitCli.InitialTime);

        ManualClockCliArgs equalsCli = ManualClockEnvironment.ParseArguments(
            ["--manual-clock", "--manual-clock-initial-time=2027-01-03T10:15:00+02:00"]);
        ManualClockOptions? fromEqualsCli = ManualClockEnvironment.Load(_ => null, equalsCli, metadataPath: null);
        Assert.NotNull(fromEqualsCli);
        Assert.Equal(new DateTimeOffset(2027, 1, 3, 8, 15, 0, TimeSpan.Zero), fromEqualsCli.InitialTime);

        ManualClockOptions? fromEnv = ManualClockEnvironment.Load(
            name => name switch
            {
                ManualClockEnvironment.EnabledVariable => "true",
                ManualClockEnvironment.InitialTimeVariable => "2027-02-01T00:00:00Z",
                _ => null
            },
            ManualClockEnvironment.ParseArguments([]),
            metadataPath: null);
        Assert.NotNull(fromEnv);
        Assert.Equal(new DateTimeOffset(2027, 2, 1, 0, 0, 0, TimeSpan.Zero), fromEnv.InitialTime);
    }

    [Fact]
    public void Rejects_sqlite_persistence_combined_with_manual_clock()
    {
        ManualClockCliArgs cli = ManualClockEnvironment.ParseArguments(["--manual-clock"]);
        InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() =>
            ManualClockEnvironment.Load(_ => null, cli, metadataPath: "C:\\temp\\broker.db"));
        Assert.Contains("SQLite", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("SERVICEBUSLITE_METADATA_PATH", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Rejects_invalid_or_conflicting_manual_clock_configuration()
    {
        Assert.Throws<ManualClockUsageException>(() => ManualClockEnvironment.ParseArguments(["--unknown"]));
        Assert.Throws<ManualClockUsageException>(() =>
            ManualClockEnvironment.ParseArguments(["--manual-clock", "--manual-clock-initial-time"]));
        Assert.Throws<ManualClockUsageException>(() =>
            ManualClockEnvironment.ParseArguments(["--manual-clock", "--manual-clock-initial-time="]));
        Assert.Throws<ManualClockUsageException>(() =>
            ManualClockEnvironment.ParseArguments([
                "--manual-clock",
                "--manual-clock-initial-time", "2026-12-26T00:00:00Z",
                "--manual-clock-initial-time", "2026-12-27T00:00:00Z"
            ]));

        Assert.Throws<InvalidOperationException>(() => ManualClockEnvironment.Load(
            name => name == ManualClockEnvironment.EnabledVariable ? "maybe" : null,
            ManualClockEnvironment.ParseArguments([]),
            metadataPath: null));

        Assert.Throws<InvalidOperationException>(() => ManualClockEnvironment.Load(
            name => name == ManualClockEnvironment.EnabledVariable ? "false" : null,
            ManualClockEnvironment.ParseArguments(["--manual-clock"]),
            metadataPath: null));

        Assert.Throws<InvalidOperationException>(() => ManualClockEnvironment.Load(
            name => name == ManualClockEnvironment.InitialTimeVariable ? "2026-12-26T00:00:00Z" : null,
            ManualClockEnvironment.ParseArguments([]),
            metadataPath: null));

        Assert.Throws<InvalidOperationException>(() => ManualClockEnvironment.Load(
            name => name == ManualClockEnvironment.InitialTimeVariable ? "2026-12-26T00:00:00Z" : null,
            ManualClockEnvironment.ParseArguments(["--manual-clock", "--manual-clock-initial-time=2026-12-26T00:00:00Z"]),
            metadataPath: null));

        Assert.Throws<InvalidOperationException>(() => ManualClockEnvironment.Load(
            name => name switch
            {
                ManualClockEnvironment.EnabledVariable => "true",
                ManualClockEnvironment.InitialTimeVariable => "not-a-timestamp",
                _ => null
            },
            ManualClockEnvironment.ParseArguments([]),
            metadataPath: null));

        Assert.Throws<InvalidOperationException>(() => ManualClockEnvironment.Load(
            name => name switch
            {
                ManualClockEnvironment.EnabledVariable => "true",
                ManualClockEnvironment.InitialTimeVariable => "9999-12-31T00:00:00Z",
                _ => null
            },
            ManualClockEnvironment.ParseArguments([]),
            metadataPath: null));
    }

    [Fact]
    public async Task Manual_clock_freezes_utc_while_relative_timestamps_use_real_elapsed_time()
    {
        var clock = new ManualBrokerClock(FixedStart);
        long startStamp = clock.GetTimestamp();
        DateTimeOffset beforeUtc = clock.GetUtcNow();

        var timerFired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using (clock.CreateTimer(static state => ((TaskCompletionSource)state!).TrySetResult(),
            timerFired, TimeSpan.FromMilliseconds(50), Timeout.InfiniteTimeSpan))
        {
            await timerFired.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }

        Assert.Equal(beforeUtc, clock.GetUtcNow());
        Assert.True(clock.GetElapsedTime(startStamp) >= TimeSpan.FromMilliseconds(25));

        var advanced = 0;
        var manager = new NativeBrokerClockManager(clock, () => advanced++);
        Assert.Throws<ArgumentOutOfRangeException>(() => manager.Advance(TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => manager.Advance(TimeSpan.FromSeconds(-1)));
        Assert.Throws<ArgumentOutOfRangeException>(() => manager.Advance(TimeSpan.FromDays(366)));
        Assert.Equal(0, advanced);

        BrokerClockStatus status = manager.Advance(TimeSpan.FromHours(12));
        Assert.Equal(BrokerClockMode.Manual, status.Mode);
        Assert.Equal(FixedStart.AddHours(12), status.UtcNow);
        Assert.Equal(1, advanced);
    }

    [Fact]
    public async Task Host_and_reader_report_clock_mode_and_current_broker_time()
    {
        using var defaultStore = new QueueMetadataStore();
        using var defaultHost = new AmqpHost(FreePort(), defaultStore);
        Assert.Equal(BrokerClockMode.System, defaultHost.ClockMode);
        Assert.Null(defaultHost.ClockManager);
        var defaultSummary = await defaultHost.CreateManagementReader().GetBrokerAsync(default);
        Assert.Equal(BrokerClockMode.System, defaultSummary.ClockMode);
        Assert.NotNull(defaultSummary.BrokerUtcNow);

        var manualClock = new ManualBrokerClock(FixedStart);
        using var manualStore = new QueueMetadataStore { Clock = manualClock };
        using var manualHost = new AmqpHost(FreePort(), manualStore, timeProvider: manualClock);
        Assert.Equal(BrokerClockMode.Manual, manualHost.ClockMode);
        Assert.NotNull(manualHost.ClockManager);
        var reader = manualHost.CreateManagementReader();
        var before = await reader.GetBrokerAsync(default);
        Assert.Equal(BrokerClockMode.Manual, before.ClockMode);
        Assert.Equal(FixedStart, before.BrokerUtcNow);

        BrokerClockStatus updated = manualHost.ClockManager.Advance(TimeSpan.FromDays(1));
        Assert.Equal(FixedStart.AddDays(1), updated.UtcNow);
        var after = await reader.GetBrokerAsync(default);
        Assert.Equal(BrokerClockMode.Manual, after.ClockMode);
        Assert.Equal(FixedStart.AddDays(1), after.BrokerUtcNow);
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

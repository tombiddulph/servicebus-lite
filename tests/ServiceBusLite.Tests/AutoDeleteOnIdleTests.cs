using System.Xml;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class AutoDeleteOnIdleTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(299)]
    public void QueueOptions_rejects_auto_delete_shorter_than_five_minutes(int seconds)
    {
        var options = new QueueOptions { AutoDeleteOnIdle = TimeSpan.FromSeconds(seconds) };
        Assert.Throws<ArgumentOutOfRangeException>(() => new MessageQueue("short", options));
    }

    [Fact]
    public void QueueOptions_accepts_five_minutes_and_max_value()
    {
        using var fiveMinutes = new MessageQueue("five", new QueueOptions { AutoDeleteOnIdle = TimeSpan.FromMinutes(5) });
        using var disabled = new MessageQueue("disabled", new QueueOptions { AutoDeleteOnIdle = TimeSpan.MaxValue });
        using var defaulted = new MessageQueue("default");

        Assert.Equal(TimeSpan.FromMinutes(5), fiveMinutes.Options.AutoDeleteOnIdle);
        Assert.Equal(TimeSpan.MaxValue, disabled.Options.AutoDeleteOnIdle);
        Assert.Equal(TimeSpan.MaxValue, defaulted.Options.AutoDeleteOnIdle);
    }

    [Fact]
    public void Policy_treats_null_and_max_value_as_disabled()
    {
        Assert.False(AutoDeleteOnIdlePolicy.IsEnabled((TimeSpan?)null));
        Assert.False(AutoDeleteOnIdlePolicy.IsEnabled(TimeSpan.MaxValue));
        Assert.False(AutoDeleteOnIdlePolicy.IsEnabled((TimeSpan?)TimeSpan.MaxValue));
        var javaRoundedMax = XmlConvert.ToTimeSpan("P10675199DT2H48M5.477S");
        Assert.NotEqual(TimeSpan.MaxValue, javaRoundedMax);
        Assert.True(AutoDeleteOnIdlePolicy.IsValid(javaRoundedMax));
        Assert.False(AutoDeleteOnIdlePolicy.IsEnabled(javaRoundedMax));
        Assert.True(AutoDeleteOnIdlePolicy.IsEnabled(TimeSpan.FromMinutes(5)));
        Assert.False(AutoDeleteOnIdlePolicy.IsValid(TimeSpan.FromSeconds(299)));
        Assert.True(AutoDeleteOnIdlePolicy.IsValid(TimeSpan.FromMinutes(5)));
        Assert.True(AutoDeleteOnIdlePolicy.IsValid(TimeSpan.MaxValue));
    }

    [Fact]
    public void ConfigJsonParser_parses_auto_delete_on_idle_for_all_entities()
    {
        const string json = """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "sbemulatorns",
                  "Queues": [{
                    "Name": "orders",
                    "Properties": {
                      "AutoDeleteOnIdle": "PT10M"
                    }
                  }],
                  "Topics": [{
                    "Name": "events",
                    "Properties": {
                      "AutoDeleteOnIdle": "PT15M"
                    },
                    "Subscriptions": [{
                      "Name": "workers",
                      "Properties": {
                        "AutoDeleteOnIdle": "P10675199DT2H48M5.4775807S"
                      }
                    }]
                  }]
                }]
              }
            }
            """;

        var config = ConfigJsonParser.Parse(json);
        Assert.Equal(TimeSpan.FromMinutes(10), Assert.Single(config.Queues).Properties.AutoDeleteOnIdle);
        Assert.Equal(TimeSpan.FromMinutes(15), Assert.Single(config.Topics).Properties.AutoDeleteOnIdle);
        Assert.Equal(TimeSpan.MaxValue, Assert.Single(config.Topics[0].Subscriptions).Properties.AutoDeleteOnIdle);
    }

    [Theory]
    [InlineData("Queues", "PT4M59S")]
    [InlineData("Queues", "PT0S")]
    [InlineData("Topics", "PT1M")]
    [InlineData("Subscriptions", "PT30S")]
    public void ConfigJsonParser_rejects_auto_delete_shorter_than_five_minutes(string scope, string duration)
    {
        var json = (scope switch
        {
            "Queues" => """{"UserConfig":{"Namespaces":[{"Name":"ns","Queues":[{"Name":"q","Properties":{"AutoDeleteOnIdle":"__DURATION__"}}]}]}}""",
            "Topics" => """{"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"t","Properties":{"AutoDeleteOnIdle":"__DURATION__"}}]}]}}""",
            _ => """{"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"t","Subscriptions":[{"Name":"s","Properties":{"AutoDeleteOnIdle":"__DURATION__"}}]}]}]}}"""
        }).Replace("__DURATION__", duration, StringComparison.Ordinal);

        Assert.Throws<ConfigurationParseException>(() => ConfigJsonParser.Parse(json));
    }

    [Fact]
    public void Disabled_queue_is_never_auto_delete_due()
    {
        var clock = new FakeTimeProvider(Start);
        using var queue = new MessageQueue("disabled", new QueueOptions { AutoDeleteOnIdle = TimeSpan.MaxValue }, clock);

        clock.Advance(TimeSpan.FromDays(365));
        queue.ProcessTimeChange();

        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));
    }

    [Fact]
    public void Activity_operations_and_dlq_reset_idle_clock_while_process_time_change_does_not()
    {
        var clock = new FakeTimeProvider(Start);
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            AutoDeleteOnIdle = TimeSpan.FromMinutes(5),
            LockDuration = TimeSpan.FromMinutes(10)
        }, clock);

        clock.Advance(TimeSpan.FromMinutes(4));
        queue.ProcessTimeChange();
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));

        // Send resets idle timer.
        queue.Enqueue(MessageHelpers.New("m1"));
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));

        // Peek resets idle timer.
        Assert.Single(queue.Peek());
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));

        // Receive resets idle timer.
        var received = queue.Receive(ReceiveMode.PeekLock);
        Assert.NotNull(received);
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));

        // RenewLock resets idle timer.
        Assert.NotNull(queue.RenewLock(received!.LockToken!));
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));

        // Abandon resets idle timer.
        Assert.Equal(SettlementResult.Success, queue.Abandon(received.LockToken!));
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));

        // Receive + DeadLetter + DLQ Peek resets parent idle timer.
        received = queue.Receive(ReceiveMode.PeekLock);
        Assert.Equal(SettlementResult.Success, queue.DeadLetter(received!.LockToken!, "test"));
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.Single(queue.DeadLetterQueue.Peek());
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));

        // Complete on DLQ resets parent idle timer.
        var dead = queue.DeadLetterQueue.Receive(ReceiveMode.PeekLock);
        Assert.Equal(SettlementResult.Success, queue.DeadLetterQueue.Complete(dead!.LockToken!));
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));

        // ProcessTimeChange alone does NOT reset idle timer.
        clock.Advance(TimeSpan.FromMinutes(1));
        queue.ProcessTimeChange();
        Assert.True(queue.IsAutoDeleteDue(clock.GetUtcNow()));
    }

    [Fact]
    public void Active_link_blocks_auto_delete_and_closing_link_resets_idle_clock()
    {
        var clock = new FakeTimeProvider(Start);
        using var queue = new MessageQueue("orders", new QueueOptions { AutoDeleteOnIdle = TimeSpan.FromMinutes(5) }, clock);

        queue.LinkOpened();
        clock.Advance(TimeSpan.FromMinutes(30));
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));

        queue.LinkClosed();
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.False(queue.IsAutoDeleteDue(clock.GetUtcNow()));

        clock.Advance(TimeSpan.FromMinutes(1));
        Assert.True(queue.IsAutoDeleteDue(clock.GetUtcNow()));
    }
}

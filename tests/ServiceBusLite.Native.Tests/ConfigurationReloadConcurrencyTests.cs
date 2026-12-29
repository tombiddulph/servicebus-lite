using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transactions;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ConfigurationReloadConcurrencyTests
{
    [Fact]
    public async Task Prepared_send_racing_failed_reload_expands_the_restored_subscription_route()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(
            ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"local",
                  "Queues":[{"Name":"old"},{"Name":"dest"}],
                  "Topics":[{"Name":"events","Subscriptions":[{"Name":"sub"}]}]
                }]}}
                """
            ),
            Assert.Fail
        );
        using var queues = new NativeQueues(store, TimeProvider.System);
        var subscription = queues.Routing.GetTopic("events").Subscriptions["sub"];
        Assert.True(queues.Registry.TryGet("dest", out var dest));
        using var fixture = TransactionListenerFixture.Start(registry =>
            registry.Register("dest", dest.Queue)
        );
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("dest");
        var link = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        var txnId = (await client.DeclareAsync()).TxnId.AsSpan().ToArray();
        var message = AmqpMessageCodec.DecodeSingle(
            TransactionTestClient.CreateDataMessage("body", "prepared")
        );
        var route = new NativeTransactionRoute(
            [new NativeTransactionSend(subscription, message, null)],
            [subscription]
        );
        var staged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sender = new Thread(() =>
        {
            try
            {
                fixture.Transactions.StagePreparedSend(link, txnId, route, queues.Routing);
                staged.SetResult();
            }
            catch (Exception ex)
            {
                staged.SetException(ex);
            }
        })
        {
            IsBackground = true,
        };

        var read = store.ReadRuntimeState!;
        store.ReadRuntimeState = name =>
        {
            if (subscription.Options.ForwardTo == "dest")
            {
                // The final removal check runs with the staged route visible and
                // registry gated. Force the staging thread to reach that gate.
                sender.Start();
                Assert.True(
                    SpinWait.SpinUntil(
                        () => (sender.ThreadState & ThreadState.WaitSleepJoin) != 0,
                        TimeSpan.FromSeconds(5)
                    )
                );
                throw new InvalidOperationException("abort after staging options");
            }
            return read(name);
        };
        var update = ConfigJsonParser.Parse(
            """
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[{"Name":"dest"}],
              "Topics":[{"Name":"events","Subscriptions":[{"Name":"sub","Properties":{"ForwardTo":"dest"}}]}]
            }]}}
            """
        );
        Assert.Throws<InvalidOperationException>(() => store.ApplyConfiguration(update));
        await staged.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsType<Accepted>(await client.DischargeAsync(txnId, fail: false));
        Assert.Equal("prepared", Assert.Single(subscription.Peek(1)).MessageId);
        Assert.Empty(dest.Queue.Peek(1));
    }

    [Fact]
    public void Immediate_receive_after_queue_unlock_observes_forwarding_history_first()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(
            ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"local",
                  "Queues":[{"Name":"source"},{"Name":"dest"},{"Name":"old"}]
                }]}}
                """
            ),
            Assert.Fail
        );
        using var queues = new NativeQueues(store, TimeProvider.System);
        Assert.True(queues.Registry.TryGet("source", out var source));
        Assert.True(queues.Registry.TryGet("dest", out var dest));
        source.Queue.Enqueue(new Broker.Message { Payload = [1], MessageId = "before" });
        var read = store.ReadRuntimeState!;
        store.ReadRuntimeState = name =>
        {
            if (dest.Queue.Count != 0)
            {
                // This callback runs immediately after releasing the queues,
                // before publishing registry notifications.
                queues.Routing.ActiveReload!.Reschedule = () =>
                    Assert.NotNull(dest.Queue.Receive(ReceiveMode.ReceiveAndDelete));
            }
            return read(name);
        };
        Assert.True(
            store
                .ApplyConfiguration(
                    ConfigJsonParser.Parse(
                        """
                        {"UserConfig":{"Namespaces":[{"Name":"local",
                          "Queues":[{"Name":"source","Properties":{"ForwardTo":"dest"}},{"Name":"dest"}]
                        }]}}
                        """
                    )
                )
                .Applied
        );
        var events = queues.Registry.History!.Snapshot().Events;
        var forwarded = Assert.Single(events, e => e.Kind == DiagnosticEventKind.Forwarded);
        var received = Assert.Single(events, e => e.Kind == DiagnosticEventKind.ReceivedAndDeleted);
        Assert.True(forwarded.Cursor.Position < received.Cursor.Position);
    }
}

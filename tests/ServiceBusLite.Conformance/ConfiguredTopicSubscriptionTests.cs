using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class ConfiguredTopicSubscriptionTests
{
    [Fact]
    public async Task Topic_ttl_ceiling_expires_into_each_subscription_own_dead_letter_queue()
    {
        var config = Broker.Configuration.ConfigJsonParser.Parse("""
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Topics": [{
                    "Name": "ttl-events",
                    "Properties": { "DefaultMessageTimeToLive": "PT1S" },
                    "Subscriptions": [
                      {
                        "Name": "first",
                        "Properties": {
                          "DefaultMessageTimeToLive": "PT10S",
                          "DeadLetteringOnMessageExpiration": true
                        }
                      },
                      {
                        "Name": "second",
                        "Properties": {
                          "DefaultMessageTimeToLive": "PT20S",
                          "DeadLetteringOnMessageExpiration": true
                        }
                      }
                    ]
                  }]
                }]
              }
            }
            """);
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.AddTopic(config.Topics.Single());
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("ttl-events");
        await using var firstDlq = client.CreateReceiver("ttl-events", "first",
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        await using var secondDlq = client.CreateReceiver("ttl-events", "second",
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });

        await sender.SendMessageAsync(new ServiceBusMessage("expires at topic ttl"), ct);
        var first = await firstDlq.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        var second = await secondDlq.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);

        Assert.NotNull(first);
        Assert.NotNull(second);
        Assert.Equal("MessageTimeToLiveExpired", first.DeadLetterReason);
        Assert.Equal("MessageTimeToLiveExpired", second.DeadLetterReason);
        await firstDlq.CompleteMessageAsync(first, ct);
        await secondDlq.CompleteMessageAsync(second, ct);
    }

    [Fact]
    public async Task Configured_subscription_delivery_settings_and_settlement_are_isolated()
    {
        var config = Broker.Configuration.ConfigJsonParser.Parse("""
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Topics": [{
                    "Name": "delivery-events",
                    "Subscriptions": [
                      {
                        "Name": "limited",
                        "Properties": { "LockDuration": "PT4S", "MaxDeliveryCount": 2 }
                      },
                      {
                        "Name": "peer",
                        "Properties": { "MaxDeliveryCount": 5 }
                      }
                    ]
                  }]
                }]
              }
            }
            """);
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.AddTopic(config.Topics.Single());
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("delivery-events");
        await using var limited = client.CreateReceiver("delivery-events", "limited");
        await using var limitedDlq = client.CreateReceiver("delivery-events", "limited",
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        await using var peer = client.CreateReceiver("delivery-events", "peer");
        await using var peerDlq = client.CreateReceiver("delivery-events", "peer",
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });

        await sender.SendMessageAsync(new ServiceBusMessage("independent copies"), ct);
        var first = await limited.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(first);
        Assert.InRange(first.LockedUntil - DateTimeOffset.UtcNow,
            TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(5));
        await limited.AbandonMessageAsync(first, cancellationToken: ct);

        var second = await limited.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(second);
        Assert.Equal(2, second.DeliveryCount);
        await limited.AbandonMessageAsync(second, cancellationToken: ct);

        var dead = await limitedDlq.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(dead);
        Assert.Equal("MaxDeliveryCountExceeded", dead.DeadLetterReason);
        await limitedDlq.CompleteMessageAsync(dead, ct);

        var unaffected = await peer.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(unaffected);
        Assert.Equal("independent copies", unaffected.Body.ToString());
        Assert.Equal(1, unaffected.DeliveryCount);
        await peer.CompleteMessageAsync(unaffected, ct);
        Assert.Null(await peerDlq.ReceiveMessageAsync(TimeSpan.FromMilliseconds(200), ct));
    }

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

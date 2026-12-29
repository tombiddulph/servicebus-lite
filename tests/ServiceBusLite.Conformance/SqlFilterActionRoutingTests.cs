using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class SqlFilterActionRoutingTests
{
    [Fact]
    public async Task Sdk_decimal_and_offset_properties_route_by_exact_value_and_instant()
    {
        var config = Broker.Configuration.ConfigJsonParser.Parse(
            """
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{
              "Name":"prices","Subscriptions":[
                {"Name":"original"},
                {"Name":"matched","Rules":[{"Name":"compare","Properties":{"FilterType":"Sql",
                  "SqlFilter":{"SqlExpression":"user.Price > 10 AND user.Price = user.Price AND user.Later > user.Earlier AND user.Earlier = user.Same AND user.Same = user.Utc"}}}]},
                {"Name":"acted","Rules":[{"Name":"adjust","Properties":{"FilterType":"Sql",
                  "SqlFilter":{"SqlExpression":"Price > Floor AND Later > Earlier"},
                  "Action":{"SqlExpression":"SET Total = property('Price') * 2; SET Stamp = Earlier"}}}]}
              ]
            }]}]}}
            """
        );
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.AddTopic(config.Topics.Single());
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("prices");
        await using var original = client.CreateReceiver("prices", "original");
        await using var matched = client.CreateReceiver("prices", "matched");
        await using var acted = client.CreateReceiver("prices", "acted");

        const decimal price = 12.340000000000000000000000001m;
        var earlier = new DateTimeOffset(2026, 1, 1, 12, 0, 0, TimeSpan.FromHours(5));
        var same = earlier.ToOffset(TimeSpan.FromHours(-4));
        ServiceBusMessage Draft(decimal amount, DateTimeOffset later) =>
            new("payload")
            {
                ApplicationProperties =
                {
                    ["Floor"] = 12.34m,
                    ["Price"] = amount,
                    ["Earlier"] = earlier,
                    ["Same"] = same,
                    ["Later"] = later,
                    ["Utc"] = earlier.UtcDateTime,
                },
            };

        await sender.SendMessageAsync(Draft(price, same.AddTicks(1)), ct);
        await sender.SendMessageAsync(Draft(10m, same.AddTicks(1)), ct);
        await sender.SendMessageAsync(Draft(price, same), ct);

        foreach (var receiver in new[] { original, matched, acted })
        {
            var copies = await receiver.PeekMessagesAsync(4, cancellationToken: ct);
            Assert.Equal(receiver == original ? 3 : 1, copies.Count);
            var properties = copies[0].ApplicationProperties;
            Assert.Equal(price, Assert.IsType<decimal>(properties["Price"]));
            Assert.Equal(earlier, Assert.IsType<DateTimeOffset>(properties["Earlier"]));
            Assert.Equal(same.AddTicks(1), Assert.IsType<DateTimeOffset>(properties["Later"]));
            if (receiver == acted)
            {
                Assert.Equal(price * 2, Assert.IsType<decimal>(properties["Total"]));
                Assert.Equal(earlier, Assert.IsType<DateTimeOffset>(properties["Stamp"]));
            }
            else
            {
                Assert.False(properties.ContainsKey("Total"));
                Assert.False(properties.ContainsKey("Stamp"));
            }
        }
    }

    [Fact]
    public async Task Sql_filter_routes_matching_integer_but_not_nonmatching_or_missing_property()
    {
        var config = Broker.Configuration.ConfigJsonParser.Parse(
            """
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{
              "Name":"parcel-events","Subscriptions":[{"Name":"priority","Rules":[{
                "Name":"priority-rule","Properties":{"FilterType":"Sql",
                  "SqlFilter":{"SqlExpression":"user.Priority = 2"}}
              }]}]
            }]}]}}
            """
        );
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.AddTopic(config.Topics.Single());
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("parcel-events");
        await using var receiver = client.CreateReceiver("parcel-events", "priority");

        await sender.SendMessageAsync(new ServiceBusMessage("missing"), ct);
        await sender.SendMessageAsync(
            new ServiceBusMessage("other") { ApplicationProperties = { ["Priority"] = 1 } },
            ct
        );
        await sender.SendMessageAsync(
            new ServiceBusMessage("match") { ApplicationProperties = { ["Priority"] = 2 } },
            ct
        );

        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(message);
        Assert.Equal("match", message.Body.ToString());
        await receiver.CompleteMessageAsync(message, ct);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Fact]
    public async Task Arithmetic_and_function_filters_route_expected_messages()
    {
        var config = Broker.Configuration.ConfigJsonParser.Parse(
            """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Topics": [{
                    "Name": "sql-filter-events",
                    "Subscriptions": [
                      {
                        "Name": "arith",
                        "Rules": [{
                          "Name": "calc",
                          "Properties": {
                            "FilterType": "Sql",
                            "SqlFilter": {
                              "SqlExpression": "(user.Qty * user.Price + 5) >= 25 AND property('my-tag') = 'hot' AND newid() IS NOT NULL"
                            }
                          }
                        }]
                      },
                      {
                        "Name": "divzero",
                        "Rules": [{
                          "Name": "safe",
                          "Properties": {
                            "FilterType": "Sql",
                            "SqlFilter": {
                              "SqlExpression": "user.Qty / 0 = 0 OR user.Qty % 0 = 0"
                            }
                          }
                        }]
                      }
                    ]
                  }]
                }]
              }
            }
            """
        );

        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.AddTopic(config.Topics.Single());
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("sql-filter-events");
        await using var arithReceiver = client.CreateReceiver("sql-filter-events", "arith");
        await using var divZeroReceiver = client.CreateReceiver("sql-filter-events", "divzero");

        var nonMatching = new ServiceBusMessage("skip")
        {
            ApplicationProperties =
            {
                ["Qty"] = 2,
                ["Price"] = 5,
                ["my-tag"] = "hot",
            },
        };
        var matching = new ServiceBusMessage("match")
        {
            ApplicationProperties =
            {
                ["Qty"] = 4,
                ["Price"] = 5,
                ["my-tag"] = "hot",
            },
        };

        await sender.SendMessageAsync(nonMatching, ct);
        await sender.SendMessageAsync(matching, ct);

        var received = await arithReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        Assert.Equal("match", received.Body.ToString());
        await arithReceiver.CompleteMessageAsync(received, ct);

        Assert.Null(await arithReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
        Assert.Null(await divZeroReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Fact]
    public async Task Actions_apply_arithmetic_functions_remove_and_writable_sys_properties_end_to_end()
    {
        var config = Broker.Configuration.ConfigJsonParser.Parse(
            """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Topics": [{
                    "Name": "sql-action-events",
                    "Subscriptions": [
                      {
                        "Name": "acted",
                        "Rules": [{
                          "Name": "transform",
                          "Properties": {
                            "FilterType": "Sql",
                            "SqlFilter": { "SqlExpression": "user.Count > 0" },
                            "Action": {
                              "SqlExpression": "SET user.Total = user.Count * 10 + 5; SET user.GeneratedId = newid(); SET user.Dynamic = property('extra-key'); REMOVE user.Temp; REMOVE Scratch; SET sys.Label = 'rewritten-' + user.Count; SET sys.CorrelationId = newid(); SET sys.To = 'target-dest'; SET sys.ReplyTo = 'reply-dest'; SET sys.ReplyToSessionId = 'reply-sess'; SET sys.SessionId = 'new-session'; SET sys.ContentType = 'application/json'; SET sys.MessageId = 'rewritten-msg-1'; SET sys.PartitionKey = 'pk-new'; SET sys.TimeToLive = '00:02:00'; SET sys.ScheduledEnqueueTimeUtc = '2030-06-07T08:09:10Z'"
                            }
                          }
                        }]
                      },
                      {
                        "Name": "original"
                      }
                    ]
                  }]
                }]
              }
            }
            """
        );

        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.AddTopic(config.Topics.Single());
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("sql-action-events");
        await using var actedReceiver = client.CreateReceiver("sql-action-events", "acted");
        await using var originalReceiver = client.CreateReceiver("sql-action-events", "original");

        var message = new ServiceBusMessage("payload")
        {
            MessageId = "orig-msg-1",
            Subject = "orig-subject",
            CorrelationId = "orig-corr",
            To = "orig-to",
            ReplyTo = "orig-reply",
            ReplyToSessionId = "orig-reply-sess",
            SessionId = "orig-key",
            PartitionKey = "orig-key",
            ContentType = "text/plain",
            TimeToLive = TimeSpan.FromMinutes(10),
            ApplicationProperties =
            {
                ["Count"] = 3,
                ["extra-key"] = "found-it",
                ["Temp"] = "drop-me",
                ["Scratch"] = "drop-me-too",
            },
        };

        await sender.SendMessageAsync(message, ct);

        var acted = await actedReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(acted);
        Assert.Equal("payload", acted.Body.ToString());

        // User properties modified by arithmetic, functions, and REMOVE
        Assert.Equal(35L, acted.ApplicationProperties["Total"]);
        Assert.True(
            Guid.TryParse(Assert.IsType<string>(acted.ApplicationProperties["GeneratedId"]), out _)
        );
        Assert.Equal("found-it", acted.ApplicationProperties["Dynamic"]);
        Assert.False(acted.ApplicationProperties.ContainsKey("Temp"));
        Assert.False(acted.ApplicationProperties.ContainsKey("Scratch"));

        // Writable sys.* properties reflected on received AMQP message
        Assert.Equal("rewritten-3", acted.Subject);
        Assert.True(Guid.TryParse(acted.CorrelationId, out _));
        Assert.NotEqual("orig-corr", acted.CorrelationId);
        Assert.Equal("target-dest", acted.To);
        Assert.Equal("reply-dest", acted.ReplyTo);
        Assert.Equal("reply-sess", acted.ReplyToSessionId);
        Assert.Equal("new-session", acted.SessionId);
        Assert.Equal("application/json", acted.ContentType);
        Assert.Equal("rewritten-msg-1", acted.MessageId);
        Assert.Equal("pk-new", acted.PartitionKey);
        Assert.InRange(acted.TimeToLive, TimeSpan.FromSeconds(115), TimeSpan.FromSeconds(121));
        Assert.Equal(
            new DateTimeOffset(2030, 6, 7, 8, 9, 10, TimeSpan.Zero),
            acted.ScheduledEnqueueTime
        );
        await actedReceiver.CompleteMessageAsync(acted, ct);

        // Peer subscription without action receives the untouched original message
        var original = await originalReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(original);
        Assert.Equal("orig-msg-1", original.MessageId);
        Assert.Equal("orig-subject", original.Subject);
        Assert.Equal("orig-corr", original.CorrelationId);
        Assert.Equal("orig-to", original.To);
        Assert.Equal("orig-reply", original.ReplyTo);
        Assert.Equal("orig-reply-sess", original.ReplyToSessionId);
        Assert.Equal("orig-key", original.SessionId);
        Assert.Equal("orig-key", original.PartitionKey);
        Assert.Equal("text/plain", original.ContentType);
        Assert.Equal("drop-me", original.ApplicationProperties["Temp"]);
        Assert.Equal("drop-me-too", original.ApplicationProperties["Scratch"]);
        Assert.False(original.ApplicationProperties.ContainsKey("Total"));
        await originalReceiver.CompleteMessageAsync(original, ct);
    }

    private static ServiceBusClient CreateClient(int port) =>
        new(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions
                {
                    MaxRetries = 0,
                    TryTimeout = TimeSpan.FromSeconds(10),
                },
            }
        );

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

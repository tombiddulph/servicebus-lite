using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Xml.Linq;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using Xunit;
using BrokerCorrelationRuleFilter = ServiceBusLite.Broker.Configuration.CorrelationRuleFilter;
using BrokerSqlRuleFilter = ServiceBusLite.Broker.Configuration.SqlRuleFilter;

namespace ServiceBusLite.Conformance.Administration;

public sealed class SubscriptionRuleXmlWireTests
{
    [Fact]
    public async Task Converts_official_sdk_subscription_and_rule_wire_xml()
    {
        await using var receiver = await WireReceiver.StartAsync(3);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = timeout.Token;
        var admin = new ServiceBusAdministrationClient(
            $"Endpoint=sb://127.0.0.1:{receiver.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions { Retry = { MaxRetries = 0 } });

        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("events", "updates")
        {
            DeadLetteringOnMessageExpiration = true,
            DefaultMessageTimeToLive = TimeSpan.FromHours(1),
            LockDuration = TimeSpan.FromSeconds(30),
            MaxDeliveryCount = 7
        }, ct);
        await admin.CreateRuleAsync("events", "updates", new CreateRuleOptions(
            "priority",
            new Azure.Messaging.ServiceBus.Administration.SqlRuleFilter("user.Priority >= 2"))
        {
            Action = new SqlRuleAction("SET user.Route = 'high'")
        }, ct);
        var correlation = new Azure.Messaging.ServiceBus.Administration.CorrelationRuleFilter
        {
            CorrelationId = "corr-1",
            Subject = "notice"
        };
        correlation.ApplicationProperties["region"] = "west";
        correlation.ApplicationProperties["priority"] = 2;
        await admin.CreateRuleAsync("events", "updates", new CreateRuleOptions("notice", correlation), ct);
        await receiver.WaitForRequestsAsync(3, ct);

        var subscription = SubscriptionRuleXmlParser.ParseSubscription("updates", receiver.Requests[0]);
        Assert.Equal(TimeSpan.FromSeconds(30), subscription.Properties.LockDuration);
        Assert.Equal(TimeSpan.FromHours(1), subscription.Properties.DefaultMessageTimeToLive);
        Assert.Equal(7, subscription.Properties.MaxDeliveryCount);
        Assert.True(subscription.Properties.DeadLetteringOnMessageExpiration);

        // SDK 7.21 emits the default as DefaultRuleDescription/Filter xsi:type="TrueFilter",
        // SqlExpression "1=1", empty Parameters, then Name "$Default".
        var wire = XDocument.Parse(receiver.Requests[0]);
        XNamespace serviceBus = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
        XNamespace xsi = "http://www.w3.org/2001/XMLSchema-instance";
        var defaultRule = wire.Descendants(serviceBus + "DefaultRuleDescription").Single();
        Assert.Equal("$Default", (string?)defaultRule.Element(serviceBus + "Name"));
        Assert.Equal("TrueFilter", (string?)defaultRule.Element(serviceBus + "Filter")?.Attribute(xsi + "type"));
        Assert.Equal("1=1", (string?)defaultRule.Element(serviceBus + "Filter")?.Element(serviceBus + "SqlExpression"));
        Assert.Empty(defaultRule.Element(serviceBus + "Filter")!.Element(serviceBus + "Parameters")!.Elements());
        var defaultConfiguration = Assert.IsType<BrokerSqlRuleFilter>(Assert.Single(subscription.Rules).Filter);
        Assert.Equal("1=1", defaultConfiguration.Expression);

        var sqlRule = SubscriptionRuleXmlParser.ParseRule(receiver.Requests[1]);
        Assert.Equal("priority", sqlRule.Name);
        Assert.Equal("user.Priority >= 2", Assert.IsType<BrokerSqlRuleFilter>(sqlRule.Filter).Expression);
        Assert.Equal("SET user.Route = 'high'", sqlRule.ActionExpression);

        var correlationRule = SubscriptionRuleXmlParser.ParseRule(receiver.Requests[2]);
        Assert.Equal("notice", correlationRule.Name);
        var correlationFilter = Assert.IsType<BrokerCorrelationRuleFilter>(correlationRule.Filter);
        Assert.Equal("corr-1", correlationFilter.CorrelationId);
        Assert.Equal("notice", correlationFilter.Label);
        Assert.Equal("west", correlationFilter.Properties["region"].GetString());
        Assert.Equal(2, correlationFilter.Properties["priority"].GetInt32());
    }

    [Fact]
    public void Parses_rule_scalars_directly_and_applies_supplied_sql_limits()
    {
        const string sqlRule = """
            <entry xmlns="http://www.w3.org/2005/Atom">
              <content type="application/xml">
                <RuleDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
                  <Name>limited</Name>
                  <Filter xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="SqlFilter">
                    <SqlExpression>a = 1 AND b = 2</SqlExpression>
                  </Filter>
                </RuleDescription>
              </content>
            </entry>
            """;
        Assert.Equal("a = 1 AND b = 2",
            Assert.IsType<BrokerSqlRuleFilter>(SubscriptionRuleXmlParser.ParseRule(sqlRule).Filter).Expression);
        Assert.Throws<ConfigurationParseException>(() =>
            SubscriptionRuleXmlParser.ParseRule(sqlRule, new SqlOptions { MaxExpressions = 1 }));

        const string correlationRule = """
            <entry xmlns="http://www.w3.org/2005/Atom">
              <content type="application/xml">
                <RuleDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
                  <Name>typed</Name>
                  <Filter xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CorrelationFilter">
                    <Properties>
                      <KeyValueOfstringanyType>
                        <Key>flag</Key>
                        <Value xmlns:xsd="http://www.w3.org/2001/XMLSchema" xsi:type="xsd:boolean">true</Value>
                      </KeyValueOfstringanyType>
                      <KeyValueOfstringanyType>
                        <Key>number</Key>
                        <Value xmlns:xsd="http://www.w3.org/2001/XMLSchema" xsi:type="xsd:unsignedLong">18446744073709551615</Value>
                      </KeyValueOfstringanyType>
                    </Properties>
                  </Filter>
                </RuleDescription>
              </content>
            </entry>
            """;
        var correlation = Assert.IsType<BrokerCorrelationRuleFilter>(
            SubscriptionRuleXmlParser.ParseRule(correlationRule).Filter);
        Assert.True(correlation.Properties["flag"].GetBoolean());
        Assert.Equal(ulong.MaxValue, correlation.Properties["number"].GetUInt64());
    }

    [Fact]
    public void Parses_subscription_auto_delete_on_idle_and_rejects_short_windows_and_unsupported_features()
    {
        const string valid = """
            <entry xmlns="http://www.w3.org/2005/Atom">
              <content type="application/xml">
                <SubscriptionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
                  <AutoDeleteOnIdle>PT1H</AutoDeleteOnIdle>
                </SubscriptionDescription>
              </content>
            </entry>
            """;

        var parsed = SubscriptionRuleXmlParser.ParseSubscription("updates", valid);
        Assert.Equal(TimeSpan.FromHours(1), parsed.Properties.AutoDeleteOnIdle);

        const string tooShort = """
            <entry xmlns="http://www.w3.org/2005/Atom">
              <content type="application/xml">
                <SubscriptionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
                  <AutoDeleteOnIdle>PT4M59S</AutoDeleteOnIdle>
                </SubscriptionDescription>
              </content>
            </entry>
            """;

        Assert.Throws<ConfigurationParseException>(() => SubscriptionRuleXmlParser.ParseSubscription("updates", tooShort));

        const string unsupported = """
            <entry xmlns="http://www.w3.org/2005/Atom">
              <content type="application/xml">
                <SubscriptionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
                  <EnablePartitioning>true</EnablePartitioning>
                </SubscriptionDescription>
              </content>
            </entry>
            """;

        Assert.Throws<NotSupportedException>(() => SubscriptionRuleXmlParser.ParseSubscription("updates", unsupported));
    }

    private sealed class WireReceiver : IAsyncDisposable
    {
        private readonly HttpListener _listener = new();
        private readonly Task _loop;
        private readonly int _requestCount;
        private readonly List<string> _requests = [];

        private WireReceiver(int port, int requestCount)
        {
            Port = port;
            _requestCount = requestCount;
            _listener.Prefixes.Add($"http://127.0.0.1:{port}/");
            _listener.Start();
            _loop = RunAsync();
        }

        public int Port { get; }
        public List<string> Requests => _requests;

        public static Task<WireReceiver> StartAsync(int requestCount)
        {
            using var socket = new TcpListener(IPAddress.Loopback, 0);
            socket.Start();
            var port = ((IPEndPoint)socket.LocalEndpoint).Port;
            socket.Stop();
            return Task.FromResult(new WireReceiver(port, requestCount));
        }

        public async Task WaitForRequestsAsync(int count, CancellationToken cancellationToken)
        {
            await _loop.WaitAsync(cancellationToken);
            Assert.Equal(count, _requests.Count);
        }

        public async ValueTask DisposeAsync()
        {
            if (_loop.IsCompleted)
            {
                _listener.Close();
                await _loop;
                return;
            }
            _listener.Close();
            try
            {
                await _loop;
            }
            catch (Exception exception) when (exception is HttpListenerException or ObjectDisposedException)
            {
                // Closing the listener cancels a pending accept when a test exits early.
            }
        }

        private async Task RunAsync()
        {
            try
            {
                while (_requests.Count < _requestCount)
                {
                    var context = await _listener.GetContextAsync();
                    using var reader = new StreamReader(context.Request.InputStream, context.Request.ContentEncoding);
                    var body = await reader.ReadToEndAsync();
                    _requests.Add(body);

                    var entry = XElement.Parse(body);
                    var name = context.Request.Url!.AbsolutePath.Split('/').Last();
                    entry.AddFirst(new XElement(entry.Name.Namespace + "title", name));
                    var responseBody = entry.ToString(SaveOptions.DisableFormatting);
                    var bytes = Encoding.UTF8.GetBytes(responseBody);
                    context.Response.StatusCode = 200;
                    context.Response.ContentType = "application/atom+xml;type=entry;charset=utf-8";
                    context.Response.ContentLength64 = bytes.Length;
                    await context.Response.OutputStream.WriteAsync(bytes);
                    context.Response.Close();
                }
            }
            catch (Exception exception) when (exception is HttpListenerException or ObjectDisposedException)
            {
                if (_requests.Count < _requestCount)
                {
                    throw;
                }
            }
        }
    }
}

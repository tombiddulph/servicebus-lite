using System.Net;
using System.Net.Sockets;
using Amqp;
using Amqp.Framing;
using Amqp.Sasl;
using Amqp.Types;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;
using AmqpMessage = Amqp.Message;

namespace ServiceBusLite.Conformance;

[Collection("sessions")]
public sealed class SessionOwnershipTests
{
    [Fact]
    public async Task Management_session_operations_bind_to_the_actual_owner_connection_and_link()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"guarded","Properties":{"RequiresSession":true,"LockDuration":"PT30S"}}
            ]}]}}
            """), _ => Assert.Fail("Unexpected warning."));
        using var host = new AmqpHost(port, store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;

        var factory = new ConnectionFactory { SASL = { Profile = SaslProfile.Anonymous } };
        var ownerConnection = await factory.CreateAsync(new Address($"amqp://127.0.0.1:{port}"), ct);
        try
        {
            var ownerSession = new Session(ownerConnection);
            var attached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var source = new Source
            {
                Address = "guarded",
                FilterSet = new Map { [new Symbol("com.microsoft:session-filter")] = "owned-session" }
            };
            var ownerLink = new ReceiverLink(ownerSession, "known-owner-link",
                new Attach { Source = source, Target = new Target() },
                (_, _) => attached.TrySetResult());
            await attached.Task.WaitAsync(ct);

            var ownerResponse = await SendManagementAsync(ownerConnection, port, "guarded",
                "com.microsoft:get-session-state", "owned-session", "known-owner-link", ct);
            Assert.Equal(200, ownerResponse.StatusCode);

            await using var client = new ServiceBusClient(
                $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
                new ServiceBusClientOptions
                {
                    RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
                });
            var conflict = await Assert.ThrowsAsync<ServiceBusException>(() =>
                client.AcceptSessionAsync("guarded", "owned-session", cancellationToken: ct));
            Assert.Equal(ServiceBusFailureReason.SessionCannotBeLocked, conflict.Reason);

            var spooferConnection = await factory.CreateAsync(new Address($"amqp://127.0.0.1:{port}"), ct);
            try
            {
                var spoof = await SendManagementAsync(spooferConnection, port, "guarded",
                    "com.microsoft:get-session-state", "owned-session", "known-owner-link", ct);
                Assert.Equal(410, spoof.StatusCode);
                Assert.Equal("com.microsoft:session-lock-lost", spoof.ErrorCondition);

                var noOwner = await SendManagementAsync(spooferConnection, port, "guarded",
                    "com.microsoft:get-session-state", "owned-session", null, ct);
                Assert.Equal(410, noOwner.StatusCode);
                Assert.Equal("com.microsoft:session-lock-lost", noOwner.ErrorCondition);
            }
            finally
            {
                await spooferConnection.CloseAsync(TimeSpan.FromSeconds(5));
            }
        }
        finally
        {
            await ownerConnection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    private static async Task<(int StatusCode, string? ErrorCondition)> SendManagementAsync(
        Connection connection, int port, string queue, string operation, string sessionId,
        string? associatedLink, CancellationToken cancellationToken)
    {
        var session = new Session(connection);
        var managementAddress = "/" + queue.ToUpperInvariant() + "/$MANAGEMENT";
        var replyTo = "reply-" + Guid.NewGuid().ToString("N");
        var responseAttached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var requestAttached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var responseLink = new ReceiverLink(session, "resp-" + Guid.NewGuid().ToString("N"), new Attach
        {
            Source = new Source { Address = managementAddress },
            Target = new Target { Address = replyTo }
        }, (_, _) => responseAttached.TrySetResult());
        var requestLink = new SenderLink(session, "req-" + Guid.NewGuid().ToString("N"), new Attach
        {
            Source = new Source { Address = "request-source" },
            Target = new Target { Address = managementAddress }
        }, (_, _) => requestAttached.TrySetResult());
        await Task.WhenAll(responseAttached.Task, requestAttached.Task).WaitAsync(cancellationToken);
        responseLink.SetCredit(1);

        var request = new AmqpMessage(new Map { ["session-id"] = sessionId })
        {
            Properties = new Properties
            {
                MessageId = Guid.NewGuid().ToString("N"),
                ReplyTo = replyTo
            },
            ApplicationProperties = new ApplicationProperties
            {
                ["operation"] = operation
            }
        };
        if (associatedLink is not null)
        {
            request.ApplicationProperties["associated-link-name"] = associatedLink;
        }

        requestLink.Send(request, TimeSpan.FromSeconds(5));

        using var response = await responseLink.ReceiveAsync(TimeSpan.FromSeconds(5));
        var properties = response.ApplicationProperties;
        return (Convert.ToInt32(properties["statusCode"], System.Globalization.CultureInfo.InvariantCulture),
            properties["errorCondition"]?.ToString());
    }

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Sasl;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class CbsEndpointTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    private static readonly DateTimeOffset Now = new(2026, 3, 2, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Secured_endpoint_validates_requests_and_preserves_typed_correlation()
    {
        var clock = new FixedTimeProvider(Now);
        long expectedConnectionId = -1;
        var calls = new ConcurrentQueue<ValidationCall>();
        var endpoint = new NativeCbsEndpoint(
            (connectionId, tokenType, audience, token, now) =>
            {
                calls.Enqueue(new ValidationCall(connectionId, tokenType, audience, token, now));
                return connectionId == expectedConnectionId &&
                    tokenType == "servicebus.windows.net:sastoken" &&
                    audience == "amqp://127.0.0.1/orders" &&
                    token is "token-value" or "token-data" &&
                    now == Now
                    ? NativeCbsTokenValidation.Accepted
                    : NativeCbsTokenValidation.Rejected;
            },
            clock);
        using var fixture = new ListenerFixture(endpoint, clock);
        int openedBefore = CountOpened(fixture);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            expectedConnectionId = await WaitForNewConnectionAfterAsync(fixture, openedBefore);
            var session = await OpenSessionAsync(connection);
            var responseLink = await OpenResponseLinkAsync(session, credit: 10);
            var requestLink = await OpenRequestLinkAsync(session);

            using var first = CreateRequestMessage("token-value", messageId: 42UL);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, first));
            (AmqpEnvelope firstResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(firstResponse, 202, "Accepted");
            Assert.Equal(42UL, firstResponse.CorrelationId);
            var firstCall = Assert.Single(calls);
            Assert.Equal(expectedConnectionId, firstCall.ConnectionId);
            Assert.Equal("servicebus.windows.net:sastoken", firstCall.TokenType);
            Assert.Equal("amqp://127.0.0.1/orders", firstCall.Audience);
            Assert.Equal("token-value", firstCall.Token);
            Assert.Equal(Now, firstCall.Now);

            var guid = Guid.Parse("01234567-89ab-cdef-0123-456789abcdef");
            using var second = CreateRequestMessage("token-data", messageId: guid, dataBody: true);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, second));
            (AmqpEnvelope secondResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(secondResponse, 202, "Accepted");
            Assert.Equal(guid, secondResponse.CorrelationId);
            Assert.Equal(2, calls.Count);
            Assert.Contains(calls, call => call.Token == "token-data");

            using var denied = CreateRequestMessage("wrong-token", messageId: "denied-id");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, denied));
            (AmqpEnvelope deniedResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(deniedResponse, 401, "Unauthorized");
            Assert.Equal("denied-id", deniedResponse.CorrelationId);

            var callCount = calls.Count;
            var binaryId = new byte[] { 0, 1, 2, 255 };
            using var badOperation = CreateRequestMessage(
                "token-value", operation: "delete-token", messageId: binaryId);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, badOperation));
            (AmqpEnvelope badOperationResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(badOperationResponse, 400, "Bad Request");
            Assert.Equal(binaryId, Assert.IsType<byte[]>(badOperationResponse.CorrelationId));
            Assert.Equal(callCount, calls.Count);

            using var missingOperation = CreateRequestMessage("token-value", operation: null, messageId: 7UL);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, missingOperation));
            (AmqpEnvelope missingOperationResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(missingOperationResponse, 400, "Bad Request");
            Assert.Equal(7UL, missingOperationResponse.CorrelationId);
            Assert.Equal(callCount, calls.Count);

            using var unsupportedBody = CreateRequestMessage(42, messageId: "non-string-body");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, unsupportedBody));
            (AmqpEnvelope unsupportedBodyResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(unsupportedBodyResponse, 401, "Unauthorized");
            Assert.Equal("non-string-body", unsupportedBodyResponse.CorrelationId);
            Assert.Contains(calls, call => call.Token is null);

            clock.Advance(TimeSpan.FromMinutes(5));
            using var expired = CreateRequestMessage("token-value", messageId: "expired");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, expired));
            (AmqpEnvelope expiredResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(expiredResponse, 401, "Unauthorized");
            Assert.Equal("expired", expiredResponse.CorrelationId);
            Assert.Equal(Now.AddMinutes(5), calls.Last().Now);

            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Secured_endpoint_fails_closed_without_validator_or_when_it_throws()
    {
        Assert.Throws<ArgumentNullException>(() => new NativeCbsEndpoint(null!));
        Assert.False(default(NativeCbsTokenValidation).IsValid);

        const string secret = "secret-token-must-not-be-echoed";
        var endpoint = new NativeCbsEndpoint((connectionId, tokenType, audience, token, now) =>
        {
            if (token == "throw-secret")
            {
                throw new InvalidOperationException(secret);
            }

            return token == "valid-token" && connectionId > 0
                ? NativeCbsTokenValidation.Accepted
                : NativeCbsTokenValidation.Rejected;
        });
        using var fixture = new ListenerFixture(endpoint);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var responseLink = await OpenResponseLinkAsync(session, credit: 10);
            var requestLink = await OpenRequestLinkAsync(session);

            using var malformed = CreateRequestMessage("throw-secret", messageId: "malformed");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, malformed));
            (AmqpEnvelope malformedResponse, byte[] malformedWire) = await ReceiveResponseAsync(responseLink);
            AssertStatus(malformedResponse, 401, "Unauthorized");
            Assert.Equal("malformed", malformedResponse.CorrelationId);
            Assert.Equal(-1, malformedWire.AsSpan().IndexOf(Encoding.UTF8.GetBytes(secret)));

            using var valid = CreateRequestMessage("valid-token", messageId: "still-open");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, valid));
            (AmqpEnvelope validResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(validResponse, 202, "Accepted");
            Assert.Equal("still-open", validResponse.CorrelationId);

            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Endpoint_pairs_request_and_response_links_per_connection_across_sessions()
    {
        var connectionIds = new ConcurrentQueue<long>();
        var endpoint = new NativeCbsEndpoint((connectionId, tokenType, audience, token, now) =>
        {
            connectionIds.Enqueue(connectionId);
            return token == "allowed-token"
                ? NativeCbsTokenValidation.Accepted
                : NativeCbsTokenValidation.Rejected;
        });
        using var fixture = new ListenerFixture(endpoint);
        int openedBefore = CountOpened(fixture);
        var connectionA = await ConnectAsync(fixture.Port, "connection-a");
        long idA = 0;
        try
        {
            idA = await WaitForNewConnectionAfterAsync(fixture, openedBefore);
        }
        catch
        {
            await CloseConnectionAsync(connectionA);
            throw;
        }

        openedBefore = CountOpened(fixture);
        var connectionB = await ConnectAsync(fixture.Port, "connection-b");
        try
        {
            var idB = await WaitForNewConnectionAfterAsync(fixture, openedBefore);
            Assert.NotEqual(idA, idB);

            var sessionA1 = await OpenSessionAsync(connectionA);
            var sessionA2 = await OpenSessionAsync(connectionA);
            var sessionB = await OpenSessionAsync(connectionB);
            var requestA = await OpenRequestLinkAsync(sessionA1);
            var responseB = await OpenResponseLinkAsync(sessionB, credit: 5);

            using var requestMessage = CreateRequestMessage("allowed-token", messageId: "cross-scope");
            Assert.IsType<Accepted>(await SendRequestAsync(requestA, requestMessage));
            Assert.Null(await responseB.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));

            var responseA = await OpenResponseLinkAsync(sessionA2, credit: 5);
            (AmqpEnvelope response, _) = await ReceiveResponseAsync(responseA);
            AssertStatus(response, 202, "Accepted");
            Assert.Equal("cross-scope", response.CorrelationId);
            var validationConnectionId = Assert.Single(connectionIds);
            Assert.Equal(idA, validationConnectionId);
            Assert.Null(await responseB.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));

            using var secondRequest = CreateRequestMessage("allowed-token", messageId: "connection-b");
            var requestB = await OpenRequestLinkAsync(sessionB);
            Assert.IsType<Accepted>(await SendRequestAsync(requestB, secondRequest));
            (AmqpEnvelope secondResponse, _) = await ReceiveResponseAsync(responseB);
            AssertStatus(secondResponse, 202, "Accepted");
            Assert.Equal("connection-b", secondResponse.CorrelationId);
            Assert.Equal(idB, connectionIds.Last());

            await requestA.CloseAsync(CallTimeout);
            await responseA.CloseAsync(CallTimeout);
            await requestB.CloseAsync(CallTimeout);
            await responseB.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connectionA);
            await CloseConnectionAsync(connectionB);
        }
    }

    [Fact]
    public async Task Pending_responses_are_bounded_per_connection_and_drained_in_order()
    {
        var endpoint = new NativeCbsEndpoint((connectionId, tokenType, audience, token, now) =>
            token == "allowed-token"
                ? NativeCbsTokenValidation.Accepted
                : NativeCbsTokenValidation.Rejected);
        using var fixture = new ListenerFixture(endpoint);
        var connectionA = await ConnectAsync(fixture.Port, "connection-a");
        var connectionB = await ConnectAsync(fixture.Port, "connection-b");
        try
        {
            var sessionA = await OpenSessionAsync(connectionA);
            var requestA = await OpenRequestLinkAsync(sessionA);
            for (int index = 0; index < NativeCbsEndpoint.MaxPendingResponsesPerConnection; index++)
            {
                using var request = CreateRequestMessage("allowed-token", messageId: (ulong)index);
                Assert.IsType<Accepted>(await SendRequestAsync(requestA, request));
            }

            using var overflow = CreateRequestMessage("allowed-token", messageId: 1000UL);
            Outcome overflowOutcome = await SendRequestAsync(requestA, overflow);
            Rejected rejected = Assert.IsType<Rejected>(overflowOutcome);
            Assert.Equal("amqp:resource-limit-exceeded", rejected.Error?.Condition.ToString());

            var sessionB = await OpenSessionAsync(connectionB);
            var requestB = await OpenRequestLinkAsync(sessionB);
            var responseB = await OpenResponseLinkAsync(sessionB, credit: 1);
            using var independent = CreateRequestMessage("allowed-token", messageId: "independent");
            Assert.IsType<Accepted>(await SendRequestAsync(requestB, independent));
            (AmqpEnvelope independentResponse, _) = await ReceiveResponseAsync(responseB);
            AssertStatus(independentResponse, 202, "Accepted");
            Assert.Equal("independent", independentResponse.CorrelationId);

            var responseA = await OpenResponseLinkAsync(
                sessionA, credit: NativeCbsEndpoint.MaxPendingResponsesPerConnection);
            for (int index = 0; index < NativeCbsEndpoint.MaxPendingResponsesPerConnection; index++)
            {
                (AmqpEnvelope response, _) = await ReceiveResponseAsync(responseA);
                AssertStatus(response, 202, "Accepted");
                Assert.Equal((ulong)index, response.CorrelationId);
            }

            Assert.Null(await responseA.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));
            using var afterDrain = CreateRequestMessage("allowed-token", messageId: "after-drain");
            Assert.IsType<Accepted>(await SendRequestAsync(requestA, afterDrain));
            (AmqpEnvelope afterDrainResponse, _) = await ReceiveResponseAsync(responseA);
            AssertStatus(afterDrainResponse, 202, "Accepted");
            Assert.Equal("after-drain", afterDrainResponse.CorrelationId);

            await requestA.CloseAsync(CallTimeout);
            await responseA.CloseAsync(CallTimeout);
            await requestB.CloseAsync(CallTimeout);
            await responseB.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connectionA);
            await CloseConnectionAsync(connectionB);
        }
    }

    [Fact]
    public async Task Explicit_unsecured_loopback_mode_preserves_legacy_acceptance()
    {
        var endpoint = NativeCbsEndpoint.CreateUnsecuredLoopback(new FixedTimeProvider(Now));
        using var fixture = new ListenerFixture(endpoint);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var responseLink = await OpenResponseLinkAsync(session, credit: 5);
            var requestLink = await OpenRequestLinkAsync(session);

            using var request = CreateRequestMessage("synthetic-token", messageId: "legacy");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, request));
            (AmqpEnvelope response, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(response, 202, "Accepted");
            Assert.Equal("legacy", response.CorrelationId);

            using var nonTokenOperation = CreateRequestMessage("synthetic-token", operation: "other", messageId: 9UL);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, nonTokenOperation));
            (AmqpEnvelope nonTokenResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(nonTokenResponse, 202, "Accepted");
            Assert.Equal(9UL, nonTokenResponse.CorrelationId);

            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Disposed_endpoint_clears_pending_responses_and_rejects_new_requests()
    {
        int validationCalls = 0;
        var endpoint = new NativeCbsEndpoint((connectionId, tokenType, audience, token, now) =>
        {
            Interlocked.Increment(ref validationCalls);
            return token == "allowed-token"
                ? NativeCbsTokenValidation.Accepted
                : NativeCbsTokenValidation.Rejected;
        });
        using var fixture = new ListenerFixture(endpoint);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var requestLink = await OpenRequestLinkAsync(session);
            var responseLink = await OpenResponseLinkAsync(session, credit: 0);
            using var pending = CreateRequestMessage("allowed-token", messageId: "pending");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, pending));

            endpoint.Dispose();
            endpoint.Dispose();

            responseLink.SetTotalLinkCredit(5, applyNow: true);
            Assert.Null(await responseLink.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));

            using var afterDispose = CreateRequestMessage("allowed-token", messageId: "after-dispose");
            Outcome outcome = await SendRequestAsync(requestLink, afterDispose);
            Rejected rejected = Assert.IsType<Rejected>(outcome);
            Assert.Equal("amqp:connection:forced", rejected.Error?.Condition.ToString());
            Assert.Equal(1, validationCalls);

            await Assert.ThrowsAsync<AmqpException>(() => OpenRequestLinkAsync(session));
            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    private static AmqpMessage CreateRequestMessage(
        object? body,
        string? operation = "put-token",
        string? type = "servicebus.windows.net:sastoken",
        string? audience = "amqp://127.0.0.1/orders",
        object? messageId = null,
        bool dataBody = false)
    {
        AmqpMessage message = dataBody
            ? AmqpMessage.Create(new Data
            {
                Value = new ArraySegment<byte>(Encoding.UTF8.GetBytes((string)(body ?? string.Empty))),
            })
            : AmqpMessage.Create(new AmqpValue { Value = body });
        message.Properties.MessageId = ToMessageId(messageId);
        if (operation is not null)
        {
            message.ApplicationProperties.Map["operation"] = operation;
        }

        if (type is not null)
        {
            message.ApplicationProperties.Map["type"] = type;
        }

        if (audience is not null)
        {
            message.ApplicationProperties.Map["name"] = audience;
        }

        return message;
    }

    private static MessageId? ToMessageId(object? value) => value switch
    {
        null => null,
        string text => (MessageId)text,
        ulong number => (MessageId)number,
        Guid guid => (MessageId)guid,
        byte[] bytes => (MessageId)new ArraySegment<byte>(bytes),
        _ => throw new ArgumentException("Unsupported test message identifier.", nameof(value)),
    };

    private static async Task<Outcome> SendRequestAsync(SendingAmqpLink sender, AmqpMessage message)
    {
        ArraySegment<byte> tag = new(Guid.NewGuid().ToByteArray());
        try
        {
            return await sender.SendMessageAsync(message, tag, AmqpConstants.NullBinary, CallTimeout);
        }
        finally
        {
            message.Dispose();
        }
    }

    private static async Task<(AmqpEnvelope Envelope, byte[] Wire)> ReceiveResponseAsync(ReceivingAmqpLink link)
    {
        AmqpMessage? response = await link.ReceiveMessageAsync(CallTimeout);
        Assert.NotNull(response);
        response!.Deserialize(SectionFlag.All);
        byte[] wire = AmqpMessageCodec.Encode(response);
        link.DisposeDelivery(response, true, AmqpConstants.AcceptedOutcome);
        response.Dispose();
        return (AmqpMessageCodec.DecodeEnvelope(wire), wire);
    }

    private static void AssertStatus(AmqpEnvelope response, int statusCode, string statusDescription)
    {
        Assert.NotNull(response.ApplicationProperties);
        Assert.Equal(statusCode, response.ApplicationProperties!["status-code"]);
        Assert.Equal(statusDescription, response.ApplicationProperties["status-description"]);
        Assert.False(response.HasBody);
    }

    private static async Task<AmqpConnection> ConnectAsync(int port, string container = "cbs-test-client")
    {
        var factory = new AmqpConnectionFactory();
        return await factory.OpenConnectionAsync(
            new Uri($"amqp://127.0.0.1:{port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            CallTimeout);
    }

    private static async Task<AmqpSession> OpenSessionAsync(AmqpConnection connection)
    {
        var session = connection.CreateSession(new AmqpSessionSettings());
        await session.OpenAsync(CallTimeout);
        return session;
    }

    private static async Task<SendingAmqpLink> OpenRequestLinkAsync(AmqpSession session)
    {
        var settings = new AmqpLinkSettings
        {
            LinkName = "cbs-request-" + Guid.NewGuid().ToString("N"),
            Role = false,
            Source = new Source(),
            Target = new Target { Address = "$cbs" },
            InitialDeliveryCount = 0,
        };
        var link = new SendingAmqpLink(session, settings);
        await link.OpenAsync(CallTimeout);
        return link;
    }

    private static async Task<ReceivingAmqpLink> OpenResponseLinkAsync(AmqpSession session, uint credit)
    {
        var settings = new AmqpLinkSettings
        {
            LinkName = "cbs-response-" + Guid.NewGuid().ToString("N"),
            Role = true,
            Source = new Source { Address = "$cbs" },
            Target = new Target { Address = "cbs-reply-" + Guid.NewGuid().ToString("N") },
            TotalLinkCredit = credit,
            AutoSendFlow = credit > 0,
        };
        var link = new ReceivingAmqpLink(session, settings);
        await link.OpenAsync(CallTimeout);
        return link;
    }

    private static async Task<long> WaitForNewConnectionAfterAsync(ListenerFixture fixture, int baseline)
    {
        await WaitUntilAsync(() => CountOpened(fixture) > baseline, "connection opened event");
        return fixture.Events.Last(e => e.Kind == NativeConnectionEventKind.ConnectionOpened).ConnectionId;
    }

    private static int CountOpened(ListenerFixture fixture) =>
        fixture.Events.Count(e => e.Kind == NativeConnectionEventKind.ConnectionOpened);

    private static async Task WaitUntilAsync(Func<bool> condition, string message)
    {
        long deadline = Environment.TickCount64 + (long)CallTimeout.TotalMilliseconds;
        while (!condition())
        {
            if (Environment.TickCount64 >= deadline)
            {
                throw new TimeoutException($"Timed out waiting for {message}.");
            }

            await Task.Delay(10);
        }
    }

    private static async Task CloseConnectionAsync(AmqpConnection connection)
    {
        try
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(2));
        }
        catch (Exception)
        {
            try
            {
                connection.Abort();
            }
            catch (Exception)
            {
            }
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class ListenerFixture : IDisposable
    {
        public ListenerFixture(NativeEndpointHook hook, TimeProvider? timeProvider = null)
        {
            Port = FreePort();
            var registry = new NativeEntityRegistry();
            var options = new NativeListenerOptions
            {
                Port = Port,
                ShutdownTimeout = TimeSpan.FromSeconds(2),
                OperationTimeout = CallTimeout,
                TimeProvider = timeProvider ?? TimeProvider.System,
            };
            Listener = new NativeListener(options, registry, new NativeListenerHooks
            {
                Cbs = hook,
                ConnectionEvent = e => Events.Enqueue(e),
            });
            Listener.Start();
        }

        public int Port { get; }
        public NativeListener Listener { get; }
        public ConcurrentQueue<NativeConnectionEvent> Events { get; } = new();

        public void Dispose() => Listener.Dispose();
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        private readonly Lock _gate = new();
        private DateTimeOffset _now = now;

        public void Advance(TimeSpan by)
        {
            lock (_gate)
            {
                _now = _now.Add(by);
            }
        }

        public override DateTimeOffset GetUtcNow()
        {
            lock (_gate)
            {
                return _now;
            }
        }
    }

    private sealed record ValidationCall(
        long ConnectionId,
        string? TokenType,
        string? Audience,
        string? Token,
        DateTimeOffset Now);
}

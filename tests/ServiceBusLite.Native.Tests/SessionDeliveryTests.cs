using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Sessions;
using ServiceBusLite.Native.Transport;
using ServiceBusLite.Security;
using Xunit;
using static ServiceBusLite.Native.Tests.SessionDeliveryClient;

namespace ServiceBusLite.Native.Tests;

public sealed class SessionDeliveryTests
{
    private static readonly TimeSpan LockDuration = TimeSpan.FromSeconds(30);
    private static readonly DateTimeOffset Now = new(2026, 3, 2, 12, 0, 0, TimeSpan.Zero);
    private const string IdentityHeader = "sbl-0123456789abcdef0123456789abcdef";

    [Fact]
    public async Task Integrated_session_receiver_receives_fifo_and_settles_all_outcomes()
    {
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
            MaxDeliveryCount = 5,
        });
        queue.Enqueue(CreateMessage("complete", "alpha"));
        queue.Enqueue(CreateMessage("release", "alpha"));
        queue.Enqueue(CreateMessage("defer", "alpha"));
        queue.Enqueue(CreateMessage("dead", "alpha"));
        queue.Enqueue(CreateMessage("beta-1", "beta"));
        queue.Enqueue(CreateMessage("beta-2", "beta"));
        using var fixture = new SessionDeliveryFixture(queue);
        AmqpConnection connection = await ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await OpenSessionAsync(connection);

            ReceivingAmqpLink alpha = await OpenSessionReceiverAsync(
                session, "alpha-link", "sessions", "alpha", credit: 1);
            try
            {
                long connectionId = fixture.Events
                    .First(e => e.Kind == NativeConnectionEventKind.ConnectionOpened).ConnectionId;
                string owner = fixture.Sessions.ResolveSessionOwner(connectionId, "alpha-link")!;
                Assert.NotNull(owner);
                Assert.True(queue.ValidateSessionLock("alpha", owner));

                using (AmqpMessage complete = await ReceiveAsync(alpha))
                {
                    Assert.Equal("complete", ReadBody(complete));
                    Assert.IsType<Accepted>(await DisposeAsync(alpha, complete, new Accepted()));
                }

                using (AmqpMessage release = await ReceiveAsync(alpha))
                {
                    Assert.Equal("release", ReadBody(release));
                    Assert.IsType<Released>(await DisposeAsync(alpha, release, new Released()));
                }

                using (AmqpMessage redelivered = await ReceiveAsync(alpha))
                {
                    Assert.Equal("release", ReadBody(redelivered));
                    Assert.Equal(1u, Envelope(redelivered).Header!.DeliveryCount);
                    Assert.IsType<Accepted>(await DisposeAsync(alpha, redelivered, new Accepted()));
                }

                long deferredSequence;
                using (AmqpMessage defer = await ReceiveAsync(alpha))
                {
                    Assert.Equal("defer", ReadBody(defer));
                    deferredSequence = (long)Envelope(defer).MessageAnnotations!["x-opt-sequence-number"]!;
                    Outcome modified = await DisposeAsync(
                        alpha, defer, new Modified { UndeliverableHere = true });
                    Assert.True(Assert.IsType<Modified>(modified).UndeliverableHere);
                }

                Assert.Single(queue.Inspect(MessageState.Deferred).Messages);
                ReceivedMessage? deferred = queue.RetrieveDeferred(deferredSequence, ReceiveMode.PeekLock);
                Assert.NotNull(deferred);
                Assert.Equal(SettlementResult.Success, queue.Complete(deferred!.LockToken!));

                using (AmqpMessage dead = await ReceiveAsync(alpha))
                {
                    Assert.Equal("dead", ReadBody(dead));
                    var rejected = new Rejected
                    {
                        Error = new Error
                        {
                            Condition = new AmqpSymbol("com.microsoft:dead-letter"),
                            Info = new Fields
                            {
                                [new AmqpSymbol("DeadLetterReason")] = "BadOrder",
                                [new AmqpSymbol("DeadLetterErrorDescription")] = "invalid session payload",
                            },
                        },
                    };
                    Outcome ack = await DisposeAsync(alpha, dead, rejected);
                    Assert.Null(Assert.IsType<Rejected>(ack).Error);
                }

                ReceivedMessage deadLetter = Assert.Single(queue.DeadLetterQueue.Peek(10, 0, "alpha"));
                Assert.Equal("dead", deadLetter.MessageId);
                Assert.Equal("BadOrder", deadLetter.DeadLetterReason);
                Assert.Equal("invalid session payload", deadLetter.DeadLetterDescription);
            }
            finally
            {
                await CloseLinkAsync(alpha);
            }

            // Cancellation can release the session lease before the delivery hook removes the link.
            await WaitUntilAsync(
                () => fixture.Sessions.ActiveLeaseCount == 0 && fixture.Hook.ActiveLinkCount == 0,
                "alpha lease and link cleanup");

            ReceivingAmqpLink beta = await OpenSessionReceiverAsync(
                session, "beta-link", "sessions", "beta", credit: 1);
            try
            {
                using (AmqpMessage first = await ReceiveAsync(beta))
                {
                    Assert.Equal("beta-1", ReadBody(first));
                    Assert.IsType<Accepted>(await DisposeAsync(beta, first, new Accepted()));
                }

                using (AmqpMessage second = await ReceiveAsync(beta))
                {
                    Assert.Equal("beta-2", ReadBody(second));
                    Assert.IsType<Accepted>(await DisposeAsync(beta, second, new Accepted()));
                }
            }
            finally
            {
                await CloseLinkAsync(beta);
            }

            await WaitUntilAsync(
                () => fixture.Sessions.ActiveLeaseCount == 0 && fixture.Hook.ActiveLinkCount == 0,
                "beta lease and link cleanup");
            Assert.Equal(0, queue.Count);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Session_queue_waiter_cancels_on_drain_and_link_close_releases_lease()
    {
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        });
        using var fixture = new SessionDeliveryFixture(queue);
        AmqpConnection connection = await ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await OpenSessionAsync(connection);

            ReceivingAmqpLink drain = await OpenSessionReceiverAsync(
                session, "drain-link", "sessions", "alpha", credit: 1, autoSendFlow: false);
            try
            {
                await WaitUntilAsync(
                    () => fixture.Hook.WaitingLinkCount == 1 && fixture.Sessions.ActiveLeaseCount == 1,
                    "idle session waiter for drain");

                drain.IssueCredit(1, drain: true, AmqpConstants.NullBinary);
                await WaitUntilAsync(() => fixture.Hook.WaitingLinkCount == 0, "drain cancelled waiter");
                Assert.Equal(1, fixture.Hook.ActiveLinkCount);
            }
            finally
            {
                await CloseLinkAsync(drain);
            }

            await WaitUntilAsync(
                () => fixture.Hook.WaitingLinkCount == 0 &&
                    fixture.Hook.ActiveLinkCount == 0 &&
                    fixture.Sessions.ActiveLeaseCount == 0,
                "drain receiver close cleanup");

            long connectionId = fixture.Events
                .First(e => e.Kind == NativeConnectionEventKind.ConnectionOpened).ConnectionId;
            Assert.Null(fixture.Sessions.ResolveSessionOwner(connectionId, "drain-link"));

            ReceivingAmqpLink receiver = await OpenSessionReceiverAsync(
                session, "close-link", "sessions", "alpha", credit: 1);
            try
            {
                await WaitUntilAsync(
                    () => fixture.Hook.WaitingLinkCount == 1 && fixture.Sessions.ActiveLeaseCount == 1,
                    "session waiter for wake");
                string owner = fixture.Sessions.ResolveSessionOwner(connectionId, "close-link")!;
                Assert.NotNull(owner);
                Assert.True(queue.ValidateSessionLock("alpha", owner));

                queue.Enqueue(CreateMessage("wake", "alpha"));
                using (AmqpMessage message = await ReceiveAsync(receiver))
                {
                    Assert.Equal("wake", ReadBody(message));
                    Assert.IsType<Accepted>(await DisposeAsync(receiver, message, new Accepted()));
                }
            }
            finally
            {
                await CloseLinkAsync(receiver);
            }

            await WaitUntilAsync(
                () => fixture.Hook.WaitingLinkCount == 0 &&
                    fixture.Hook.ActiveLinkCount == 0 &&
                    fixture.Sessions.ActiveLeaseCount == 0,
                "link close lease release");
            Assert.Null(fixture.Sessions.ResolveSessionOwner(connectionId, "close-link"));
            Assert.Equal(0, queue.Count);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Session_receiver_closes_with_lock_lost_when_the_session_expires()
    {
        var clock = new SessionDeliveryClock(Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var fixture = new SessionDeliveryFixture(queue, clock);
        AmqpConnection connection = await ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await OpenSessionAsync(connection);
            ReceivingAmqpLink receiver = await OpenSessionReceiverAsync(
                session, "expiry-link", "sessions", "alpha", credit: 1);
            try
            {
                await WaitUntilAsync(
                    () => fixture.Hook.WaitingLinkCount == 1 && fixture.Sessions.ActiveLeaseCount == 1,
                    "expiring session waiter");

                clock.Advance(LockDuration + TimeSpan.FromSeconds(1));
                _ = queue.Peek(1);

                await WaitUntilAsync(
                    () => fixture.Hook.WaitingLinkCount == 0 &&
                        fixture.Hook.ActiveLinkCount == 0 &&
                        fixture.Sessions.ActiveLeaseCount == 0,
                    "session expiry cleanup");
                await WaitUntilAsync(
                    () => receiver.State != AmqpObjectState.Opened,
                    "receiver closed after session expiry");
                var failure = Assert.IsType<AmqpException>(receiver.TerminalException);
                Assert.Equal(NativeSessions.SessionLockLostCondition, failure.Error.Condition.Value);
            }
            finally
            {
                await CloseLinkAsync(receiver);
            }
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Settlement_after_session_expiry_is_rejected_and_message_redelivers()
    {
        var clock = new SessionDeliveryClock(Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
            MaxDeliveryCount = 5,
        }, clock);
        queue.Enqueue(CreateMessage("expires", "alpha"));
        using var fixture = new SessionDeliveryFixture(queue, clock);
        AmqpConnection connection = await ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await OpenSessionAsync(connection);
            ReceivingAmqpLink receiver = await OpenSessionReceiverAsync(
                session, "stale-link", "sessions", "alpha", credit: 1, autoSendFlow: false);
            AmqpMessage stale = await ReceiveAsync(receiver);
            try
            {
                Assert.Equal("expires", ReadBody(stale));
                clock.Advance(LockDuration + TimeSpan.FromSeconds(1));
                _ = queue.Peek(1);

                Outcome outcome = await DisposeAsync(receiver, stale, new Accepted());
                var rejected = Assert.IsType<Rejected>(outcome);
                Assert.Equal(NativeSessions.SessionLockLostCondition, rejected.Error!.Condition.Value);
                await WaitUntilAsync(
                    () => fixture.Hook.ActiveLinkCount == 0 && fixture.Sessions.ActiveLeaseCount == 0,
                    "stale link closed");
                await WaitUntilAsync(
                    () => receiver.State != AmqpObjectState.Opened,
                    "stale receiver closed");
            }
            finally
            {
                stale.Dispose();
                await CloseLinkAsync(receiver);
            }

            ReceivingAmqpLink replacement = await OpenSessionReceiverAsync(
                session, "replacement-link", "sessions", "alpha", credit: 1);
            try
            {
                using AmqpMessage redelivered = await ReceiveAsync(replacement);
                Assert.Equal("expires", ReadBody(redelivered));
                Assert.Equal(1u, Envelope(redelivered).Header!.DeliveryCount);
                Assert.IsType<Accepted>(await DisposeAsync(replacement, redelivered, new Accepted()));
            }
            finally
            {
                await CloseLinkAsync(replacement);
            }

            await WaitUntilAsync(() => fixture.Sessions.ActiveLeaseCount == 0, "replacement lease release");
            Assert.Equal(0, queue.Count);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Transactional_session_settlement_is_rejected_and_can_be_retried()
    {
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        });
        queue.Enqueue(CreateMessage("transactional", "alpha"));
        using var fixture = new SessionDeliveryFixture(queue);
        AmqpConnection connection = await ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await OpenSessionAsync(connection);
            ReceivingAmqpLink receiver = await OpenSessionReceiverAsync(
                session, "tx-link", "sessions", "alpha", credit: 1);
            try
            {
                using AmqpMessage message = await ReceiveAsync(receiver);
                Assert.Equal("transactional", ReadBody(message));
                var transactional = new TransactionalState
                {
                    TxnId = new ArraySegment<byte>([1, 2, 3]),
                    Outcome = new Accepted(),
                };
                receiver.DisposeMessage(message, transactional, settled: false, batchable: false);

                await Task.Delay(200);
                Assert.Equal(1, fixture.Hook.ActiveLinkCount);
                Assert.Equal(1, fixture.Sessions.ActiveLeaseCount);
                Assert.Single(queue.Inspect(MessageState.Locked).Messages);

                Assert.IsType<Accepted>(await DisposeAsync(receiver, message, new Accepted()));
            }
            finally
            {
                await CloseLinkAsync(receiver);
            }

            await WaitUntilAsync(() => fixture.Sessions.ActiveLeaseCount == 0, "transaction link release");
            Assert.Equal(0, queue.Count);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Expired_listen_grant_blocks_delivery_and_session_reattach()
    {
        var clock = new SessionDeliveryClock(Now);
        SyntheticIdentity identity = SyntheticIdentity.Load(name => name switch
        {
            "SERVICEBUSLITE_IDENTITY_PORT" => "5301",
            "SERVICEBUSLITE_IDENTITY_HEADER" => IdentityHeader,
            _ => null,
        })!;
        X509Certificate2 certificate = CreateCertificate();
        using var security = new LocalSecurityOptions(null, null, certificate)
        {
            Identity = identity,
        };
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromHours(2),
        }, clock);
        using var fixture = new SessionDeliveryFixture(queue, clock, security, certificate);
        AmqpConnection connection = await ConnectTlsAsync(fixture.Port, certificate);
        try
        {
            AmqpSession session = await OpenSessionAsync(connection);
            (SendingAmqpLink request, ReceivingAmqpLink response) = await OpenCbsLinksAsync(session);
            try
            {
                await PutTokenAsync(
                    request,
                    response,
                    identity.Issue(clock.GetUtcNow()).Value,
                    "amqps://127.0.0.1/sessions");
            }
            finally
            {
                await CloseLinkAsync(request);
                await CloseLinkAsync(response);
            }

            ReceivingAmqpLink receiver = await OpenSessionReceiverAsync(
                session, "authorized-link", "sessions", "alpha", credit: 1);
            try
            {
                await WaitUntilAsync(() => fixture.Hook.WaitingLinkCount == 1, "authorized waiter");
                queue.Enqueue(CreateMessage("allowed", "alpha"));
                using (AmqpMessage allowed = await ReceiveAsync(receiver))
                {
                    Assert.Equal("allowed", ReadBody(allowed));
                    Assert.IsType<Accepted>(await DisposeAsync(receiver, allowed, new Accepted()));
                }

                await WaitUntilAsync(() => fixture.Hook.WaitingLinkCount == 1, "authorized waiter re-armed");
                long connectionId = fixture.Events
                    .First(e => e.Kind == NativeConnectionEventKind.ConnectionOpened).ConnectionId;
                string owner = fixture.Sessions.ResolveSessionOwner(connectionId, "authorized-link")!;
                Assert.NotNull(owner);

                clock.Advance(TimeSpan.FromHours(1) + TimeSpan.FromSeconds(1));
                Assert.True(queue.ValidateSessionLock("alpha", owner));
                queue.Enqueue(CreateMessage("blocked", "alpha"));
                await WaitUntilAsync(() => fixture.Hook.WaitingLinkCount == 0, "expired grant stopped waiter");
                Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
                Assert.Equal(1, queue.Count);
            }
            finally
            {
                await CloseLinkAsync(receiver);
            }

            await WaitUntilAsync(
                () => fixture.Hook.ActiveLinkCount == 0 && fixture.Sessions.ActiveLeaseCount == 0,
                "expired grant lease release");

            ReceivingAmqpLink rejected = CreateSessionReceiver(
                session, "expired-link", "sessions", "alpha", credit: 1);
            try
            {
                AmqpException failure = await Assert.ThrowsAsync<AmqpException>(() =>
                    rejected.OpenAsync(CallTimeout));
                Assert.Equal(AmqpErrorCode.UnauthorizedAccess.ToString(), failure.Error.Condition.Value);
                Assert.Equal(0, fixture.Sessions.ActiveLeaseCount);
            }
            finally
            {
                await CloseLinkAsync(rejected);
            }
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    private static async Task<(SendingAmqpLink Request, ReceivingAmqpLink Response)> OpenCbsLinksAsync(
        AmqpSession session)
    {
        var requestSettings = new AmqpLinkSettings
        {
            LinkName = "cbs-request-" + Guid.NewGuid().ToString("N"),
            Role = false,
            Source = new Source(),
            Target = new Target { Address = "$cbs" },
            InitialDeliveryCount = 0,
        };
        var request = new SendingAmqpLink(session, requestSettings);
        await request.OpenAsync(CallTimeout);

        var responseSettings = new AmqpLinkSettings
        {
            LinkName = "cbs-response-" + Guid.NewGuid().ToString("N"),
            Role = true,
            Source = new Source { Address = "$cbs" },
            Target = new Target { Address = "cbs-reply-" + Guid.NewGuid().ToString("N") },
            TotalLinkCredit = 1,
            AutoSendFlow = true,
        };
        var response = new ReceivingAmqpLink(session, responseSettings);
        try
        {
            await response.OpenAsync(CallTimeout);
            return (request, response);
        }
        catch
        {
            await CloseLinkAsync(response);
            await CloseLinkAsync(request);
            throw;
        }
    }

    private static async Task PutTokenAsync(
        SendingAmqpLink request,
        ReceivingAmqpLink response,
        string token,
        string audience)
    {
        using var message = AmqpMessage.Create(new AmqpValue { Value = token });
        message.Properties.MessageId = (MessageId)("cbs-" + Guid.NewGuid().ToString("N"));
        message.ApplicationProperties.Map["operation"] = "put-token";
        message.ApplicationProperties.Map["type"] = "jwt";
        message.ApplicationProperties.Map["name"] = audience;
        Outcome outcome = await request.SendMessageAsync(
            message,
            new ArraySegment<byte>(Guid.NewGuid().ToByteArray()),
            AmqpConstants.NullBinary,
            CallTimeout);
        Assert.IsType<Accepted>(outcome);

        AmqpMessage? reply = await response.ReceiveMessageAsync(CallTimeout);
        Assert.NotNull(reply);
        try
        {
            reply!.Deserialize(SectionFlag.All);
            AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(reply));
            Assert.Equal(202, envelope.ApplicationProperties!["status-code"]);
        }
        finally
        {
            response.DisposeDelivery(reply, true, AmqpConstants.AcceptedOutcome);
            reply.Dispose();
        }
    }

    private static X509Certificate2 CreateCertificate()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest(
            "CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("localhost");
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        using var certificate = request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
        return X509Certificate2.CreateFromPem(
            certificate.ExportCertificatePem(), key.ExportPkcs8PrivateKeyPem());
    }
}

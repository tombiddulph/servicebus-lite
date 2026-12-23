using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Native.Transport;
using ServiceBusLite.Security;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class TransactionSecurityTests
{
    private static readonly DateTimeOffset Start = new(2026, 4, 2, 10, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Commit_reauthorizes_send_and_listen_grants_and_rejects_after_expiry()
    {
        var clock = new TransactionClock(Start);
        string key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        using var certificate = CreateCertificate();
        using var security = new LocalSecurityOptions(
            SasPolicySet.Parse($$"""{"Policies":[{"Name":"root","Key":"{{key}}","Rights":"Send,Listen"}]}"""),
            "127.0.0.1",
            certificate);
        var grants = new NativeGrants(security);
        using var source = new MessageQueue("source");
        using var fixture = TransactionListenerFixture.Start(
            registry => registry.Register("source", source),
            grants: grants,
            certificate: certificate,
            timeProvider: clock);
        int openedBefore = fixture.Events.Count(
            connectionEvent => connectionEvent.Kind == NativeConnectionEventKind.ConnectionOpened);
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port, certificate);
        long connectionId = await TransactionTestClient.WaitForConnectionIdAsync(fixture, openedBefore);

        void Grant(TimeSpan lifetime)
        {
            string token = CreateToken("amqps://127.0.0.1/source", "root", key, clock.Now + lifetime);
            NativeCbsTokenValidation validation = grants.Validate(
                connectionId,
                "servicebus.windows.net:sastoken",
                "amqp://127.0.0.1/source",
                token,
                clock.Now);
            Assert.True(validation.IsValid);
        }

        Grant(TimeSpan.FromSeconds(10));
        await client.OpenSenderAsync("source");
        NativeLinkHandle handle = await TransactionTestClient.WaitForHandleAsync(fixture, connectionId);
        Assert.True(fixture.Registry.TryGet("source", out NativeEntityBinding binding));

        source.Enqueue(Decode("locked", "locked-id"));
        ReceivedMessage locked = source.Receive(ReceiveMode.PeekLock)!;
        byte[] settlementTransaction = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSettlement(
            handle,
            settlementTransaction,
            source,
            locked.LockToken!,
            new TransactionalState
            {
                TxnId = new ArraySegment<byte>(settlementTransaction),
                Outcome = new Accepted(),
            });
        clock.Advance(TimeSpan.FromSeconds(11));
        Rejected settlementCommit = Assert.IsType<Rejected>(
            await client.DischargeAsync(settlementTransaction, fail: false));
        Assert.Equal("amqp:unauthorized-access", settlementCommit.Error!.Condition.ToString());
        Assert.Equal("Unauthorized.", settlementCommit.Error.Description);
        Assert.Equal(1, source.Inspect().Counts.Locked);
        Assert.Equal(0, source.Inspect().Counts.Active);
        Assert.Equal(0, fixture.Transactions.PendingTransactionCountForConnection(connectionId));

        Grant(TimeSpan.FromSeconds(10));
        byte[] sendTransaction = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSend(handle, sendTransaction, binding, [Decode("staged", "staged-id")]);
        clock.Advance(TimeSpan.FromSeconds(11));
        Rejected sendCommit = Assert.IsType<Rejected>(await client.DischargeAsync(sendTransaction, fail: false));
        Assert.Equal("amqp:unauthorized-access", sendCommit.Error!.Condition.ToString());
        Assert.Equal(0, source.Inspect().Counts.Active);

        Assert.Equal(SettlementResult.Success, source.Complete(locked.LockToken!));
        Grant(TimeSpan.FromSeconds(10));
        byte[] fresh = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSend(handle, fresh, binding, [Decode("committed", "staged-id")]);
        Assert.IsType<Accepted>(await client.DischargeAsync(fresh, fail: false));
        ReceivedMessage committed = source.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal("committed", ReadBody(committed));
        Assert.Equal(SettlementResult.Success, source.Complete(committed.LockToken!));
    }

    private static byte[] TxnId(Declared declared)
    {
        ArraySegment<byte> segment = declared.TxnId;
        byte[] copy = new byte[segment.Count];
        segment.AsSpan().CopyTo(copy);
        return copy;
    }

    private static Broker.Message Decode(string body, string id) =>
        AmqpMessageCodec.DecodeSingle(TransactionTestClient.CreateDataMessage(body, id));

    private static string ReadBody(ReceivedMessage message)
    {
        AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(message.Payload);
        return System.Text.Encoding.UTF8.GetString(envelope.Body.DataBytes.Span);
    }

    private static string CreateToken(string resource, string keyName, string key, DateTimeOffset expires)
    {
        string encodedResource = WebUtility.UrlEncode(resource);
        string expiry = expires.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        using var hmac = new HMACSHA256(System.Text.Encoding.UTF8.GetBytes(key));
        string signature = Convert.ToBase64String(hmac.ComputeHash(
            System.Text.Encoding.UTF8.GetBytes($"{encodedResource}\n{expiry}")));
        return $"SharedAccessSignature sr={encodedResource}&sig={WebUtility.UrlEncode(signature)}&se={expiry}&skn={WebUtility.UrlEncode(keyName)}";
    }

    private static X509Certificate2 CreateCertificate()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("localhost");
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        using var certificate = request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
        try
        {
            return X509Certificate2.CreateFromPem(
                certificate.ExportCertificatePem(), key.ExportPkcs8PrivateKeyPem());
        }
        finally
        {
            key.Dispose();
        }
    }

    private sealed class TransactionClock(DateTimeOffset now) : TimeProvider
    {
        public DateTimeOffset Now { get; private set; } = now;

        public void Advance(TimeSpan by) => Now = Now.Add(by);

        public override DateTimeOffset GetUtcNow() => Now;
    }
}

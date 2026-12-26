using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Amqp;
using Amqp.Sasl;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using ServiceBusLite.Security;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class MissingEntitiesConformanceTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Reports_two_missing_queue_lookups_failed_subscription_attach_and_subsequent_resolution()
    {
        int amqpPort = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(amqpPort, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);

        var admin = new ServiceBusAdministrationClient(ConnectionString(http.Port));
        var activity = Assert.IsAssignableFrom<IActivityReader>(host.CreateManagementReader());

        // Two lookups of a missing queue (Azure SDK appends ?api-version=...).
        Assert.False((await admin.QueueExistsAsync("sorting-west")).Value);
        Assert.False((await admin.QueueExistsAsync("sorting-west")).Value);

        // Failed subscription attach via official ServiceBusClient (CBS + AMQP).
        await using (var client = new ServiceBusClient(ConnectionString(amqpPort),
            new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = CallTimeout } }))
        {
            await using var receiver = client.CreateReceiver("parcels", "west");
            var ex = await Assert.ThrowsAsync<ServiceBusException>(() =>
                receiver.ReceiveMessageAsync(CallTimeout));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, ex.Reason);
        }

        // Also exercise a direct AMQP receiver link attach against a missing subscription.
        var factory = new ConnectionFactory { SASL = { Profile = SaslProfile.Anonymous } };
        var amqpConnection = await factory.CreateAsync(new Address("127.0.0.1", amqpPort, null, null, "/", "amqp"));
        try
        {
            var session = new Session(amqpConnection);
            var link = new ReceiverLink(session, "missing-sub-link", "parcels/Subscriptions/east?sig=secret");
            await Assert.ThrowsAnyAsync<AmqpException>(() => link.ReceiveAsync(TimeSpan.FromSeconds(5)));
            await session.CloseAsync(CallTimeout);
        }
        finally
        {
            await amqpConnection.CloseAsync(CallTimeout);
        }

        MissingEntitiesSnapshot missing = activity.GetMissingEntities();
        Assert.False(missing.IsTruncated);

        MissingEntityReport queueLookup = Assert.Single(missing.Items,
            item => item.Operation == MissingEntityOperation.AdminLookup && item.Target == "sorting-west");
        Assert.Equal(2, queueLookup.Count);
        Assert.True(queueLookup.LastSeenUtc >= queueLookup.FirstSeenUtc);
        Assert.False(queueLookup.Resolved);
        Assert.DoesNotContain("?", queueLookup.Target, StringComparison.Ordinal);

        MissingEntityReport sdkSub = Assert.Single(missing.Items,
            item => item.Target == "parcels/Subscriptions/west");
        Assert.Equal(MissingEntityType.Subscription, sdkSub.EntityType);
        Assert.Equal(1, sdkSub.Count);
        Assert.False(sdkSub.Resolved);

        MissingEntityReport rawSub = Assert.Single(missing.Items,
            item => item.Operation == MissingEntityOperation.AmqpReceiverAttach &&
                item.Target == "parcels/Subscriptions/east");
        Assert.Equal(MissingEntityType.Subscription, rawSub.EntityType);
        Assert.Equal(1, rawSub.Count);
        Assert.False(rawSub.Resolved);
        Assert.DoesNotContain("secret", rawSub.Target, StringComparison.Ordinal);

        // Missing entities must never be created automatically.
        Assert.Null(store.Get("sorting-west"));
        Assert.Null(store.GetTopic("parcels"));

        // Subsequent creation marks all matching entries resolved.
        await admin.CreateQueueAsync("sorting-west");
        await admin.CreateTopicAsync("parcels");
        await admin.CreateSubscriptionAsync("parcels", "west");
        await admin.CreateSubscriptionAsync("parcels", "east");

        MissingEntitiesSnapshot resolved = activity.GetMissingEntities();
        Assert.Equal(3, resolved.Items.Count);
        Assert.All(resolved.Items, item =>
        {
            Assert.True(item.Resolved);
            Assert.NotNull(item.ResolvedAtUtc);
        });
    }

    [Fact]
    public async Task Authorization_failures_are_excluded_from_missing_entities_while_authorized_missing_targets_are_recorded()
    {
        const string validKey = "dGVzdC1rZXktMTIzNDU2Nzg5MDEyMzQ1Njc4OTA=";
        const string wrongKey = "d3Jvbmcta2V5LTEyMzQ1Njc4OTAxMjM0NTY3ODkw";
        var policies = SasPolicySet.Parse($$"""{"Policies":[{"Name":"root","Key":"{{validKey}}","Rights":"Manage,Send,Listen"}]}""");
        using X509Certificate2 certificate = CreateCertificate();
        using var security = new LocalSecurityOptions(policies, "127.0.0.1", certificate);

        int amqpPort = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(amqpPort, store, security: security);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        var activity = Assert.IsAssignableFrom<IActivityReader>(host.CreateManagementReader());

        // 1. Unauthorized AMQPS client with wrong SAS key probing a missing queue -> excluded.
        await using (var unauthorizedClient = CreateTlsClient(amqpPort, "root", wrongKey, certificate))
        await using (var sender = unauthorizedClient.CreateSender("secret-missing-queue"))
        {
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                sender.SendMessageAsync(new ServiceBusMessage("denied")));
        }

        // 2. Unauthorized raw AMQPS link attach without CBS token -> excluded.
        var anonFactory = new ConnectionFactory { SASL = { Profile = SaslProfile.Anonymous } };
        anonFactory.SSL.RemoteCertificateValidationCallback = ValidateCertificate(certificate);
        var anonConnection = await anonFactory.CreateAsync(new Address("127.0.0.1", amqpPort, null, null, "/", "amqps"));
        try
        {
            var session = new Session(anonConnection);
            var link = new ReceiverLink(session, "unauth-sub-link", "secret-topic/Subscriptions/secret-sub");
            await Assert.ThrowsAnyAsync<AmqpException>(() => link.ReceiveAsync(TimeSpan.FromSeconds(5)));
            await session.CloseAsync(CallTimeout);
        }
        finally
        {
            await anonConnection.CloseAsync(CallTimeout);
        }

        // 3. HTTP administration 403 Forbidden (cross-origin browser request) -> excluded.
        using (var httpClient = new HttpClient { BaseAddress = http.Endpoint })
        using (var request = new HttpRequestMessage(HttpMethod.Get, "/secret-http-missing?api-version=2021-05"))
        {
            request.Headers.Add("Origin", "http://untrusted.invalid");
            using var response = await httpClient.SendAsync(request);
            Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        }

        Assert.Empty(activity.GetMissingEntities().Items);

        // 4. Authorized AMQPS client accessing a missing entity IS recorded.
        await using (var authorizedClient = CreateTlsClient(amqpPort, "root", validKey, certificate))
        await using (var sender = authorizedClient.CreateSender("sorting-west"))
        {
            var ex = await Assert.ThrowsAsync<ServiceBusException>(() =>
                sender.SendMessageAsync(new ServiceBusMessage("parcel")));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, ex.Reason);
        }

        MissingEntityReport recorded = Assert.Single(activity.GetMissingEntities().Items);
        Assert.Equal("sorting-west", recorded.Target);
        Assert.Equal(1, recorded.Count);
        Assert.False(recorded.Resolved);
    }

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static ServiceBusClient CreateTlsClient(int port, string keyName, string key, X509Certificate2 certificate) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName={keyName};SharedAccessKey={key};",
            new ServiceBusClientOptions
            {
                CustomEndpointAddress = new Uri($"amqps://127.0.0.1:{port}"),
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout },
                CertificateValidationCallback = ValidateCertificate(certificate)
            });

    private static RemoteCertificateValidationCallback ValidateCertificate(X509Certificate2 certificate) =>
        (_, remote, _, _) => remote is not null &&
            remote.GetCertHashString(HashAlgorithmName.SHA256) == certificate.GetCertHashString(HashAlgorithmName.SHA256);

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
        return X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pfx), null);
    }

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

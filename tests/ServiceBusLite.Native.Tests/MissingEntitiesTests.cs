using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Sasl;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Administration;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Management;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Native.Transport;
using ServiceBusLite.Security;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class MissingEntitiesTests
{
    [Fact]
    public void Tracker_groups_by_operation_entity_type_and_sanitized_target_and_resolves_when_entity_appears()
    {
        var clock = new ManualClock(new DateTimeOffset(2026, 12, 26, 10, 0, 0, TimeSpan.Zero));
        var tracker = new NativeMissingEntityTracker(clock, capacity: 16);

        tracker.Record(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, "/sorting-west?api-version=2021-05&sig=secret");
        clock.Advance(TimeSpan.FromSeconds(5));
        tracker.Record(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, "SORTING-WEST?api-version=2021-05#frag");
        clock.Advance(TimeSpan.FromSeconds(3));
        tracker.Record(MissingEntityOperation.AmqpReceiverAttach, MissingEntityType.Subscription, "parcels/subscriptions/west/$deadletterqueue");

        MissingEntitiesSnapshot before = tracker.GetSnapshot();
        Assert.False(before.IsTruncated);
        Assert.Equal(16, before.Capacity);
        Assert.Equal(2, before.Items.Count);

        MissingEntityReport sub = before.Items[0];
        Assert.Equal(MissingEntityOperation.AmqpReceiverAttach, sub.Operation);
        Assert.Equal(MissingEntityType.Subscription, sub.EntityType);
        Assert.Equal("parcels/Subscriptions/west", sub.Target);
        Assert.Equal(1, sub.Count);
        Assert.Equal(new DateTimeOffset(2026, 12, 26, 10, 0, 8, TimeSpan.Zero), sub.FirstSeenUtc);
        Assert.Equal(sub.FirstSeenUtc, sub.LastSeenUtc);
        Assert.False(sub.Resolved);
        Assert.Null(sub.ResolvedAtUtc);

        MissingEntityReport lookup = before.Items[1];
        Assert.Equal(MissingEntityOperation.AdminLookup, lookup.Operation);
        Assert.Equal(MissingEntityType.Unknown, lookup.EntityType);
        Assert.Equal("sorting-west", lookup.Target);
        Assert.Equal(2, lookup.Count);
        Assert.Equal(new DateTimeOffset(2026, 12, 26, 10, 0, 0, TimeSpan.Zero), lookup.FirstSeenUtc);
        Assert.Equal(new DateTimeOffset(2026, 12, 26, 10, 0, 5, TimeSpan.Zero), lookup.LastSeenUtc);
        Assert.False(lookup.Resolved);

        // Creating a topic resolves Unknown AdminLookup but not a Queue-specific AmqpReceiverAttach.
        clock.Advance(TimeSpan.FromSeconds(2));
        tracker.Record(MissingEntityOperation.AmqpReceiverAttach, MissingEntityType.Queue, "sorting-west");
        clock.Advance(TimeSpan.FromSeconds(2));
        tracker.MarkResolved("sorting-west", MissingEntityType.Topic);

        MissingEntitiesSnapshot afterTopic = tracker.GetSnapshot();
        Assert.True(afterTopic.Items.Single(item => item.Operation == MissingEntityOperation.AdminLookup).Resolved);
        Assert.False(afterTopic.Items.Single(item =>
            item.Operation == MissingEntityOperation.AmqpReceiverAttach && item.Target == "sorting-west").Resolved);

        // Creating the queue resolves the queue receiver attach; creating the subscription resolves the subscription.
        clock.Advance(TimeSpan.FromSeconds(2));
        DateTimeOffset resolvedAt = clock.GetUtcNow();
        tracker.MarkResolved("sorting-west", MissingEntityType.Queue);
        tracker.MarkResolved("parcels/Subscriptions/west", MissingEntityType.Subscription);

        MissingEntitiesSnapshot afterCreate = tracker.GetSnapshot();
        Assert.All(afterCreate.Items, item => Assert.True(item.Resolved));
        Assert.Equal(resolvedAt, afterCreate.Items.Single(item => item.Target == "parcels/Subscriptions/west").ResolvedAtUtc);

        // If the entity disappears and fails lookup again, it becomes unresolved again with incremented count.
        clock.Advance(TimeSpan.FromSeconds(5));
        tracker.Record(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, "sorting-west");
        MissingEntityReport reopened = tracker.GetSnapshot().Items
            .Single(item => item.Operation == MissingEntityOperation.AdminLookup && item.Target == "sorting-west");
        Assert.False(reopened.Resolved);
        Assert.Null(reopened.ResolvedAtUtc);
        Assert.Equal(3, reopened.Count);
        Assert.Equal(new DateTimeOffset(2026, 12, 26, 10, 0, 0, TimeSpan.Zero), reopened.FirstSeenUtc);
        Assert.Equal(clock.GetUtcNow(), reopened.LastSeenUtc);
    }

    [Fact]
    public void Sanitizer_strips_query_strings_fragments_headers_credentials_and_bounds_target_length()
    {
        Assert.Equal("sorting-west",
            NativeMissingEntityTracker.SanitizeTarget("/sorting-west?api-version=2021-05&sig=top-secret"));
        Assert.Equal("sorting-west",
            NativeMissingEntityTracker.SanitizeTarget("amqps://user:secret-pass@127.0.0.1:5671/sorting-west?sig=abc#frag"));
        Assert.Equal("sorting-west",
            NativeMissingEntityTracker.SanitizeTarget("sorting-west%3Fsig=secret"));
        Assert.Equal("sorting-west",
            NativeMissingEntityTracker.SanitizeTarget("sorting-west\r\nAuthorization: Bearer top-secret"));
        Assert.Equal("parcels/Subscriptions/west",
            NativeMissingEntityTracker.SanitizeTarget("parcels/subscriptions/west/$management"));
        Assert.Equal("parcels/Subscriptions/west",
            NativeMissingEntityTracker.SanitizeTarget("parcels/Subscriptions/west/$transfer/$deadletterqueue"));

        // Credentials, connection strings, reserved endpoints, and path traversal are rejected outright.
        Assert.Null(NativeMissingEntityTracker.SanitizeTarget("Endpoint=sb://localhost;SharedAccessKey=SECRET"));
        Assert.Null(NativeMissingEntityTracker.SanitizeTarget("user:pass@broker/sorting-west"));
        Assert.Null(NativeMissingEntityTracker.SanitizeTarget("$cbs"));
        Assert.Null(NativeMissingEntityTracker.SanitizeTarget("$explorer/api/v1/namespace"));
        Assert.Null(NativeMissingEntityTracker.SanitizeTarget("$Resources/queues"));
        Assert.Null(NativeMissingEntityTracker.SanitizeTarget("health"));
        Assert.Null(NativeMissingEntityTracker.SanitizeTarget("metrics"));
        Assert.Null(NativeMissingEntityTracker.SanitizeTarget("../secret"));

        string longName = new('q', 400);
        string? bounded = NativeMissingEntityTracker.SanitizeTarget(longName);
        Assert.NotNull(bounded);
        Assert.Equal(NativeDiagnosticsLimits.MaxMissingEntityTargetLength, bounded.Length);
    }

    [Fact]
    public void Tracker_enforces_bounded_lru_eviction_and_evicts_resolved_entries_first()
    {
        var clock = new ManualClock(new DateTimeOffset(2026, 12, 26, 12, 0, 0, TimeSpan.Zero));
        var tracker = new NativeMissingEntityTracker(clock, capacity: 3);

        tracker.Record(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, "q1");
        clock.Advance(TimeSpan.FromSeconds(1));
        tracker.Record(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, "q2");
        clock.Advance(TimeSpan.FromSeconds(1));
        tracker.Record(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, "q3");
        tracker.MarkResolved("q2", MissingEntityType.Queue);

        // Inserting q4 evicts resolved q2 before older unresolved q1.
        clock.Advance(TimeSpan.FromSeconds(1));
        tracker.Record(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, "q4");
        MissingEntitiesSnapshot afterResolvedEvict = tracker.GetSnapshot();
        Assert.True(afterResolvedEvict.IsTruncated);
        Assert.Equal(3, afterResolvedEvict.Items.Count);
        Assert.DoesNotContain(afterResolvedEvict.Items, item => item.Target == "q2");
        Assert.Contains(afterResolvedEvict.Items, item => item.Target == "q1");

        // Touch q1 to make it most recently used, then insert q5 -> q3 (LRU) is evicted.
        clock.Advance(TimeSpan.FromSeconds(1));
        tracker.Record(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, "q1");
        clock.Advance(TimeSpan.FromSeconds(1));
        tracker.Record(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, "q5");
        MissingEntitiesSnapshot afterLruEvict = tracker.GetSnapshot();
        Assert.Equal(3, afterLruEvict.Items.Count);
        Assert.DoesNotContain(afterLruEvict.Items, item => item.Target == "q3");
        Assert.Contains(afterLruEvict.Items, item => item.Target == "q1");
        Assert.Contains(afterLruEvict.Items, item => item.Target == "q4");
        Assert.Contains(afterLruEvict.Items, item => item.Target == "q5");
    }

    [Fact]
    public void Diagnostics_marks_entries_resolved_when_registry_adds_matching_entities()
    {
        var registry = new NativeEntityRegistry();
        using var diagnostics = new NativeDiagnostics(registry);

        diagnostics.RecordMissingEntity(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, "sorting-west");
        diagnostics.RecordMissingEntity(MissingEntityOperation.AmqpReceiverAttach, MissingEntityType.Subscription, "parcels/Subscriptions/west");

        Assert.All(diagnostics.GetMissingEntities().Items, item => Assert.False(item.Resolved));

        using var queue = new MessageQueue("sorting-west");
        using var subQueue = new MessageQueue("parcels/Subscriptions/west");
        registry.Register("sorting-west", queue);
        registry.Register("parcels/Subscriptions/west", subQueue, allowSend: false);

        MissingEntitiesSnapshot snapshot = diagnostics.GetMissingEntities();
        Assert.Equal(2, snapshot.Items.Count);
        Assert.All(snapshot.Items, item =>
        {
            Assert.True(item.Resolved);
            Assert.NotNull(item.ResolvedAtUtc);
        });
    }

    [Fact]
    public async Task Unauthorized_amqp_attach_and_cbs_and_http_forbidden_are_excluded_from_missing_entities()
    {
        using X509Certificate2 certificate = CreateCertificate();
        var policies = SasPolicySet.Parse("""{"Policies":[{"Name":"root","Key":"dGVzdC1rZXktMTIzNDU2Nzg5MDEyMzQ1Njc4OTA=","Rights":"Manage,Send,Listen"}]}""");
        using var security = new LocalSecurityOptions(policies, "127.0.0.1", certificate);
        var grants = new NativeGrants(security);
        var registry = new NativeEntityRegistry();
        using var diagnostics = new NativeDiagnostics(registry);
        using var cbs = new NativeCbsEndpoint(grants.Validate, audienceValidator: audience =>
        {
            diagnostics.RecordMissingEntity(MissingEntityOperation.AmqpAttach, MissingEntityType.Unknown, audience);
            return (404, "Not found");
        });
        using var management = new NativeManagementEndpoint(
            registry,
            (connectionId, entityPath, _) => grants.IsAuthorized(connectionId, entityPath, SasRights.Manage, DateTimeOffset.UtcNow),
            onMissingEntity: diagnostics.RecordMissingEntity);
        int port = QueueDeliveryFixture.FreePort();
        using var listener = new NativeListener(
            new NativeListenerOptions
            {
                Port = port,
                TlsCertificate = certificate,
            },
            registry,
            new NativeListenerHooks
            {
                Grants = grants,
                Cbs = cbs,
                Management = management,
                MissingEntity = diagnostics.RecordMissingEntity
            });
        listener.Start();

        // Attempt an unauthenticated AMQP receiver attach and an unauthenticated $management attach.
        var factory = new AmqpConnectionFactory();
        factory.TlsSettings.CertificateValidationCallback = (_, remote, _, _) =>
            remote is not null && remote.GetCertHashString(HashAlgorithmName.SHA256) == certificate.GetCertHashString(HashAlgorithmName.SHA256);

        var connection = await factory.OpenConnectionAsync(
            new Uri($"amqps://127.0.0.1:{port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            TimeSpan.FromSeconds(10));
        try
        {
            var session = connection.CreateSession(new AmqpSessionSettings());
            await session.OpenAsync(TimeSpan.FromSeconds(10));

            var entityLink = new ReceivingAmqpLink(session, new AmqpLinkSettings
            {
                LinkName = "probe-missing",
                Role = true,
                Source = new Source { Address = "secret-missing-queue" },
                Target = new Target { Address = "client" }
            });
            await Assert.ThrowsAnyAsync<AmqpException>(() => entityLink.OpenAsync(TimeSpan.FromSeconds(10)));

            var mgmtLink = new SendingAmqpLink(session, new AmqpLinkSettings
            {
                LinkName = "probe-mgmt",
                Role = false,
                Source = new Source { Address = "client" },
                Target = new Target { Address = "secret-missing-queue/$management" }
            });
            await Assert.ThrowsAnyAsync<AmqpException>(() => mgmtLink.OpenAsync(TimeSpan.FromSeconds(10)));
        }
        finally
        {
            connection.SafeClose();
        }

        // Also check HTTP 403 Forbidden (cross-origin) on NativeAdministrationServer is excluded.
        using var store = new QueueMetadataStore();
        await using var admin = await NativeAdministrationServer.StartAsync(
            store,
            prometheusEnabled: false,
            hooks: new NativeAdministrationHooks
            {
                RecordMissingEntity = diagnostics.RecordMissingEntity
            });
        using var http = new HttpClient { BaseAddress = admin.Endpoint };
        using var forbidden = new HttpRequestMessage(HttpMethod.Get, "/secret-missing-queue?api-version=2021-05");
        forbidden.Headers.Add("Origin", "http://evil.invalid");
        using var response = await http.SendAsync(forbidden);
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);

        // None of the unauthorized probes should appear in missing entity history.
        Assert.Empty(diagnostics.GetMissingEntities().Items);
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
        return X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pfx), null);
    }

    private sealed class ManualClock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan elapsed) => _now = _now.Add(elapsed);
    }
}

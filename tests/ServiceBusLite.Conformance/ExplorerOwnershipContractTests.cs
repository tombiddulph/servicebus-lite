using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Microsoft.AspNetCore.Http;
using ServiceBusLite.Administration;
using ServiceBusLite.Conformance.Administration;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

[Collection("explorer-host")]
public sealed class ExplorerOwnershipContractTests
{
    private static readonly EntityId QueueEntity =
        new(EntityKind.Queue, "orders", Guid.Parse("10000000-0000-0000-0000-000000000001"));

    private sealed class LeaseClock : TimeProvider
    {
        public long Ticks { get; set; }
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Ticks;
    }

    [Fact]
    public async Task Owner_sweep_expires_only_the_idle_interaction_at_ten_minutes()
    {
        var fake = new FakeManagement();
        await using var fixture = await ExplorerHostFixture.StartAsync(fake);
        var clock = new LeaseClock();
        using var sessions = new ReceiveSessions(fixture.ClientOptions, fixture.Channel.Capabilities, clock);
        var request = new DefaultHttpContext();
        request.Request.Headers["RequestVerificationToken"] = "idle";
        var idle = sessions.For(request).Receiver;
        await idle.ReceiveAsync(new ReceiveRequest(QueueEntity), default);
        var idleSession = Assert.Single(fake.Sessions);
        request.Request.Headers["RequestVerificationToken"] = "active";
        var active = sessions.For(request);
        await active.Receiver.ReceiveAsync(new ReceiveRequest(QueueEntity), default);
        var activeSession = Assert.Single(fake.Sessions, session => !ReferenceEquals(session, idleSession));
        clock.Ticks = TimeSpan.FromMinutes(10).Ticks - 1;
        Assert.Same(active, sessions.For(request));
        Assert.Equal(0, idleSession.Disposals);
        clock.Ticks++;
        Assert.Same(active, sessions.For(request));
        await WaitUntil(() => idleSession.Disposals == 1);
        Assert.Equal(1, idleSession.Disposals);
        Assert.Equal(0, activeSession.Disposals);
        request.Request.Headers["RequestVerificationToken"] = "idle";
        Assert.NotSame(idle, sessions.For(request).Receiver);
        Assert.Equal(1, idleSession.Disposals);
    }

    [Fact]
    public async Task Client_abort_cancels_only_the_in_flight_receive_and_preserves_owner_lease()
    {
        var fake = new FakeManagement();
        await using var server = await ExplorerHostFixture.StartAsync(fake);
        using var owner = await SessionAsync(server.Endpoint);
        using var other = await SessionAsync(server.Endpoint);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var cancel = new CancellationTokenSource();

        var pending = owner.PostAsJsonAsync("receive", new { entity = Entity(), maxMessages = 1, waitSeconds = 30 },
            cancel.Token);
        var waiting = await fake.ReceiveStarted.Task.WaitAsync(timeout.Token);
        var requestToken = await waiting.WaitEntered.Task.WaitAsync(timeout.Token);
        Assert.False(requestToken.IsCancellationRequested);

        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
        Assert.True(await waiting.WaitCancelled.Task.WaitAsync(timeout.Token));
        Assert.Equal(0, waiting.Disposals);

        using var followedByOwner = await owner.PostAsJsonAsync("receive", new { entity = Entity() });
        followedByOwner.EnsureSuccessStatusCode();
        Assert.Equal(2, waiting.ReceiveCalls);

        using var followedByOther = await other.PostAsJsonAsync("receive", new { entity = Entity() });
        followedByOther.EnsureSuccessStatusCode();
        Assert.Equal(2, fake.Sessions.Count);
        var otherSession = Assert.Single(fake.Sessions, session => !ReferenceEquals(session, waiting));
        Assert.Equal(1, otherSession.ReceiveCalls);
        Assert.Equal(0, waiting.Disposals);
        Assert.Equal(0, otherSession.Disposals);
    }

    [Fact]
    public async Task Server_disposal_releases_every_owner_session_once()
    {
        var fake = new FakeManagement();
        var server = await ExplorerHostFixture.StartAsync(fake);
        var disposed = false;
        try
        {
            using var owner = await SessionAsync(server.Endpoint);
            using var other = await SessionAsync(server.Endpoint);
            foreach (var client in new[] { owner, other })
            {
                using var response = await client.PostAsJsonAsync("receive", new { entity = Entity() });
                response.EnsureSuccessStatusCode();
            }

            var sessions = fake.Sessions;
            Assert.Equal(2, sessions.Count);
            Assert.All(sessions, session => Assert.Equal(0, session.Disposals));

            await server.DisposeAsync();
            disposed = true;
            Assert.All(sessions, session => Assert.Equal(1, session.Disposals));
        }
        finally
        {
            if (!disposed)
            {
                await server.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task Owner_interactions_are_capped_at_64_without_evicting_existing_leases()
    {
        var fake = new FakeManagement();
        await using var server = await ExplorerHostFixture.StartAsync(fake);
        var clients = new List<HttpClient>();
        var disposed = false;
        try
        {
            for (var i = 0; i < 64; i++)
            {
                var client = await SessionAsync(server.Endpoint);
                clients.Add(client);
                using var response = await client.PostAsJsonAsync("receive", new { entity = Entity() });
                Assert.True(response.IsSuccessStatusCode,
                    $"Owner {i} failed with {(int)response.StatusCode}: {await response.Content.ReadAsStringAsync()}");
            }

            Assert.Equal(64, fake.Sessions.Count);
            var rejectedClient = await SessionAsync(server.Endpoint);
            clients.Add(rejectedClient);
            using var rejected = await rejectedClient.PostAsJsonAsync("receive", new { entity = Entity() });
            Assert.Equal(HttpStatusCode.ServiceUnavailable, rejected.StatusCode);
            Assert.Equal("Busy", (await rejected.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
            Assert.Equal(64, fake.Sessions.Count);

            using var existing = await clients[0].PostAsJsonAsync("receive", new { entity = Entity() });
            existing.EnsureSuccessStatusCode();
            Assert.Equal(2, fake.Sessions[0].ReceiveCalls);
            Assert.Equal(64, fake.Sessions.Count);

            await server.DisposeAsync();
            disposed = true;
            Assert.All(fake.Sessions, session => Assert.Equal(1, session.Disposals));
        }
        finally
        {
            foreach (var client in clients)
            {
                client.Dispose();
            }

            if (!disposed)
            {
                await server.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task Http_renewal_and_settlement_respect_message_lock_expiry()
    {
        var start = new DateTimeOffset(2030, 5, 6, 7, 8, 9, TimeSpan.Zero);
        var clock = new ControllableTimeProvider(start);
        using var host = new AmqpHost(FreePort(), timeProvider: clock);
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        await ((IMessageSender)reader).SendAsync(new(queue, "hello"u8.ToArray()), default);
        await using var server = await ExplorerHostFixture.StartAsync(reader);
        using var owner = await SessionAsync(server.Endpoint);
        var entity = (await owner.GetFromJsonAsync<JsonElement>("entities?kind=Queue"))
            .GetProperty("items")[0].GetProperty("id");

        using var received = await owner.PostAsJsonAsync("receive", new { entity });
        received.EnsureSuccessStatusCode();
        var delivery = (await received.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items")[0];
        var handle = delivery.GetProperty("handle").GetGuid();
        var summary = delivery.GetProperty("message").GetProperty("summary");
        var sequence = summary.GetProperty("key").GetProperty("sequenceNumber").GetString();
        var lockedUntil = summary.GetProperty("lockedUntil").GetDateTimeOffset();
        Assert.Equal(start.AddMinutes(1), lockedUntil);

        clock.Now = lockedUntil.AddTicks(-1);
        var renewed = await Settle(owner, entity, handle, "Renew");
        Assert.Equal("Succeeded", renewed.GetProperty("outcome").GetString());
        var renewedUntil = renewed.GetProperty("lockedUntil").GetDateTimeOffset();
        Assert.Equal(clock.Now.AddMinutes(1), renewedUntil);

        clock.Now = renewedUntil;
        var expired = await Settle(owner, entity, handle, "Complete");
        Assert.Equal("LockLost", expired.GetProperty("outcome").GetString());

        using var retried = await owner.PostAsJsonAsync("receive", new { entity });
        retried.EnsureSuccessStatusCode();
        var next = (await retried.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items")[0];
        var nextSummary = next.GetProperty("message").GetProperty("summary");
        Assert.Equal(sequence, nextSummary.GetProperty("key").GetProperty("sequenceNumber").GetString());
        Assert.Equal(2, nextSummary.GetProperty("deliveryCount").GetInt32());
        var newHandle = next.GetProperty("handle").GetGuid();
        Assert.NotEqual(handle, newHandle);
        Assert.Equal("Succeeded", (await Settle(owner, entity, newHandle, "Complete")).GetProperty("outcome").GetString());
    }

    [Fact]
    public async Task Removal_review_expires_at_its_wire_deadline_and_requires_a_new_preview()
    {
        var start = new DateTimeOffset(2030, 5, 6, 7, 8, 9, TimeSpan.Zero);
        var clock = new ControllableTimeProvider(start);
        using var host = new AmqpHost(FreePort(), timeProvider: clock);
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var sent = await ((IMessageSender)reader).SendAsync(new(queue, "delete"u8.ToArray()), default);
        var sequence = Assert.IsType<long>(sent.SequenceNumber);
        await using var server = await ExplorerHostFixture.StartAsync(reader);
        using var owner = await SessionAsync(server.Endpoint);
        var entity = (await owner.GetFromJsonAsync<JsonElement>("entities?kind=Queue"))
            .GetProperty("items")[0].GetProperty("id");
        var selection = new { entity, subqueue = "Main", sequenceNumbers = new[] { sequence } };

        using var preview = await owner.PostAsJsonAsync("preview-removal", selection);
        preview.EnsureSuccessStatusCode();
        var review = await preview.Content.ReadFromJsonAsync<JsonElement>();
        var reviewId = review.GetProperty("reviewId").GetGuid();
        var expiresAt = review.GetProperty("expiresAt").GetDateTimeOffset();
        Assert.Equal(start.AddMinutes(2), expiresAt);

        clock.Now = expiresAt;
        using var expired = await owner.PostAsJsonAsync("remove",
            new { entity, subqueue = "Main", reviewId, confirmation = "orders" });
        Assert.Equal(HttpStatusCode.Conflict, expired.StatusCode);
        Assert.Equal("StaleTarget", (await expired.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
        Assert.Equal(1, (await reader.GetCountsAsync(queue, default)).Active);

        using var refreshed = await owner.PostAsJsonAsync("preview-removal", selection);
        refreshed.EnsureSuccessStatusCode();
        var nextReview = await refreshed.Content.ReadFromJsonAsync<JsonElement>();
        var nextReviewId = nextReview.GetProperty("reviewId").GetGuid();
        Assert.NotEqual(reviewId, nextReviewId);
        using var removed = await owner.PostAsJsonAsync("remove",
            new { entity, subqueue = "Main", reviewId = nextReviewId, confirmation = "orders" });
        removed.EnsureSuccessStatusCode();
        var outcome = await removed.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal(sequence.ToString(CultureInfo.InvariantCulture), outcome.GetProperty("removed")[0].GetString());
        Assert.Equal(0, (await reader.GetCountsAsync(queue, default)).Active);
    }

    [Fact]
    public async Task Handle_cap_is_1000_per_owner_and_other_owners_stay_independent()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var sender = (IMessageSender)reader;
        for (var i = 0; i < 1002; i++)
        {
            await sender.SendAsync(new(queue, "x"u8.ToArray()), default);
        }

        await using var server = await ExplorerHostFixture.StartAsync(reader);
        using var owner = await SessionAsync(server.Endpoint);
        using var other = await SessionAsync(server.Endpoint);
        var entity = (await owner.GetFromJsonAsync<JsonElement>("entities?kind=Queue"))
            .GetProperty("items")[0].GetProperty("id");
        var handles = new List<Guid>();
        for (var batch = 0; batch < 10; batch++)
        {
            using var response = await owner.PostAsJsonAsync("receive", new { entity, maxMessages = 100 });
            response.EnsureSuccessStatusCode();
            var items = (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items");
            Assert.Equal(100, items.GetArrayLength());
            handles.AddRange(items.EnumerateArray().Select(item => item.GetProperty("handle").GetGuid()));
        }

        Assert.Equal(1000, handles.Distinct().Count());
        using var capped = await owner.PostAsJsonAsync("receive", new { entity, maxMessages = 1 });
        Assert.Equal(HttpStatusCode.ServiceUnavailable, capped.StatusCode);
        Assert.Equal("Busy", (await capped.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());

        using var otherReceive = await other.PostAsJsonAsync("receive", new { entity, maxMessages = 1 });
        otherReceive.EnsureSuccessStatusCode();
        var otherDelivery = (await otherReceive.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items")[0];
        Assert.Equal("1001", otherDelivery.GetProperty("message").GetProperty("summary")
            .GetProperty("key").GetProperty("sequenceNumber").GetString());

        Assert.Equal("Succeeded", (await Settle(owner, entity, handles[0], "Complete")).GetProperty("outcome").GetString());
        using var afterRelease = await owner.PostAsJsonAsync("receive", new { entity, maxMessages = 1 });
        afterRelease.EnsureSuccessStatusCode();
        var next = (await afterRelease.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items")[0];
        Assert.Equal("1002", next.GetProperty("message").GetProperty("summary")
            .GetProperty("key").GetProperty("sequenceNumber").GetString());
        Assert.DoesNotContain(next.GetProperty("handle").GetGuid(), handles);
    }

    private static async Task<JsonElement> Settle(HttpClient client, JsonElement entity, Guid handle, string action)
    {
        using var response = await client.PostAsJsonAsync("settle",
            new { entity, handles = new[] { handle }, action });
        response.EnsureSuccessStatusCode();
        var results = await response.Content.ReadFromJsonAsync<JsonElement>();
        return results[0].Clone();
    }

    private static async Task<HttpClient> SessionAsync(Uri endpoint)
    {
        var http = new HttpClient { BaseAddress = new(endpoint, "/$explorer/api/v1/") };
        http.DefaultRequestHeaders.Add("Origin", endpoint.GetLeftPart(UriPartial.Authority));
        var bootstrap = await http.GetFromJsonAsync<JsonElement>("antiforgery");
        http.DefaultRequestHeaders.Add("RequestVerificationToken", bootstrap.GetProperty("requestToken").GetString());
        return http;
    }

    private static object Entity() =>
        new { kind = "Queue", name = "orders", instanceId = "10000000-0000-0000-0000-000000000001" };

    private static int FreePort()
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        return ((IPEndPoint)socket.LocalEndpoint).Port;
    }

    private static async Task WaitUntil(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition())
        {
            await Task.Delay(25, timeout.Token);
        }
    }

    private sealed class FakeManagement : IManagementReader, IManagementReceiver, IMessageSender
    {
        private readonly object _gate = new();
        private readonly List<FakeReceiveSession> _sessions = [];
        public TaskCompletionSource<FakeReceiveSession> ReceiveStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public IReadOnlyList<FakeReceiveSession> Sessions
        {
            get
            {
                lock (_gate)
                {
                    return [.. _sessions];
                }
            }
        }

        public IReceiveSession CreateSession()
        {
            var session = new FakeReceiveSession(this);
            lock (_gate)
            {
                _sessions.Add(session);
            }

            return session;
        }

        public void NotifyWaiting(FakeReceiveSession session) => ReceiveStarted.TrySetResult(session);
        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, "test", "in-memory", DateTimeOffset.UnixEpoch));
        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<SendResult> SendAsync(SendRequest request, CancellationToken cancellationToken) =>
            Task.FromResult(new SendResult("test", null));
        public Task CancelAsync(MessageKey key, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class FakeReceiveSession(FakeManagement owner) : IReceiveSession
    {
        private int _receiveCalls;
        private int _disposals;
        public int ReceiveCalls => Volatile.Read(ref _receiveCalls);
        public int Disposals => Volatile.Read(ref _disposals);
        public TaskCompletionSource<CancellationToken> WaitEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<bool> WaitCancelled { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task<ReceiveResult> ReceiveAsync(ReceiveRequest request, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _receiveCalls);
            if (request.WaitSeconds > 0)
            {
                WaitEntered.TrySetResult(cancellationToken);
                owner.NotifyWaiting(this);
                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    WaitCancelled.TrySetResult(cancellationToken.IsCancellationRequested);
                    throw;
                }
            }

            return new ReceiveResult([]);
        }

        public Task<ReceiveResult> ReceiveDeferredAsync(DeferredRequest request, CancellationToken cancellationToken) =>
            Task.FromResult(new ReceiveResult([]));
        public Task<IReadOnlyList<SettlementResult>> SettleAsync(SettlementRequest request,
            CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<SettlementResult>>([]);
        public void Dispose() => Interlocked.Increment(ref _disposals);
    }
}

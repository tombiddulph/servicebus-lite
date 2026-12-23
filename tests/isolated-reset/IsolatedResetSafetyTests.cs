using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json.Nodes;
using Azure.Messaging.ServiceBus;
using Xunit;

namespace ServiceBusLite.IsolatedReset;

public sealed class IsolatedResetSafetyTests
{
    [Fact]
    public async Task Reset_requires_explicit_opt_in_and_management_http_has_no_reset_route()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        await using var fixture = await IsolatedResetFixture.StartAsync(
            new IsolatedResetOptions { EnableReset = false }, ct);
        using var lease = fixture.AcquireLease(ct);
        var original = lease.Info;
        await TestSupport.SendAsync(lease.AmqpPort, "orders", "keep", ct);

        var error = await Assert.ThrowsAsync<IsolatedResetException>(() => fixture.ResetAsync(ct));
        Assert.Equal(IsolatedResetError.ResetNotEnabled, error.Code);
        lease.EnsureCurrent();

        using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{lease.AdminPort}") };
        foreach (var (method, path) in new[]
                 {
                     (HttpMethod.Get, "/$reset"),
                     (HttpMethod.Put, "/$reset"),
                     (HttpMethod.Delete, "/$reset"),
                     (HttpMethod.Post, "/reset")
                 })
        {
            using var request = new HttpRequestMessage(method, path);
            if (method == HttpMethod.Put)
            {
                request.Content = new StringContent("", Encoding.UTF8, "application/xml");
            }

            using var response = await http.SendAsync(request, ct);
            Assert.False(response.IsSuccessStatusCode, $"{method} {path} unexpectedly succeeded.");
        }

        Assert.Equal("keep", await TestSupport.PeekBodyAsync(lease.AmqpPort, "orders", ct));
        Assert.Equal(original.GenerationId, lease.GenerationId);
        lease.Dispose();
        var afterLease = fixture.AcquireLease(ct);
        Assert.Equal(original, afterLease.Info);
        afterLease.Dispose();

        await fixture.DisposeAsync();
        Assert.False(Directory.Exists(fixture.RootDirectory));
        await fixture.DisposeAsync();
    }

    [Fact]
    public async Task Active_leases_and_concurrent_use_reject_reset_without_changing_generation()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pauseFirstReset = 1;
        await using var fixture = await IsolatedResetFixture.StartAsync(new IsolatedResetOptions
        {
            EnableReset = true,
            AfterStagingBeforeCommit = async (_, token) =>
            {
                if (Interlocked.Exchange(ref pauseFirstReset, 0) != 1)
                {
                    return;
                }

                entered.TrySetResult();
                await release.Task.WaitAsync(token);
            }
        }, ct);

        string gen1;
        using (var lease = fixture.AcquireLease(ct))
        {
            gen1 = lease.GenerationId;
            await TestSupport.SendAsync(lease.AmqpPort, "orders", "busy", ct);
        }

        using (var lease = fixture.AcquireLease(ct))
        {
            var busy = await Assert.ThrowsAsync<IsolatedResetException>(() => fixture.ResetAsync(ct));
            Assert.Equal(IsolatedResetError.FixtureBusy, busy.Code);
            lease.EnsureCurrent();
            Assert.Equal("busy", await TestSupport.PeekBodyAsync(lease.AmqpPort, "orders", ct));
        }

        var resetTask = fixture.ResetAsync(ct);
        await entered.Task.WaitAsync(ct);

        var racingReset = await Assert.ThrowsAsync<IsolatedResetException>(() => fixture.ResetAsync(ct));
        Assert.Equal(IsolatedResetError.ResetInProgress, racingReset.Code);

        var racingLease = Assert.Throws<IsolatedResetException>(() => fixture.AcquireLease(ct));
        Assert.Equal(IsolatedResetError.ResetInProgress, racingLease.Code);

        release.SetResult();
        var gen2 = await resetTask.WaitAsync(ct);
        Assert.NotEqual(gen1, gen2.GenerationId);

        using (var lease = fixture.AcquireLease(ct))
        {
            Assert.Equal(gen2.GenerationId, lease.GenerationId);
            lease.EnsureCurrent();
            Assert.Null(await TestSupport.PeekBodyAsync(lease.AmqpPort, "orders", ct));
        }

        var stale = await Assert.ThrowsAsync<IsolatedResetException>(() => fixture.ResetAsync(gen1, ct));
        Assert.Equal(IsolatedResetError.StaleGeneration, stale.Code);

        using (var lease = fixture.AcquireLease(ct))
        {
            Assert.Equal(gen2.GenerationId, lease.GenerationId);
            lease.EnsureCurrent();
        }

        var gen3 = await fixture.ResetAsync(gen2.GenerationId, ct);
        Assert.NotEqual(gen2.GenerationId, gen3.GenerationId);
        Assert.NotEqual(gen2.AmqpPort, gen3.AmqpPort);
        Assert.NotEqual(gen2.AdminPort, gen3.AdminPort);
        Assert.NotEqual(gen2.DatabasePath, gen3.DatabasePath);
        Assert.NotEqual(gen2.GenerationDirectory, gen3.GenerationDirectory);
    }

    [Fact]
    public async Task Cancellation_before_commit_keeps_old_generation_and_repeat_reset_succeeds()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        using var cancelStaged = new CancellationTokenSource();
        var cancelOnce = 1;
        await using var fixture = await IsolatedResetFixture.StartAsync(new IsolatedResetOptions
        {
            EnableReset = true,
            AfterStagingBeforeCommit = (_, _) =>
            {
                if (Interlocked.Exchange(ref cancelOnce, 0) == 1)
                {
                    cancelStaged.Cancel();
                }

                return Task.CompletedTask;
            }
        }, ct);

        string gen1;
        using (var lease = fixture.AcquireLease(ct))
        {
            gen1 = lease.GenerationId;
            await TestSupport.SendAsync(lease.AmqpPort, "orders", "old", ct);
        }

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => fixture.ResetAsync(cancelStaged.Token));

        using (var lease = fixture.AcquireLease(ct))
        {
            Assert.Equal(gen1, lease.GenerationId);
            lease.EnsureCurrent();
            Assert.Equal("old", await TestSupport.PeekBodyAsync(lease.AmqpPort, "orders", ct));
        }
        Assert.Equal([Path.Combine(fixture.RootDirectory, gen1)], Directory.GetDirectories(fixture.RootDirectory));

        using var precondition = new CancellationTokenSource();
        precondition.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => fixture.ResetAsync(precondition.Token));

        var gen2 = await fixture.ResetAsync(ct);
        Assert.NotEqual(gen1, gen2.GenerationId);
        Assert.False(Directory.Exists(Path.Combine(fixture.RootDirectory, gen1)));
        using (var lease = fixture.AcquireLease(ct))
        {
            Assert.Equal(gen2.GenerationId, lease.GenerationId);
            Assert.Null(await TestSupport.PeekBodyAsync(lease.AmqpPort, "orders", ct));
        }
    }

    [Fact]
    public async Task Failure_before_commit_cleans_staged_generation_and_keeps_old_generation()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        var failOnce = 1;
        await using var fixture = await IsolatedResetFixture.StartAsync(new IsolatedResetOptions
        {
            EnableReset = true,
            AfterStagingBeforeCommit = (_, _) =>
            {
                if (Interlocked.Exchange(ref failOnce, 0) == 1)
                {
                    throw new InvalidOperationException("simulated pre-commit failure");
                }

                return Task.CompletedTask;
            }
        }, ct);

        string gen1;
        using (var lease = fixture.AcquireLease(ct))
        {
            gen1 = lease.GenerationId;
            await TestSupport.SendAsync(lease.AmqpPort, "orders", "survives", ct);
        }

        var failure = await Assert.ThrowsAsync<IsolatedResetException>(() => fixture.ResetAsync(ct));
        Assert.Equal(IsolatedResetError.ResetFailed, failure.Code);

        using (var lease = fixture.AcquireLease(ct))
        {
            Assert.Equal(gen1, lease.GenerationId);
            lease.EnsureCurrent();
            Assert.Equal("survives", await TestSupport.PeekBodyAsync(lease.AmqpPort, "orders", ct));
        }
        Assert.Single(Directory.GetDirectories(fixture.RootDirectory));

        var gen2 = await fixture.ResetAsync(ct);
        Assert.NotEqual(gen1, gen2.GenerationId);
    }

    [Fact]
    public async Task Failure_after_old_stopped_faults_fixture_and_refuses_further_use_or_reset()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        var failOnce = 1;
        await using var fixture = await IsolatedResetFixture.StartAsync(new IsolatedResetOptions
        {
            EnableReset = true,
            AfterOldStoppedBeforePublish = (_, _) =>
            {
                if (Interlocked.Exchange(ref failOnce, 0) == 1)
                {
                    throw new InvalidOperationException("simulated post-stop failure");
                }

                return Task.CompletedTask;
            }
        }, ct);

        int oldAdminPort;
        using (var lease = fixture.AcquireLease(ct))
        {
            oldAdminPort = lease.AdminPort;
            await TestSupport.SendAsync(lease.AmqpPort, "orders", "old", ct);
        }

        var failure = await Assert.ThrowsAsync<IsolatedResetException>(() => fixture.ResetAsync(ct));
        Assert.Equal(IsolatedResetError.ResetFailed, failure.Code);

        var acquire = Assert.Throws<IsolatedResetException>(() => fixture.AcquireLease(ct));
        Assert.Equal(IsolatedResetError.FixtureFaulted, acquire.Code);
        var retry = await Assert.ThrowsAsync<IsolatedResetException>(() => fixture.ResetAsync(ct));
        Assert.Equal(IsolatedResetError.FixtureFaulted, retry.Code);

        await TestSupport.WaitForHttpFailureAsync(oldAdminPort, ct);
        await fixture.DisposeAsync();
        Assert.False(Directory.Exists(fixture.RootDirectory));
    }

    [Fact]
    public async Task Ownership_tampering_and_shared_or_foreign_roots_fail_closed_without_deleting_data()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var parent = Directory.CreateTempSubdirectory("sbl-reset-safety-");
        try
        {
            var foreign = Directory.CreateDirectory(Path.Combine(parent.FullName, "foreign")).FullName;
            var sentinel = Path.Combine(foreign, "sentinel.txt");
            await File.WriteAllTextAsync(sentinel, "user data", ct);
            var foreignError = await Assert.ThrowsAsync<IsolatedResetException>(() =>
                IsolatedResetFixture.StartAsync(new IsolatedResetOptions { EnableReset = true, RootDirectory = foreign }, ct));
            Assert.Equal(IsolatedResetError.SharedTarget, foreignError.Code);
            Assert.Equal("user data", await File.ReadAllTextAsync(sentinel, ct));

            var rootTarget = Directory.CreateDirectory(Path.Combine(parent.FullName, "root-target")).FullName;
            var rootKeep = Path.Combine(rootTarget, "keep.txt");
            await File.WriteAllTextAsync(rootKeep, "root data", ct);
            var rootLink = Path.Combine(parent.FullName, "root-link");
            Directory.CreateSymbolicLink(rootLink, rootTarget);
            var symlinkRootError = await Assert.ThrowsAsync<IsolatedResetException>(() =>
                IsolatedResetFixture.StartAsync(new IsolatedResetOptions { EnableReset = true, RootDirectory = rootLink }, ct));
            Assert.Equal(IsolatedResetError.SharedTarget, symlinkRootError.Code);
            Assert.Equal("root data", await File.ReadAllTextAsync(rootKeep, ct));
            Assert.Equal(["keep.txt"], [.. Directory.GetFileSystemEntries(rootTarget).Select(path => Path.GetFileName(path)!)]);

            var sharedRoot = Path.Combine(parent.FullName, "shared");
            await using var first = await IsolatedResetFixture.StartAsync(
                new IsolatedResetOptions { EnableReset = true, RootDirectory = sharedRoot }, ct);
            var sharedError = await Assert.ThrowsAsync<IsolatedResetException>(() =>
                IsolatedResetFixture.StartAsync(new IsolatedResetOptions { EnableReset = true, RootDirectory = sharedRoot }, ct));
            Assert.Equal(IsolatedResetError.SharedTarget, sharedError.Code);

            using (var lease = first.AcquireLease(ct))
            {
                await TestSupport.SendAsync(lease.AmqpPort, "orders", "owned", ct);
            }

            string gen1;
            string manifestPath;
            string originalManifest;
            using (var lease = first.AcquireLease(ct))
            {
                gen1 = lease.GenerationId;
                manifestPath = lease.OwnershipManifestPath;
                originalManifest = await File.ReadAllTextAsync(manifestPath, ct);
                var node = JsonNode.Parse(originalManifest)!.AsObject();
                node["ProcessId"] = 1;
                await File.WriteAllTextAsync(manifestPath, node.ToJsonString(), ct);
            }

            var tamper = await Assert.ThrowsAsync<IsolatedResetException>(() => first.ResetAsync(ct));
            Assert.Equal(IsolatedResetError.OwnershipProofFailed, tamper.Code);
            using (var lease = first.AcquireLease(ct))
            {
                Assert.Equal(gen1, lease.GenerationId);
                lease.EnsureCurrent();
                Assert.Equal("owned", await TestSupport.PeekBodyAsync(lease.AmqpPort, "orders", ct));
            }

            await File.WriteAllTextAsync(manifestPath, originalManifest, ct);
            var gen2 = await first.ResetAsync(ct);
            Assert.NotEqual(gen1, gen2.GenerationId);
            Assert.Equal("user data", await File.ReadAllTextAsync(sentinel, ct));
        }
        finally
        {
            parent.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Symlinked_generation_with_foreign_content_fails_closed_without_deleting_it()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        var parent = Directory.CreateTempSubdirectory("sbl-reset-symlink-");
        try
        {
            await using var fixture = await IsolatedResetFixture.StartAsync(
                new IsolatedResetOptions { EnableReset = true }, ct);
            string gen1;
            string generationDirectory;
            string manifestPath;
            using (var lease = fixture.AcquireLease(ct))
            {
                gen1 = lease.GenerationId;
                generationDirectory = lease.GenerationDirectory;
                manifestPath = lease.OwnershipManifestPath;
                await TestSupport.SendAsync(lease.AmqpPort, "orders", "old", ct);
            }

            var foreign = Directory.CreateDirectory(Path.Combine(parent.FullName, "foreign")).FullName;
            var foreignManifest = Path.Combine(foreign, "ownership.json");
            File.Copy(manifestPath, foreignManifest);
            var foreignData = Path.Combine(foreign, "broker.db");
            await File.WriteAllTextAsync(foreignData, "FOREIGN-CONTENT", ct);

            var backup = generationDirectory + ".backup";
            Directory.Move(generationDirectory, backup);
            Directory.CreateSymbolicLink(generationDirectory, foreign);
            try
            {
                var failure = await Assert.ThrowsAsync<IsolatedResetException>(() => fixture.ResetAsync(ct));
                Assert.Equal(IsolatedResetError.OwnershipProofFailed, failure.Code);
                Assert.Equal("FOREIGN-CONTENT", await File.ReadAllTextAsync(foreignData, ct));
                Assert.True(File.Exists(foreignManifest));
            }
            finally
            {
                Directory.Delete(generationDirectory);
                Directory.Move(backup, generationDirectory);
            }
            Assert.Equal("FOREIGN-CONTENT", await File.ReadAllTextAsync(foreignData, ct));

            using (var lease = fixture.AcquireLease(ct))
            {
                Assert.Equal(gen1, lease.GenerationId);
                lease.EnsureCurrent();
                Assert.Equal("old", await TestSupport.PeekBodyAsync(lease.AmqpPort, "orders", ct));
            }
        }
        finally
        {
            parent.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Retired_generation_cannot_settle_or_deliver_scheduled_messages_into_next_generation()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        await using var fixture = await IsolatedResetFixture.StartAsync(
            new IsolatedResetOptions { EnableReset = true }, ct);

        string gen1;
        int oldAmqpPort;
        int oldAdminPort;
        ServiceBusReceiver? oldReceiver = null;
        ServiceBusClient? oldClient = null;
        ServiceBusReceivedMessage? locked = null;
        using (var lease = fixture.AcquireLease(ct))
        {
            gen1 = lease.GenerationId;
            oldAmqpPort = lease.AmqpPort;
            oldAdminPort = lease.AdminPort;
            oldClient = TestSupport.CreateClient(oldAmqpPort, TimeSpan.FromSeconds(2));
            await using var sender = oldClient.CreateSender("orders");
            oldReceiver = oldClient.CreateReceiver("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("stale-locked"), ct);
            locked = await oldReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(locked);
            var due = DateTimeOffset.UtcNow.AddMilliseconds(700);
            await sender.ScheduleMessageAsync(new ServiceBusMessage("stale-scheduled"), due, ct);
        }

        var gen2 = await fixture.ResetAsync(ct);
        Assert.NotEqual(gen1, gen2.GenerationId);
        Assert.NotEqual(oldAmqpPort, gen2.AmqpPort);
        Assert.NotEqual(oldAdminPort, gen2.AdminPort);
        await TestSupport.WaitForHttpFailureAsync(oldAdminPort, ct);
        Assert.True(await TestSupport.AdminHealthFailsAsync(oldAdminPort, ct));

        using (var settleTimeout = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            settleTimeout.CancelAfter(TimeSpan.FromSeconds(4));
            var settlement = await Record.ExceptionAsync(() =>
                oldReceiver!.CompleteMessageAsync(locked!, settleTimeout.Token));
            Assert.NotNull(settlement);
        }

        await Task.Delay(900, ct);
        using (var lease = fixture.AcquireLease(ct))
        {
            Assert.Equal(gen2.GenerationId, lease.GenerationId);
            await using var client = TestSupport.CreateClient(lease.AmqpPort);
            await using var receiver = client.CreateReceiver("orders");
            await using var sender = client.CreateSender("orders");
            Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            await sender.SendMessageAsync(new ServiceBusMessage("fresh"), ct);
            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(received);
            Assert.Equal("fresh", received.Body.ToString());
            Assert.Equal(1, received.SequenceNumber);
            await receiver.CompleteMessageAsync(received, ct);
        }
        Assert.False(Directory.Exists(Path.Combine(fixture.RootDirectory, gen1)));

        if (oldReceiver is not null)
        {
            await oldReceiver.DisposeAsync();
        }

        if (oldClient is not null)
        {
            await oldClient.DisposeAsync();
        }
    }
}

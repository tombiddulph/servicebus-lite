using System.Globalization;
using System.Text;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class MessageFlowComparisonTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task EquivalentRuns_WithDifferentIdsTimestampsAndBranchOrdering_MatchAndExportIdenticalBaselineJson()
    {
        // Run 1: baseline with initial time T0, one set of IDs, tracking consumed before sorting.
        MessageFlowBaseline baseline = await RunParcelAcceptedScenarioAsync(
            initialTime: new DateTimeOffset(2026, 1, 10, 8, 0, 0, TimeSpan.Zero),
            messageId: $"parcel-{Guid.NewGuid():N}",
            correlationId: $"corr-{Guid.NewGuid():N}",
            includeTrackingRule: true,
            consumeSortingFirst: false,
            deadLetterTracking: false);

        Assert.True(baseline.IsComplete);
        Assert.False(baseline.IsTruncated);
        Assert.False(baseline.PayloadsIncluded);
        Assert.Equal(MessageFlowBaseline.CurrentSchemaVersion, baseline.SchemaVersion);
        Assert.Equal(1, baseline.FlowCount);
        Assert.Equal(2, baseline.Entries.Count);

        // Export opt-in versioned JSON baseline to disk and reload it.
        string tempDir = Path.Combine(Path.GetTempPath(), $"sbl-flow-baseline-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            string baselinePath = Path.Combine(tempDir, "parcel-accepted.baseline.json");
            await baseline.SaveAsync(baselinePath);
            string json = await File.ReadAllTextAsync(baselinePath);

            // Payloads, application property values, and generated identifiers must never appear in the baseline.
            Assert.Contains("\"schemaVersion\": 1", json, StringComparison.Ordinal);
            Assert.Contains("\"complete\": true", json, StringComparison.Ordinal);
            Assert.Contains("\"payloadsIncluded\": false", json, StringComparison.Ordinal);
            Assert.DoesNotContain("SENSITIVE_PARCEL_BODY", json, StringComparison.Ordinal);
            Assert.DoesNotContain("SECRET_CUSTOMER_REF", json, StringComparison.Ordinal);
            Assert.DoesNotContain("parcel-", json, StringComparison.Ordinal);
            Assert.DoesNotContain("corr-", json, StringComparison.Ordinal);

            MessageFlowBaseline reloaded = await MessageFlowBaseline.LoadAsync(baselinePath);
            Assert.Equal(baseline, reloaded);

            // Run 2: later timestamp, brand-new IDs, and independent branches consumed in reverse order.
            MessageFlowBaseline secondRun = await RunParcelAcceptedScenarioAsync(
                initialTime: new DateTimeOffset(2026, 6, 20, 19, 30, 0, TimeSpan.Zero),
                messageId: $"other-{Guid.NewGuid():N}",
                correlationId: $"trace-{Guid.NewGuid():N}",
                includeTrackingRule: true,
                consumeSortingFirst: true,
                deadLetterTracking: false);

            MessageFlowComparisonResult result = MessageFlowComparer.Compare(reloaded, secondRun);
            Assert.True(result.IsMatch, result.FormatReport());
            Assert.Empty(result.Differences);
            reloaded.AssertMatches(secondRun);

            // Canonical JSON output must be byte-for-byte identical across equivalent runs.
            Assert.Equal(reloaded.ToJson(), secondRun.ToJson());
        }
        finally
        {
            Directory.Delete(tempDir, recursive: true);
        }
    }

    [Fact]
    public async Task MissingCopy_WhenRoutingChangeDropsTrackingCopyOfParcelAccepted_ReportsExactDisappearedDelivery()
    {
        MessageFlowBaseline expected = await RunParcelAcceptedScenarioAsync(
            initialTime: new DateTimeOffset(2026, 2, 1, 9, 0, 0, TimeSpan.Zero),
            messageId: $"baseline-{Guid.NewGuid():N}",
            correlationId: $"corr-{Guid.NewGuid():N}",
            includeTrackingRule: true,
            consumeSortingFirst: false,
            deadLetterTracking: false);

        // Routing change drops the tracking subscription match while sorting still arrives and completes.
        MessageFlowBaseline actual = await RunParcelAcceptedScenarioAsync(
            initialTime: new DateTimeOffset(2026, 2, 1, 10, 0, 0, TimeSpan.Zero),
            messageId: $"regressed-{Guid.NewGuid():N}",
            correlationId: $"corr-{Guid.NewGuid():N}",
            includeTrackingRule: false,
            consumeSortingFirst: true,
            deadLetterTracking: false);

        MessageFlowComparisonResult result = expected.CompareTo(actual);
        Assert.False(result.IsMatch);
        Assert.Empty(result.Extra);
        Assert.Empty(result.ChangedOutcomes);
        Assert.Empty(result.IncompleteRecordings);

        MessageFlowDifference missing = Assert.Single(result.Missing);
        Assert.Equal(MessageFlowDifferenceKind.Missing, missing.Kind);
        Assert.Equal(1, missing.ExpectedCount);
        Assert.Equal(0, missing.ActualCount);
        Assert.NotNull(missing.Path);
        Assert.Equal("ParcelAccepted", missing.Path.Subject);
        Assert.Contains(missing.Path.Hops, hop =>
            hop.Kind == MessageFlowHopKind.RuleMatched &&
            hop.Subscription == "tracking" &&
            hop.RuleName == "track-accepted");
        Assert.Contains(missing.Path.Hops, hop =>
            hop.Kind == MessageFlowHopKind.Forwarded &&
            hop.TargetEntity == "tracking-work");
        Assert.Equal(MessageFlowOutcomeKind.Completed, missing.ExpectedOutcome?.Kind);
        Assert.Equal("tracking-work", missing.ExpectedOutcome?.Entity);

        // Report pinpoints the missing tracking delivery and does not falsely flag sorting.
        string report = result.FormatReport();
        Assert.Contains("ParcelAccepted", report, StringComparison.Ordinal);
        Assert.Contains("tracking-work", report, StringComparison.Ordinal);
        Assert.DoesNotContain("sorting-work", report, StringComparison.Ordinal);

        var thrown = Assert.Throws<MessageFlowComparisonException>(() => expected.AssertMatches(actual));
        Assert.Same(result.Missing[0].Path, thrown.Result!.Missing[0].Path);
    }

    [Fact]
    public async Task ExtraDeliveryAndChangedOutcome_AreReportedDistinctly()
    {
        // Baseline: tracking and sorting both complete.
        MessageFlowBaseline expected = await RunParcelAcceptedScenarioAsync(
            initialTime: new DateTimeOffset(2026, 3, 1, 12, 0, 0, TimeSpan.Zero),
            messageId: "m-1",
            correlationId: "c-1",
            includeTrackingRule: true,
            consumeSortingFirst: false,
            deadLetterTracking: false);

        // Changed outcome: tracking still receives ParcelAccepted on the same routing path, but dead-letters it.
        MessageFlowBaseline deadLetteredRun = await RunParcelAcceptedScenarioAsync(
            initialTime: new DateTimeOffset(2026, 3, 1, 12, 5, 0, TimeSpan.Zero),
            messageId: "m-2",
            correlationId: "c-2",
            includeTrackingRule: true,
            consumeSortingFirst: true,
            deadLetterTracking: true,
            deadLetterReason: "TrackingRejected");

        MessageFlowComparisonResult changedResult = expected.CompareTo(deadLetteredRun);
        Assert.False(changedResult.IsMatch);
        Assert.Empty(changedResult.Missing);
        Assert.Empty(changedResult.Extra);
        MessageFlowDifference changed = Assert.Single(changedResult.ChangedOutcomes);
        Assert.Equal(MessageFlowOutcomeKind.Completed, changed.ExpectedOutcome?.Kind);
        Assert.Equal("tracking-work", changed.ExpectedOutcome?.Entity);
        Assert.Equal(MessageFlowOutcomeKind.DeadLettered, changed.ActualOutcome?.Kind);
        Assert.Equal("tracking-work/$deadletterqueue", changed.ActualOutcome?.Entity);
        Assert.Equal("TrackingRejected", changed.ActualOutcome?.Reason);

        // Different dead-letter reason reports ChangedOutcome by default, but matches when CompareOutcomeReason = false.
        MessageFlowBaseline otherReasonRun = await RunParcelAcceptedScenarioAsync(
            initialTime: new DateTimeOffset(2026, 3, 1, 12, 10, 0, TimeSpan.Zero),
            messageId: "m-3",
            correlationId: "c-3",
            includeTrackingRule: true,
            consumeSortingFirst: false,
            deadLetterTracking: true,
            deadLetterReason: "DifferentReason");

        MessageFlowComparisonResult reasonDiff = deadLetteredRun.CompareTo(otherReasonRun);
        Assert.False(reasonDiff.IsMatch);
        Assert.Single(reasonDiff.ChangedOutcomes);

        MessageFlowComparisonResult ignoreReason = deadLetteredRun.CompareTo(
            otherReasonRun,
            new MessageFlowComparisonOptions { CompareOutcomeReason = false });
        Assert.True(ignoreReason.IsMatch, ignoreReason.FormatReport());

        // Extra subscription copy (billing) is reported as Extra.
        MessageFlowBaseline extraBranchRun = await RunParcelAcceptedScenarioAsync(
            initialTime: new DateTimeOffset(2026, 3, 1, 12, 15, 0, TimeSpan.Zero),
            messageId: "m-4",
            correlationId: "c-4",
            includeTrackingRule: true,
            consumeSortingFirst: false,
            deadLetterTracking: false,
            includeExtraBillingSubscription: true);

        MessageFlowComparisonResult extraResult = expected.CompareTo(extraBranchRun);
        Assert.False(extraResult.IsMatch);
        Assert.Empty(extraResult.Missing);
        Assert.Empty(extraResult.ChangedOutcomes);
        MessageFlowDifference extra = Assert.Single(extraResult.Extra);
        Assert.Equal(0, extra.ExpectedCount);
        Assert.Equal(1, extra.ActualCount);
        Assert.Contains(extra.Path!.Hops, hop =>
            hop.Kind == MessageFlowHopKind.RuleMatched && hop.Subscription == "billing");
    }

    [Fact]
    public async Task CountMismatchesAndDiamondForwarding_DistinguishExactBranchesAndCounts()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = DateTimeOffset.UtcNow);
        await host.Administration.CreateQueueAsync("shared-work");
        await host.Administration.CreateTopicAsync("parcels");
        await host.Administration.CreateSubscriptionAsync(new CreateSubscriptionOptions("parcels", "tracking")
        {
            ForwardTo = "shared-work"
        });
        await host.Administration.CreateSubscriptionAsync(new CreateSubscriptionOptions("parcels", "sorting")
        {
            ForwardTo = "shared-work"
        });
        await host.Administration.DeleteRuleAsync("parcels", "tracking", "$Default");
        await host.Administration.CreateRuleAsync("parcels", "tracking", new CreateRuleOptions(
            "tag-tracking",
            new SqlRuleFilter("1=1"))
        {
            Action = new SqlRuleAction("SET branch = 'tracking'")
        });
        await host.Administration.DeleteRuleAsync("parcels", "sorting", "$Default");
        await host.Administration.CreateRuleAsync("parcels", "sorting", new CreateRuleOptions(
            "tag-sorting",
            new SqlRuleFilter("1=1"))
        {
            Action = new SqlRuleAction("SET branch = 'sorting'")
        });

        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("parcels");
        await using var receiver = client.CreateReceiver("shared-work");

        // Scope 1: send 2 ParcelAccepted messages; complete sorting copies and dead-letter tracking copies.
        MessageFlowBaseline twoMessages;
        using (MessageFlowRecordingScope scope = host.StartFlowRecording())
        {
            for (int index = 0; index < 2; index++)
            {
                await sender.SendMessageAsync(new ServiceBusMessage("body")
                {
                    MessageId = $"batch1-{index}",
                    Subject = "ParcelAccepted"
                });
            }

            for (int index = 0; index < 4; index++)
            {
                ServiceBusReceivedMessage msg = await receiver.ReceiveMessageAsync(Wait)
                    ?? throw new TimeoutException("Expected forwarded message.");
                if (Equals(msg.ApplicationProperties["branch"], "tracking"))
                {
                    await receiver.DeadLetterMessageAsync(msg, "TrackingDown", "offline");
                }
                else
                {
                    await receiver.CompleteMessageAsync(msg);
                }
            }

            twoMessages = scope.Stop();
        }

        Assert.True(twoMessages.IsComplete);
        Assert.Equal(2, twoMessages.Entries.Count);
        Assert.Contains(twoMessages.Entries, entry =>
            entry.Count == 2 &&
            entry.Outcome.Kind == MessageFlowOutcomeKind.Completed &&
            entry.Path.Hops.Any(hop => hop.Subscription == "sorting"));
        Assert.Contains(twoMessages.Entries, entry =>
            entry.Count == 2 &&
            entry.Outcome.Kind == MessageFlowOutcomeKind.DeadLettered &&
            entry.Outcome.Reason == "TrackingDown" &&
            entry.Path.Hops.Any(hop => hop.Subscription == "tracking"));

        // Scope 2: send only 1 message -> count mismatch (expected 2, actual 1 on both branches).
        MessageFlowBaseline oneMessage;
        using (MessageFlowRecordingScope scope = host.StartFlowRecording())
        {
            await sender.SendMessageAsync(new ServiceBusMessage("body")
            {
                MessageId = "batch2-0",
                Subject = "ParcelAccepted"
            });
            for (int index = 0; index < 2; index++)
            {
                ServiceBusReceivedMessage msg = await receiver.ReceiveMessageAsync(Wait)
                    ?? throw new TimeoutException("Expected forwarded message.");
                if (Equals(msg.ApplicationProperties["branch"], "tracking"))
                {
                    await receiver.DeadLetterMessageAsync(msg, "TrackingDown", "offline");
                }
                else
                {
                    await receiver.CompleteMessageAsync(msg);
                }
            }

            oneMessage = scope.Stop();
        }

        MessageFlowComparisonResult fewerResult = twoMessages.CompareTo(oneMessage);
        Assert.False(fewerResult.IsMatch);
        Assert.Equal(2, fewerResult.Missing.Count);
        Assert.All(fewerResult.Missing, diff =>
        {
            Assert.Equal(2, diff.ExpectedCount);
            Assert.Equal(1, diff.ActualCount);
        });

        MessageFlowComparisonResult moreResult = oneMessage.CompareTo(twoMessages);
        Assert.False(moreResult.IsMatch);
        Assert.Equal(2, moreResult.Extra.Count);
        Assert.All(moreResult.Extra, diff =>
        {
            Assert.Equal(1, diff.ExpectedCount);
            Assert.Equal(2, diff.ActualCount);
        });
    }

    [Fact]
    public async Task IncompleteRecordings_TruncatedActiveDisposedRestoredOrImportedIncomplete_NeverPassComparison()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = DateTimeOffset.UtcNow);
        await host.Administration.CreateQueueAsync("orders");
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        // Complete baseline of 1 message.
        MessageFlowBaseline completeSingle;
        using (MessageFlowRecordingScope scope = host.StartFlowRecording())
        {
            await SendAndCompleteAsync(sender, receiver, "ok-1");
            completeSingle = scope.Stop();
        }

        Assert.True(completeSingle.IsComplete);

        // 1. Truncated by MaxFlows: captures flow 1 identically, drops flow 2.
        // Must fail BOTH against completeSingle (identical captured subset!) and against itself!
        MessageFlowBaseline truncatedByFlows;
        using (MessageFlowRecordingScope scope = host.StartFlowRecording(new MessageFlowRecordingOptions { MaxFlows = 1 }))
        {
            await SendAndCompleteAsync(sender, receiver, "trunc-flow-1");
            await SendAndCompleteAsync(sender, receiver, "trunc-flow-2");
            truncatedByFlows = scope.Stop();
        }

        Assert.False(truncatedByFlows.IsComplete);
        Assert.True(truncatedByFlows.IsTruncated);
        Assert.Equal(1, truncatedByFlows.FlowCount);
        Assert.Equal(1, truncatedByFlows.DroppedFlowCount);
        Assert.True(truncatedByFlows.DroppedStepCount > 0);
        Assert.Contains(truncatedByFlows.IncompleteReasons, r => r.Contains("MaxFlows", StringComparison.Ordinal));

        MessageFlowComparisonResult vsComplete = completeSingle.CompareTo(truncatedByFlows);
        Assert.False(vsComplete.IsMatch);
        Assert.Single(vsComplete.IncompleteRecordings);

        MessageFlowComparisonResult vsSelf = truncatedByFlows.CompareTo(truncatedByFlows);
        Assert.False(vsSelf.IsMatch);
        Assert.Equal(2, vsSelf.IncompleteRecordings.Count);

        // 2. Truncated by MaxSteps.
        MessageFlowBaseline truncatedBySteps;
        using (MessageFlowRecordingScope scope = host.StartFlowRecording(new MessageFlowRecordingOptions { MaxSteps = 2 }))
        {
            await SendAndCompleteAsync(sender, receiver, "trunc-steps-1");
            truncatedBySteps = scope.Stop();
        }

        Assert.False(truncatedBySteps.IsComplete);
        Assert.True(truncatedBySteps.IsTruncated);
        Assert.Contains(truncatedBySteps.IncompleteReasons, r => r.Contains("MaxSteps", StringComparison.Ordinal));
        Assert.False(completeSingle.CompareTo(truncatedBySteps).IsMatch);

        // 3. Truncated by MaxStepsPerFlow.
        MessageFlowBaseline truncatedPerFlow;
        using (MessageFlowRecordingScope scope = host.StartFlowRecording(new MessageFlowRecordingOptions { MaxStepsPerFlow = 2 }))
        {
            await SendAndCompleteAsync(sender, receiver, "trunc-per-flow-1");
            truncatedPerFlow = scope.Stop();
        }

        Assert.False(truncatedPerFlow.IsComplete);
        Assert.True(truncatedPerFlow.IsTruncated);
        Assert.Contains(truncatedPerFlow.IncompleteReasons, r => r.Contains("MaxStepsPerFlow", StringComparison.Ordinal));
        Assert.False(completeSingle.CompareTo(truncatedPerFlow).IsMatch);

        // 4. Snapshot taken while scope is still active (Stop() not called yet).
        MessageFlowBaseline activeSnapshot;
        using (MessageFlowRecordingScope scope = host.StartFlowRecording())
        {
            await SendAndCompleteAsync(sender, receiver, "active-snap-1");
            Assert.True(scope.IsActive);
            activeSnapshot = scope.Snapshot();
            Assert.False(activeSnapshot.IsComplete);
            Assert.False(completeSingle.CompareTo(activeSnapshot).IsMatch);
            _ = scope.Stop();
        }

        // 5. Scope disposed without calling Stop().
        MessageFlowRecordingScope disposedEarly = host.StartFlowRecording();
        await SendAndCompleteAsync(sender, receiver, "disposed-early-1");
        disposedEarly.Dispose();
        MessageFlowBaseline disposedBaseline = disposedEarly.Snapshot();
        Assert.False(disposedBaseline.IsComplete);
        Assert.False(completeSingle.CompareTo(disposedBaseline).IsMatch);

        // 6. Broker Snapshot/Restore called mid-recording keeps recordings separate from broker snapshots
        //    and marks the active recording incomplete.
        await host.SnapshotAsync("clean-state");
        MessageFlowBaseline restoredMidRecording;
        using (MessageFlowRecordingScope scope = host.StartFlowRecording())
        {
            await sender.SendMessageAsync(new ServiceBusMessage("before-restore") { MessageId = "restore-1" });
            await host.RestoreAsync("clean-state");
            restoredMidRecording = scope.Stop();
        }

        Assert.False(restoredMidRecording.IsComplete);
        Assert.Contains(restoredMidRecording.IncompleteReasons, r => r.Contains("restored", StringComparison.OrdinalIgnoreCase));
        Assert.False(completeSingle.CompareTo(restoredMidRecording).IsMatch);

        // 7. Imported incomplete JSON baseline never passes comparison (even against a complete actual run).
        var reloadedIncomplete = MessageFlowBaseline.FromJson(truncatedByFlows.ToJson());
        Assert.False(reloadedIncomplete.IsComplete);
        Assert.False(reloadedIncomplete.CompareTo(completeSingle).IsMatch);
        Assert.Throws<MessageFlowComparisonException>(() => reloadedIncomplete.AssertMatches(completeSingle));

        // 8. Host disposed before Stop() marks active scope incomplete.
        MessageFlowRecordingScope hostDisposedScope;
        await using (var transientHost = await ServiceBusLiteHost.StartAsync())
        {
            await transientHost.Administration.CreateQueueAsync("temp");
            hostDisposedScope = transientHost.StartFlowRecording();
        }

        MessageFlowBaseline hostDisposedBaseline = hostDisposedScope.Stop();
        Assert.False(hostDisposedBaseline.IsComplete);
        Assert.Contains(hostDisposedBaseline.IncompleteReasons, r => r.Contains("disposed", StringComparison.OrdinalIgnoreCase));
        Assert.False(completeSingle.CompareTo(hostDisposedBaseline).IsMatch);
    }

    [Fact]
    public async Task ScopedRecording_IsolatesWindowsIgnoresLockRenewalAndHandlesDeadLetterForwarding()
    {
        var start = new DateTimeOffset(2026, 4, 1, 10, 0, 0, TimeSpan.Zero);
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = start);
        await host.Administration.CreateQueueAsync("audit");
        await host.Administration.CreateQueueAsync(new CreateQueueOptions("work")
        {
            DeadLetteringOnMessageExpiration = true,
            ForwardDeadLetteredMessagesTo = "audit"
        });
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("work");
        await using var receiver = client.CreateReceiver("work");
        await using var auditReceiver = client.CreateReceiver("audit");

        // Warmup message before any scope starts must be excluded.
        await SendAndCompleteAsync(sender, receiver, "warmup-before");

        // Scope 1: normal receive + complete (no lock renewal).
        MessageFlowBaseline withoutRenewal;
        using (MessageFlowRecordingScope scope1 = host.StartFlowRecording())
        {
            await SendAndCompleteAsync(sender, receiver, "scoped-1", subject: "JobRun");
            withoutRenewal = scope1.Stop();
        }

        // Message between scopes must not leak into either scope.
        await SendAndCompleteAsync(sender, receiver, "between-scopes");

        // Scope 2: receive + explicit RenewMessageLockAsync + complete -> must still match Scope 1.
        MessageFlowBaseline withRenewal;
        using (MessageFlowRecordingScope scope2 = host.StartFlowRecording())
        {
            await sender.SendMessageAsync(new ServiceBusMessage("body")
            {
                MessageId = "scoped-2",
                Subject = "JobRun"
            });
            ServiceBusReceivedMessage msg = await receiver.ReceiveMessageAsync(Wait)
                ?? throw new TimeoutException("Expected message.");
            await receiver.RenewMessageLockAsync(msg);
            await receiver.CompleteMessageAsync(msg);
            withRenewal = scope2.Stop();
        }

        Assert.Equal(1, withoutRenewal.FlowCount);
        Assert.Equal(1, withRenewal.FlowCount);
        withoutRenewal.AssertMatches(withRenewal);

        // Scope 3: TTL expiry -> dead-letter forwarded to audit queue, consumed from audit.
        MessageFlowBaseline ttlForwardedRun1;
        using (MessageFlowRecordingScope scope3 = host.StartFlowRecording())
        {
            await sender.SendMessageAsync(new ServiceBusMessage("expiring")
            {
                MessageId = "ttl-1",
                Subject = "ExpiringJob",
                TimeToLive = TimeSpan.FromSeconds(10)
            });
            var auditWait = host.WaitForMessageAsync("audit", m => m.MessageId == "ttl-1", Wait);
            host.AdvanceTime(TimeSpan.FromSeconds(30));
            _ = await auditWait;
            ServiceBusReceivedMessage audited = await auditReceiver.ReceiveMessageAsync(Wait)
                ?? throw new TimeoutException("Expected audited message.");
            await auditReceiver.CompleteMessageAsync(audited);
            ttlForwardedRun1 = scope3.Stop();
        }

        MessageFlowPathOutcome ttlEntry = Assert.Single(ttlForwardedRun1.Entries);
        Assert.Equal("ExpiringJob", ttlEntry.Path.Subject);
        Assert.Contains(ttlEntry.Path.Hops, hop =>
            hop.Kind == MessageFlowHopKind.DeadLetterForwarded &&
            hop.SourceEntity == "work" &&
            hop.TargetEntity == "audit" &&
            hop.Reason == "MessageTimeToLiveExpired");
        Assert.Equal(MessageFlowOutcomeKind.Completed, ttlEntry.Outcome.Kind);
        Assert.Equal("audit", ttlEntry.Outcome.Entity);

        // Disabled flow tracing rejects StartFlowRecording cleanly.
        await using var disabled = await ServiceBusLiteHost.StartAsync(o => o.EnableFlowTracing = false);
        Assert.Throws<InvalidOperationException>(() => disabled.StartFlowRecording());
    }

    [Fact]
    public async Task BaselineValidationAndOptions_RejectInvalidInputs()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            host.StartFlowRecording(new MessageFlowRecordingOptions { MaxFlows = 0 }));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            host.StartFlowRecording(new MessageFlowRecordingOptions { MaxSteps = -1 }));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            host.StartFlowRecording(new MessageFlowRecordingOptions { MaxStepsPerFlow = 0 }));

        // Malformed JSON
        Assert.Throws<InvalidDataException>(() => MessageFlowBaseline.FromJson("{not-json"));

        // Unsupported schema version
        Assert.Throws<InvalidDataException>(() => MessageFlowBaseline.FromJson("""
            {
              "schemaVersion": 99,
              "complete": true,
              "truncated": false,
              "payloadsIncluded": false,
              "flowCount": 0,
              "stepCount": 0,
              "droppedFlowCount": 0,
              "droppedStepCount": 0,
              "incompleteReasons": [],
              "entries": []
            }
            """));

        // Payloads included is rejected in v1
        Assert.Throws<InvalidDataException>(() => MessageFlowBaseline.FromJson("""
            {
              "schemaVersion": 1,
              "complete": true,
              "truncated": false,
              "payloadsIncluded": true,
              "flowCount": 0,
              "stepCount": 0,
              "droppedFlowCount": 0,
              "droppedStepCount": 0,
              "incompleteReasons": [],
              "entries": []
            }
            """));

        // Contradictory complete=true with truncated=true
        Assert.Throws<InvalidDataException>(() => MessageFlowBaseline.FromJson("""
            {
              "schemaVersion": 1,
              "complete": true,
              "truncated": true,
              "payloadsIncluded": false,
              "flowCount": 0,
              "stepCount": 0,
              "droppedFlowCount": 1,
              "droppedStepCount": 2,
              "incompleteReasons": ["truncated"],
              "entries": []
            }
            """));

        // Oversized baseline JSON rejected on read
        string oversized = new(' ', MessageFlowBaseline.MaxJsonBytes + 16);
        Assert.Throws<InvalidDataException>(() => MessageFlowBaseline.FromJson(oversized));
        using var oversizedStream = new MemoryStream(Encoding.UTF8.GetBytes(oversized));
        Assert.Throws<InvalidDataException>(() => MessageFlowBaseline.ReadFrom(oversizedStream));
    }

    private static async Task<MessageFlowBaseline> RunParcelAcceptedScenarioAsync(
        DateTimeOffset initialTime,
        string messageId,
        string correlationId,
        bool includeTrackingRule,
        bool consumeSortingFirst,
        bool deadLetterTracking,
        string deadLetterReason = "TrackingFailed",
        bool includeExtraBillingSubscription = false)
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = initialTime);
        await host.Administration.CreateQueueAsync("tracking-work");
        await host.Administration.CreateQueueAsync("sorting-work");
        await host.Administration.CreateTopicAsync("parcels");

        await host.Administration.CreateSubscriptionAsync(new CreateSubscriptionOptions("parcels", "tracking")
        {
            ForwardTo = "tracking-work"
        });
        await host.Administration.DeleteRuleAsync("parcels", "tracking", "$Default");
        if (includeTrackingRule)
        {
            await host.Administration.CreateRuleAsync("parcels", "tracking", new CreateRuleOptions(
                "track-accepted",
                new CorrelationRuleFilter { Subject = "ParcelAccepted" }));
        }
        else
        {
            await host.Administration.CreateRuleAsync("parcels", "tracking", new CreateRuleOptions(
                "track-other-only",
                new CorrelationRuleFilter { Subject = "ParcelDispatched" }));
        }

        await host.Administration.CreateSubscriptionAsync(new CreateSubscriptionOptions("parcels", "sorting")
        {
            ForwardTo = "sorting-work"
        });
        await host.Administration.DeleteRuleAsync("parcels", "sorting", "$Default");
        await host.Administration.CreateRuleAsync("parcels", "sorting", new CreateRuleOptions(
            "sort-accepted",
            new CorrelationRuleFilter { Subject = "ParcelAccepted" }));

        if (includeExtraBillingSubscription)
        {
            await host.Administration.CreateSubscriptionAsync("parcels", "billing");
        }

        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("parcels");
        await using var trackingReceiver = client.CreateReceiver("tracking-work");
        await using var sortingReceiver = client.CreateReceiver("sorting-work");

        using MessageFlowRecordingScope recording = host.StartFlowRecording();
        await sender.SendMessageAsync(new ServiceBusMessage("SENSITIVE_PARCEL_BODY")
        {
            MessageId = messageId,
            CorrelationId = correlationId,
            Subject = "ParcelAccepted",
            ApplicationProperties =
            {
                ["CustomerRef"] = "SECRET_CUSTOMER_REF"
            }
        });

        async Task ProcessTrackingAsync()
        {
            if (!includeTrackingRule)
            {
                return;
            }

            ServiceBusReceivedMessage msg = await trackingReceiver.ReceiveMessageAsync(Wait)
                ?? throw new TimeoutException("Expected tracking copy.");
            if (deadLetterTracking)
            {
                await trackingReceiver.DeadLetterMessageAsync(msg, deadLetterReason, $"Failed {messageId}");
            }
            else
            {
                await trackingReceiver.CompleteMessageAsync(msg);
            }
        }

        async Task ProcessSortingAsync()
        {
            ServiceBusReceivedMessage msg = await sortingReceiver.ReceiveMessageAsync(Wait)
                ?? throw new TimeoutException("Expected sorting copy.");
            await sortingReceiver.CompleteMessageAsync(msg);
        }

        if (consumeSortingFirst)
        {
            await ProcessSortingAsync();
            host.AdvanceTime(TimeSpan.FromSeconds(1));
            await ProcessTrackingAsync();
        }
        else
        {
            await ProcessTrackingAsync();
            host.AdvanceTime(TimeSpan.FromSeconds(2));
            await ProcessSortingAsync();
        }

        if (includeExtraBillingSubscription)
        {
            await using var billingReceiver = client.CreateReceiver("parcels", "billing");
            ServiceBusReceivedMessage billingMsg = await billingReceiver.ReceiveMessageAsync(Wait)
                ?? throw new TimeoutException("Expected billing copy.");
            await billingReceiver.CompleteMessageAsync(billingMsg);
        }

        return recording.Stop();
    }

    private static async Task SendAndCompleteAsync(
        ServiceBusSender sender,
        ServiceBusReceiver receiver,
        string messageId,
        string? subject = null)
    {
        var message = new ServiceBusMessage($"payload-{messageId.ToString(CultureInfo.InvariantCulture)}")
        {
            MessageId = messageId,
            Subject = subject
        };
        await sender.SendMessageAsync(message);
        ServiceBusReceivedMessage received = await receiver.ReceiveMessageAsync(Wait)
            ?? throw new TimeoutException($"Expected message '{messageId}'.");
        await receiver.CompleteMessageAsync(received);
    }
}

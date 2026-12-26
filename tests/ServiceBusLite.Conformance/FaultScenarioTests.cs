using System.Diagnostics;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Management;
using ServiceBusLite.Testing;
using Xunit;
using static ServiceBusLite.Management.FaultOperation;
using static ServiceBusLite.Management.FaultType;

namespace ServiceBusLite.Conformance;

public sealed class FaultScenarioTests
{
    private static readonly FaultScenario RejectFirstTwoSendsThenAllowRetry = FaultScenario
        .Create("reject-first-two-sends-then-allow-retry")
        .InjectFault(Send, ServerBusy, count: 2, stepName: "reject-initial-sends")
        .Allow(Send, count: 1, stepName: "allow-retry");

    private static ServiceBusClientOptions FastClient => new()
    {
        RetryOptions = new ServiceBusRetryOptions
        {
            MaxRetries = 0,
            TryTimeout = TimeSpan.FromSeconds(10),
        }
    };

    private static async Task SendWithImmediateRetryAsync(
        ServiceBusClient client,
        string entityPath,
        ServiceBusMessage message,
        CancellationToken cancellationToken = default)
    {
        for (int attempt = 0; attempt < 6; attempt++)
        {
            await using ServiceBusSender sender = client.CreateSender(entityPath);
            try
            {
                await sender.SendMessageAsync(message, cancellationToken);
                return;
            }
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.ServiceBusy && attempt < 5)
            {
            }
        }
    }

    [Fact]
    public async Task Reject_first_two_sends_to_labels_then_allow_retry_reports_triggered_steps_and_cleans_up()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("labels");
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("labels");

        FaultScenarioReport report = await host.RunFaultScenarioAsync(
            RejectFirstTwoSendsThenAllowRetry,
            "labels",
            async ct => await sender.SendMessageAsync(new ServiceBusMessage("label-payload") { MessageId = "lbl-1" }, ct),
            allowUnexpectedOperations: false);

        Assert.Equal("reject-first-two-sends-then-allow-retry", report.ScenarioName);
        Assert.Equal("labels", report.TargetEntity);
        Assert.False(report.IsActive);
        Assert.False(report.IsCancelled);
        Assert.True(report.IsCompleted);
        Assert.False(report.HasUnconsumedSteps);
        Assert.False(report.HasUnexpectedOperations);
        Assert.Empty(report.RemainingExpectations);
        Assert.Empty(report.UnexpectedOperations);

        Assert.Equal(3, report.TriggeredSteps.Count);
        Assert.Equal(0, report.TriggeredSteps[0].StepIndex);
        Assert.Equal(1, report.TriggeredSteps[0].Occurrence);
        Assert.Equal(Send, report.TriggeredSteps[0].Operation);
        Assert.Equal(ServerBusy, report.TriggeredSteps[0].InjectedFault);
        Assert.True(report.TriggeredSteps[0].WasFaultInjected);
        Assert.False(string.IsNullOrEmpty(report.TriggeredSteps[0].RuleId));

        Assert.Equal(0, report.TriggeredSteps[1].StepIndex);
        Assert.Equal(2, report.TriggeredSteps[1].Occurrence);
        Assert.Equal(ServerBusy, report.TriggeredSteps[1].InjectedFault);
        Assert.Equal(report.TriggeredSteps[0].RuleId, report.TriggeredSteps[1].RuleId);

        Assert.Equal(1, report.TriggeredSteps[2].StepIndex);
        Assert.Equal(1, report.TriggeredSteps[2].Occurrence);
        Assert.Equal(Send, report.TriggeredSteps[2].Operation);
        Assert.Null(report.TriggeredSteps[2].InjectedFault);
        Assert.False(report.TriggeredSteps[2].WasFaultInjected);
        Assert.Null(report.TriggeredSteps[2].RuleId);

        // Rules installed by the scenario are cleaned up after completion.
        Assert.Empty(host.GetFaultRules());

        // Exactly one message landed in 'labels' without duplicates.
        InspectedMessage stored = Assert.Single(await host.GetMessagesAsync("labels"));
        Assert.Equal("lbl-1", stored.MessageId);
        Assert.Equal("label-payload", stored.Body.ToString());
    }

    [Fact]
    public async Task Teardown_check_fails_on_unconsumed_steps_and_reports_fired_faults()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("labels");
        await using var client = host.CreateClient(FastClient);
        await using var sender = client.CreateSender("labels");

        FaultScenarioException failure = await Assert.ThrowsAsync<FaultScenarioException>(() =>
            host.RunFaultScenarioAsync(RejectFirstTwoSendsThenAllowRetry, "labels", async ct =>
            {
                ServiceBusException sendError = await Assert.ThrowsAsync<ServiceBusException>(() =>
                    sender.SendMessageAsync(new ServiceBusMessage("only-one-attempt"), ct));
                Assert.Equal(ServiceBusFailureReason.ServiceBusy, sendError.Reason);
            }));

        FaultScenarioReport report = failure.Report;
        Assert.True(report.HasUnconsumedSteps);
        Assert.False(report.IsCompleted);
        Assert.Empty(report.UnexpectedOperations);

        FaultScenarioTriggeredStep fired = Assert.Single(report.TriggeredSteps);
        Assert.Equal(0, fired.StepIndex);
        Assert.Equal(1, fired.Occurrence);
        Assert.Equal(ServerBusy, fired.InjectedFault);
        Assert.False(string.IsNullOrEmpty(fired.RuleId));

        Assert.Equal(2, report.RemainingExpectations.Count);
        Assert.Equal(0, report.RemainingExpectations[0].StepIndex);
        Assert.Equal(1, report.RemainingExpectations[0].TriggeredCount);
        Assert.Equal(1, report.RemainingExpectations[0].RemainingCount);
        Assert.Equal(1, report.RemainingExpectations[1].StepIndex);
        Assert.Equal(0, report.RemainingExpectations[1].TriggeredCount);
        Assert.Equal(1, report.RemainingExpectations[1].RemainingCount);

        Assert.Contains("reject-first-two-sends-then-allow-retry", failure.Message, StringComparison.Ordinal);
        Assert.Contains("labels", failure.Message, StringComparison.Ordinal);
        Assert.Contains("server_busy", failure.Message, StringComparison.Ordinal);
        Assert.Contains("Triggered steps (1)", failure.Message, StringComparison.Ordinal);
        Assert.Contains("Remaining expectations (2)", failure.Message, StringComparison.Ordinal);
        Assert.Contains("Unexpected operations (0)", failure.Message, StringComparison.Ordinal);
        Assert.Empty(host.GetFaultRules());

        // verifyOnDispose: true also enforces the teardown check on Dispose while still cleaning up rules.
        FaultScenarioException disposeFailure = Assert.Throws<FaultScenarioException>(() =>
        {
            using FaultScenarioRun run = host.StartFaultScenario(
                RejectFirstTwoSendsThenAllowRetry,
                "labels",
                verifyOnDispose: true);
        });
        Assert.Equal(2, disposeFailure.Report.RemainingExpectations.Count);
        Assert.Empty(host.GetFaultRules());
    }

    [Fact]
    public async Task Unexpected_operations_are_reported_for_step_mismatch_and_after_completion()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("labels");
        await using var client = host.CreateClient(FastClient);

        // 1. Out-of-order Receive while scenario expects Send.
        using (FaultScenarioRun run = host.StartFaultScenario(RejectFirstTwoSendsThenAllowRetry, "labels"))
        {
            await using ServiceBusReceiver receiver = client.CreateReceiver("labels");
            Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(150)));
            FaultScenarioReport mismatchReport = run.GetReport();
            Assert.Empty(mismatchReport.TriggeredSteps);
            Assert.True(mismatchReport.HasUnexpectedOperations);
            Assert.Contains(mismatchReport.UnexpectedOperations, item =>
                item.Operation == Receive &&
                item.Reason == FaultScenarioUnexpectedReason.StepMismatch &&
                item.ExpectedStepIndex == 0);
            Assert.Contains("Unexpected operations", mismatchReport.FormatReport(), StringComparison.Ordinal);
        }

        Assert.Empty(host.GetFaultRules());

        // 2. Extra Send after all scenario expectations were already consumed.
        using (FaultScenarioRun run = host.StartFaultScenario(RejectFirstTwoSendsThenAllowRetry, "labels"))
        {
            await SendWithImmediateRetryAsync(client, "labels", new ServiceBusMessage("expected-message"));
            Assert.True(run.IsCompleted);

            await SendWithImmediateRetryAsync(client, "labels", new ServiceBusMessage("extra-message"));

            // Default teardown check focuses on unconsumed steps, while strict check fails on unexpected operations.
            FaultScenarioReport lenient = run.AssertCompleted(allowUnexpectedOperations: true);
            FaultScenarioUnexpectedOperation extra = Assert.Single(lenient.UnexpectedOperations);
            Assert.Equal(Send, extra.Operation);
            Assert.Equal(FaultScenarioUnexpectedReason.AfterCompletion, extra.Reason);
            Assert.Null(extra.ExpectedStepIndex);

            FaultScenarioException strict = Assert.Throws<FaultScenarioException>(() =>
                run.AssertCompleted(allowUnexpectedOperations: false));
            Assert.Contains("AfterCompletion", strict.Message, StringComparison.Ordinal);
            Assert.Contains("send", strict.Message, StringComparison.Ordinal);
        }

        Assert.Empty(host.GetFaultRules());
    }

    [Fact]
    public async Task Reproducible_replay_produces_identical_sequences_on_same_host_and_seeded_hosts()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("labels");
        await using var client = host.CreateClient(FastClient);

        FaultScenarioReport firstRun = await host.RunFaultScenarioAsync(
            RejectFirstTwoSendsThenAllowRetry,
            "labels",
            ct => SendWithImmediateRetryAsync(client, "labels", new ServiceBusMessage("replay-1") { MessageId = "r1" }, ct),
            allowUnexpectedOperations: false);

        FaultScenarioReport secondRun = await host.RunFaultScenarioAsync(
            RejectFirstTwoSendsThenAllowRetry,
            "labels",
            ct => SendWithImmediateRetryAsync(client, "labels", new ServiceBusMessage("replay-2") { MessageId = "r2" }, ct),
            allowUnexpectedOperations: false);

        Assert.Equal(
            firstRun.TriggeredSteps.Select(step => (step.StepIndex, step.Occurrence, step.Operation, step.InjectedFault)),
            secondRun.TriggeredSteps.Select(step => (step.StepIndex, step.Occurrence, step.Operation, step.InjectedFault)));
        Assert.NotEqual(firstRun.TriggeredSteps[0].RuleId, secondRun.TriggeredSteps[0].RuleId);
        Assert.Empty(host.GetFaultRules());

        // Probabilistic scenario replays identically across two hosts with the same FaultInjectionSeed.
        FaultScenario seededScenario = FaultScenario
            .Create("seeded-probabilistic-sends")
            .InjectFault(Send, ServerBusy, count: 3, probability: 0.5);

        (bool[] Outcomes, FaultScenarioReport Report) firstSeeded = await RunSeededReplayAsync(seededScenario, seed: 77);
        (bool[] Outcomes, FaultScenarioReport Report) secondSeeded = await RunSeededReplayAsync(seededScenario, seed: 77);

        Assert.Equal(firstSeeded.Outcomes, secondSeeded.Outcomes);
        Assert.Equal(3, firstSeeded.Report.TriggeredSteps.Count);
        Assert.Equal(
            firstSeeded.Report.TriggeredSteps.Select(step => (step.StepIndex, step.Occurrence, step.Operation, step.InjectedFault)),
            secondSeeded.Report.TriggeredSteps.Select(step => (step.StepIndex, step.Occurrence, step.Operation, step.InjectedFault)));
    }

    [Fact]
    public async Task Scenario_is_isolated_from_another_queue_and_supports_concurrent_distinct_entities()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("labels");
        await host.Administration.CreateQueueAsync("other");
        await host.Administration.CreateQueueAsync("audit");
        await using var fastClient = host.CreateClient(FastClient);
        await using var otherSender = fastClient.CreateSender("other");
        await using var otherReceiver = fastClient.CreateReceiver("other");

        using FaultScenarioRun labelsRun = host.StartFaultScenario(RejectFirstTwoSendsThenAllowRetry, "labels");

        // Overlapping scenario on the same entity (case-insensitive) is rejected while active.
        Assert.Throws<InvalidOperationException>(() =>
            host.StartFaultScenario(RejectFirstTwoSendsThenAllowRetry, "LABELS"));

        // Operations on 'other' succeed with MaxRetries=0 and never affect 'labels'.
        await otherSender.SendMessageAsync(new ServiceBusMessage("other-msg") { MessageId = "other-1" });
        ServiceBusReceivedMessage? otherReceived = await otherReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(otherReceived);
        await otherReceiver.CompleteMessageAsync(otherReceived);

        FaultScenarioReport midReport = labelsRun.GetReport();
        Assert.Empty(midReport.TriggeredSteps);
        Assert.Empty(midReport.UnexpectedOperations);

        // Concurrent scenario on a distinct queue ('audit') runs independently.
        FaultScenario auditScenario = FaultScenario
            .Create("audit-single-busy")
            .InjectFault(Send, ServerBusy, count: 1)
            .Allow(Send, count: 1);

        using (FaultScenarioRun auditRun = host.StartFaultScenario(auditScenario, "audit"))
        {
            await SendWithImmediateRetryAsync(fastClient, "audit", new ServiceBusMessage("audit-msg"));
            FaultScenarioReport auditReport = auditRun.AssertCompleted(allowUnexpectedOperations: false);
            Assert.Equal(2, auditReport.TriggeredSteps.Count);
            Assert.All(auditReport.TriggeredSteps, step =>
                Assert.Equal("audit", step.EntityPath, StringComparer.OrdinalIgnoreCase));
        }

        // 'labels' scenario is untouched until 'labels' receives traffic.
        Assert.Empty(labelsRun.GetReport().TriggeredSteps);
        await SendWithImmediateRetryAsync(fastClient, "labels", new ServiceBusMessage("labels-msg"));
        FaultScenarioReport labelsReport = labelsRun.AssertCompleted(allowUnexpectedOperations: false);
        Assert.Equal(3, labelsReport.TriggeredSteps.Count);
        Assert.All(labelsReport.TriggeredSteps, step =>
            Assert.Equal("labels", step.EntityPath, StringComparer.OrdinalIgnoreCase));

        labelsRun.Dispose();
        Assert.Empty(host.GetFaultRules());
    }

    [Fact]
    public async Task Cleanup_after_cancelled_test_removes_rules_and_preserves_cancellation()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        await host.Administration.CreateQueueAsync("labels");
        await using var fastClient = host.CreateClient(FastClient);
        await using var sender = fastClient.CreateSender("labels");

        // 1. Cancelled test mid-scenario propagates OperationCanceledException and cleans up rules.
        using (var cts = new CancellationTokenSource())
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                host.RunFaultScenarioAsync(RejectFirstTwoSendsThenAllowRetry, "labels", async ct =>
                {
                    ServiceBusException firstFailure = await Assert.ThrowsAsync<ServiceBusException>(() =>
                        sender.SendMessageAsync(new ServiceBusMessage("before-cancel"), ct));
                    Assert.Equal(ServiceBusFailureReason.ServiceBusy, firstFailure.Reason);
                    cts.Cancel();
                    ct.ThrowIfCancellationRequested();
                }, cancellationToken: cts.Token));
        }

        Assert.Empty(host.GetFaultRules());
        // Host is completely clean: next send succeeds without retries.
        await sender.SendMessageAsync(new ServiceBusMessage("after-cancel-1") { MessageId = "clean-1" });

        // 2. verifyOnDispose: true does not mask cancellation when token cancels.
        using (var cts = new CancellationTokenSource())
        {
            FaultScenarioRun cancelledRun = host.StartFaultScenario(
                RejectFirstTwoSendsThenAllowRetry,
                "labels",
                verifyOnDispose: true,
                cancellationToken: cts.Token);
            using (cancelledRun)
            {
                Assert.NotEmpty(host.GetFaultRules());
                cts.Cancel();
                Assert.True(cancelledRun.IsCancelled);
                Assert.False(cancelledRun.IsActive);
                Assert.Empty(host.GetFaultRules());
            }

            FaultScenarioReport cancelledReport = cancelledRun.GetReport();
            Assert.True(cancelledReport.IsCancelled);
            Assert.False(cancelledReport.IsActive);
            Assert.Contains("was cancelled", cancelledReport.FormatReport(), StringComparison.Ordinal);
        }

        // 3. Cancellation during an in-flight latency fault removes scenario rules and leaves host responsive.
        FaultScenario slowScenario = FaultScenario
            .Create("slow-send-cancelled")
            .Delay(Send, delayMilliseconds: 30_000, count: 1)
            .Allow(Send, count: 1);

        var latencyClient = host.CreateClient(FastClient);
        var latencySender = latencyClient.CreateSender("labels");
        using (var cts = new CancellationTokenSource())
        {
            using FaultScenarioRun slowRun = host.StartFaultScenario(slowScenario, "labels", cancellationToken: cts.Token);
            var stopwatch = Stopwatch.StartNew();
            Task pendingSend = latencySender.SendMessageAsync(new ServiceBusMessage("delayed-cancel"));

            while (slowRun.GetReport().TriggeredSteps.Count == 0 && stopwatch.Elapsed < TimeSpan.FromSeconds(5))
            {
                await Task.Delay(10);
            }

            Assert.Single(slowRun.GetReport().TriggeredSteps);
            cts.Cancel();
            Assert.Empty(host.GetFaultRules());

            await latencyClient.DisposeAsync();
            await Assert.ThrowsAnyAsync<Exception>(() => pendingSend).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(10), $"Elapsed: {stopwatch.Elapsed}");
            await latencySender.DisposeAsync();
        }

        Assert.Empty(host.GetFaultRules());
        var followUpWatch = Stopwatch.StartNew();
        await sender.SendMessageAsync(new ServiceBusMessage("after-latency-cancel") { MessageId = "clean-2" });
        followUpWatch.Stop();
        Assert.True(followUpWatch.Elapsed < TimeSpan.FromSeconds(5), $"Elapsed: {followUpWatch.Elapsed}");
    }

    [Fact]
    public async Task Interleaved_steps_from_rules_manual_time_and_subscriptions_work_deterministically()
    {
        var start = new DateTimeOffset(2030, 5, 1, 12, 0, 0, TimeSpan.Zero);
        await using var host = await ServiceBusLiteHost.StartAsync(o =>
        {
            o.InitialTime = start;
            o.EnableFaultInjection = true;
        });
        await host.Administration.CreateQueueAsync("labels");
        await host.Administration.CreateTopicAsync("events");
        await host.Administration.CreateSubscriptionAsync("events", "west");
        await using var client = host.CreateClient(new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions
            {
                MaxRetries = 4,
                Delay = TimeSpan.FromMilliseconds(25),
                MaxDelay = TimeSpan.FromMilliseconds(100),
                TryTimeout = TimeSpan.FromSeconds(10),
            }
        });
        await using var sender = client.CreateSender("labels");

        // Interleaved: Allow -> ServerBusy -> Allow -> DetachLink -> Allow
        FaultScenario interleaved = FaultScenario
            .Create("interleaved-allow-and-faults")
            .Allow(Send, count: 1)
            .InjectFault(Send, ServerBusy, count: 1)
            .Allow(Send, count: 1)
            .InjectFault(Send, DetachLink, count: 1)
            .Allow(Send, count: 1);

        FaultScenarioReport interleavedReport = await host.RunFaultScenarioAsync(
            interleaved,
            "labels",
            async ct =>
            {
                await sender.SendMessageAsync(new ServiceBusMessage("m1"), ct);
                await sender.SendMessageAsync(new ServiceBusMessage("m2"), ct);
                await sender.SendMessageAsync(new ServiceBusMessage("m3"), ct);
            },
            allowUnexpectedOperations: false);

        Assert.Equal(5, interleavedReport.TriggeredSteps.Count);
        Assert.Null(interleavedReport.TriggeredSteps[0].InjectedFault);
        Assert.Equal(ServerBusy, interleavedReport.TriggeredSteps[1].InjectedFault);
        Assert.Null(interleavedReport.TriggeredSteps[2].InjectedFault);
        Assert.Equal(DetachLink, interleavedReport.TriggeredSteps[3].InjectedFault);
        Assert.Null(interleavedReport.TriggeredSteps[4].InjectedFault);

        // FromRules builds reusable sequences from existing SaveFaultRule records, including manual time windows.
        FaultScenario windowed = FaultScenario.FromRules("windowed-rule", [
            new SaveFaultRule(
                Id: "windowed-busy",
                Operation: Send,
                Type: ServerBusy,
                MaxTriggers: 1,
                ActiveFromUtc: start.AddMinutes(1),
                ActiveUntilUtc: start.AddMinutes(2))
        ]).Allow(Send, count: 1);

        Assert.Equal("windowed-busy", windowed.Steps[0].Name);

        await using var fastClient = host.CreateClient(FastClient);
        await using var fastSender = fastClient.CreateSender("labels");
        FaultScenarioReport windowReport = await host.RunFaultScenarioAsync(
            windowed,
            "labels",
            async ct =>
            {
                // Before active window: skipped without marking as unexpected.
                await fastSender.SendMessageAsync(new ServiceBusMessage("before-window"), ct);
                host.AdvanceTime(TimeSpan.FromMinutes(1));
                ServiceBusException busy = await Assert.ThrowsAsync<ServiceBusException>(() =>
                    fastSender.SendMessageAsync(new ServiceBusMessage("inside-window"), ct));
                Assert.Equal(ServiceBusFailureReason.ServiceBusy, busy.Reason);
                // Retry immediately after 1 trigger is allowed by Step 2.
                await fastSender.SendMessageAsync(new ServiceBusMessage("retry-after-window-fault"), ct);
            },
            allowUnexpectedOperations: false);

        Assert.Equal(2, windowReport.TriggeredSteps.Count);
        Assert.Equal(ServerBusy, windowReport.TriggeredSteps[0].InjectedFault);
        Assert.Null(windowReport.TriggeredSteps[1].InjectedFault);
        Assert.Empty(windowReport.UnexpectedOperations);

        // Subscription scoping overload targets topic/Subscriptions/subscription.
        await using var topicSender = fastClient.CreateSender("events");
        await topicSender.SendMessageAsync(new ServiceBusMessage("sub-msg"));
        FaultScenario subScenario = FaultScenario
            .Create("sub-receive-busy")
            .InjectFault(Receive, ServerBusy, count: 1);

        FaultScenarioReport subReport = await host.RunFaultScenarioAsync(
            subScenario,
            "events",
            "west",
            async ct =>
            {
                await using var subReceiver = client.CreateReceiver("events", "west");
                ServiceBusReceivedMessage? received = await subReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                Assert.NotNull(received);
                await subReceiver.CompleteMessageAsync(received, ct);
            });

        FaultScenarioTriggeredStep subStep = Assert.Single(subReport.TriggeredSteps);
        Assert.Equal(Receive, subStep.Operation);
        Assert.Equal(ServerBusy, subStep.InjectedFault);
        Assert.Equal("events/Subscriptions/west", subReport.TargetEntity);
        Assert.Empty(host.GetFaultRules());
    }

    [Fact]
    public async Task Explicit_opt_in_and_scenario_validation_are_enforced()
    {
        await using var disabledHost = await ServiceBusLiteHost.StartAsync();
        await disabledHost.Administration.CreateQueueAsync("labels");

        Assert.Throws<NotSupportedException>(() =>
            disabledHost.StartFaultScenario(RejectFirstTwoSendsThenAllowRetry, "labels"));
        await Assert.ThrowsAsync<NotSupportedException>(() =>
            disabledHost.RunFaultScenarioAsync(RejectFirstTwoSendsThenAllowRetry, "labels", _ => Task.CompletedTask));

        // Scenario builder validation.
        Assert.Throws<ArgumentException>(() => FaultScenario.Create(""));
        Assert.Throws<ArgumentException>(() => FaultScenario.Create("   "));
        Assert.Throws<ArgumentException>(() => FaultScenario.Create("bad\nname"));
        Assert.Throws<ArgumentException>(() => FaultScenario.FromRules("empty", []));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            FaultScenario.Create("zero").InjectFault(Send, ServerBusy, count: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            FaultScenario.Create("zero-allow").Allow(Send, count: 0));
        Assert.Throws<ArgumentException>(() =>
            FaultScenario.Create("zero-prob").InjectFault(Send, ServerBusy, probability: 0));
        Assert.Throws<ArgumentException>(() =>
            FaultScenario.Create("bad-lock").InjectFault(Send, MessageLockLost));
        Assert.Throws<ArgumentException>(() =>
            FaultScenario.Create("zero-delay").Delay(Send, delayMilliseconds: 0));
        Assert.Throws<ArgumentException>(() =>
            FaultScenario.Create("hardcoded-entity").AddRule(new SaveFaultRule(EntityPath: "labels", Operation: Send, Type: ServerBusy)));

        await using var enabledHost = await ServiceBusLiteHost.StartAsync(o => o.EnableFaultInjection = true);
        var emptyScenario = FaultScenario.Create("no-steps");
        Assert.Throws<InvalidOperationException>(() => enabledHost.StartFaultScenario(emptyScenario, "labels"));
    }

    private static async Task<(bool[] Outcomes, FaultScenarioReport Report)> RunSeededReplayAsync(
        FaultScenario scenario,
        int seed)
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o =>
        {
            o.EnableFaultInjection = true;
            o.FaultInjectionSeed = seed;
        });
        await host.Administration.CreateQueueAsync("labels");
        await using var client = host.CreateClient(FastClient);

        var outcomes = new List<bool>();
        FaultScenarioReport report = await host.RunFaultScenarioAsync(scenario, "labels", async ct =>
        {
            while (outcomes.Count < 30 && outcomes.Count(faulted => faulted) < 3)
            {
                await using ServiceBusSender sender = client.CreateSender("labels");
                try
                {
                    await sender.SendMessageAsync(new ServiceBusMessage("seeded-" + outcomes.Count), ct);
                    outcomes.Add(false);
                }
                catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.ServiceBusy)
                {
                    outcomes.Add(true);
                }
            }
        }, allowUnexpectedOperations: false);

        return ([.. outcomes], report);
    }
}

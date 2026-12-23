using Xunit;

namespace ServiceBusLite.Conformance.Differential;

[CollectionDefinition("differential-conformance", DisableParallelization = true)]
public sealed class DifferentialConformanceCollectionDefinition;

[Collection("differential-conformance")]
public sealed class QueueLifecycleLocalDifferentialTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Local")]
    [Trait("Scenario", "SessionProcessor")]
    public Task Session_processor_renews_and_completes(bool durable) =>
        RunAsync(durable, SessionProcessorScenario.ShortAsync);

    [LongLocalSessionFact]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Local")]
    [Trait("Scenario", "LongSessionProcessor")]
    public Task Session_processor_completes_after_five_minutes_on_both_stores() =>
        Task.WhenAll(RunLongAsync(false), RunLongAsync(true));

    private static async Task RunLongAsync(bool durable)
    {
        using var timeout = new CancellationTokenSource(SessionProcessorScenario.LongDelay + TimeSpan.FromSeconds(30));
        await using var target = await DifferentialTarget.StartLocalAsync(durable, timeout.Token);
        await SessionProcessorScenario.LongAsync(target, timeout.Token);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Local")]
    [Trait("Scenario", "LockExpiryRenewal")]
    public Task Lock_expiry_and_renewal_on_local_broker(bool durable) =>
        RunAsync(durable, DifferentialScenarios.LockExpiryAndRenewalAsync);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Local")]
    [Trait("Scenario", "DeferredRetrieval")]
    public Task Deferred_retrieval_on_local_broker(bool durable) =>
        RunAsync(durable, DifferentialScenarios.DeferredRetrievalAsync);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Local")]
    [Trait("Scenario", "DlqSettlement")]
    public Task Dead_letter_queue_settlement_on_local_broker(bool durable) =>
        RunAsync(durable, DifferentialScenarios.DeadLetterSettlementAsync);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Local")]
    [Trait("Scenario", "Ttl")]
    public Task Time_to_live_expiration_on_local_broker(bool durable) =>
        RunAsync(durable, DifferentialScenarios.TimeToLiveAsync);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Local")]
    [Trait("Scenario", "ScheduleCancellation")]
    public Task Schedule_cancellation_on_local_broker(bool durable) =>
        RunAsync(durable, DifferentialScenarios.ScheduleCancellationAsync);

    private static async Task RunAsync(
        bool durable,
        Func<DifferentialTarget, CancellationToken, Task> scenario)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var target = await DifferentialTarget.StartLocalAsync(durable, timeout.Token);
        await scenario(target, timeout.Token);
    }
}

[Collection("differential-conformance")]
public sealed class RoutingAndErrorsLocalDifferentialTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Local")]
    [Trait("Scenario", "Routing")]
    public Task Topic_routing_on_local_broker(bool durable) =>
        RunAsync(durable, DifferentialScenarios.TopicRoutingAsync);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Local")]
    [Trait("Scenario", "SubscriptionUpdates")]
    public Task Subscription_updates_on_local_broker(bool durable) =>
        RunAsync(durable, DifferentialScenarios.SubscriptionUpdatesAsync);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Local")]
    [Trait("Scenario", "ErrorTypes")]
    public Task Typed_errors_on_local_broker(bool durable) =>
        RunAsync(durable, DifferentialScenarios.ErrorTypesAsync);

    private static async Task RunAsync(
        bool durable,
        Func<DifferentialTarget, CancellationToken, Task> scenario)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var target = await DifferentialTarget.StartLocalAsync(durable, timeout.Token);
        await scenario(target, timeout.Token);
    }
}

using Xunit;
using Xunit.Sdk;

namespace ServiceBusLite.Conformance.Differential;

[CollectionDefinition("differential-conformance", DisableParallelization = true)]
public sealed class DifferentialConformanceCollectionDefinition;

[Collection("differential-conformance")]
public sealed class ReferenceDifferentialTests
{
    [ReferenceConformanceFact]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Reference")]
    [Trait("Scenario", "SessionProcessor")]
    public Task Session_processor_renews_and_completes_on_reference_target() =>
        ReferenceScenarioRunner.RunAsync("SessionProcessor", SessionProcessorScenario.ShortAsync);

    [ReferenceConformanceFact(longSession: true)]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Reference")]
    [Trait("Scenario", "LongSessionProcessor")]
    public Task Session_processor_completes_after_five_minutes_on_reference_target() =>
        ReferenceScenarioRunner.RunAsync("LongSessionProcessor", SessionProcessorScenario.LongAsync, longSession: true);

    [ReferenceConformanceFact]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Reference")]
    [Trait("Scenario", "LockExpiryRenewal")]
    public Task Lock_expiry_and_renewal_on_reference_target() =>
        ReferenceScenarioRunner.RunAsync("LockExpiryRenewal", DifferentialScenarios.LockExpiryAndRenewalAsync);

    [ReferenceConformanceFact]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Reference")]
    [Trait("Scenario", "DeferredRetrieval")]
    public Task Deferred_retrieval_on_reference_target() =>
        ReferenceScenarioRunner.RunAsync("DeferredRetrieval", DifferentialScenarios.DeferredRetrievalAsync);

    [ReferenceConformanceFact]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Reference")]
    [Trait("Scenario", "DlqSettlement")]
    public Task Dead_letter_queue_settlement_on_reference_target() =>
        ReferenceScenarioRunner.RunAsync("DlqSettlement", DifferentialScenarios.DeadLetterSettlementAsync);

    [ReferenceConformanceFact]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Reference")]
    [Trait("Scenario", "Ttl")]
    public Task Time_to_live_expiration_on_reference_target() =>
        ReferenceScenarioRunner.RunAsync("Ttl", DifferentialScenarios.TimeToLiveAsync);

    [ReferenceConformanceFact]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Reference")]
    [Trait("Scenario", "ScheduleCancellation")]
    public Task Schedule_cancellation_on_reference_target() =>
        ReferenceScenarioRunner.RunAsync("ScheduleCancellation", DifferentialScenarios.ScheduleCancellationAsync);

    [ReferenceConformanceFact]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Reference")]
    [Trait("Scenario", "Routing")]
    public Task Topic_routing_on_reference_target() =>
        ReferenceScenarioRunner.RunAsync("Routing", DifferentialScenarios.TopicRoutingAsync);

    [ReferenceConformanceFact(
        161,
        "Known Microsoft emulator issue #161: updating a populated subscription stops serving peeks and receives. Azure and local targets still run this scenario.")]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Reference")]
    [Trait("Scenario", "SubscriptionUpdates")]
    public Task Subscription_updates_on_reference_target() =>
        ReferenceScenarioRunner.RunAsync("SubscriptionUpdates", DifferentialScenarios.SubscriptionUpdatesAsync);

    [ReferenceConformanceFact]
    [Trait("Category", "DifferentialConformance")]
    [Trait("Target", "Reference")]
    [Trait("Scenario", "ErrorTypes")]
    public Task Typed_errors_on_reference_target() =>
        ReferenceScenarioRunner.RunAsync("ErrorTypes", DifferentialScenarios.ErrorTypesAsync);
}

internal static class ReferenceScenarioRunner
{
    public static async Task RunAsync(
        string scenario,
        Func<DifferentialTarget, CancellationToken, Task> run,
        bool longSession = false)
    {
        ReferenceTargetConfiguration configuration;
        try
        {
            configuration = ReferenceTargetEnvironment.Load(longSession: longSession);
        }
        catch (ReferenceTargetConfigurationException exception)
        {
            throw new XunitException(exception.Message);
        }

        DifferentialTarget? target = null;
        try
        {
            using var timeout = new CancellationTokenSource(configuration.ScenarioTimeout);
            target = await DifferentialTarget.StartReferenceAsync(configuration, timeout.Token);
            await run(target, timeout.Token);
        }
        catch (XunitException)
        {
            throw;
        }
        catch (ReferenceTargetConfigurationException exception)
        {
            throw new XunitException(exception.Message);
        }
        catch (OperationCanceledException)
        {
            throw new XunitException(
                $"Differential scenario '{scenario}' exceeded its bounded {configuration.ScenarioTimeout.TotalSeconds:F0}s timeout on the {configuration.Kind} target; SDK details are withheld.");
        }
        catch (Exception)
        {
            throw new XunitException(
                $"Differential scenario '{scenario}' failed on the {configuration.Kind} target; SDK details are withheld to avoid printing endpoints or credentials.");
        }
        finally
        {
            if (target is not null)
            {
                await target.DisposeAsync();
            }
        }
    }
}

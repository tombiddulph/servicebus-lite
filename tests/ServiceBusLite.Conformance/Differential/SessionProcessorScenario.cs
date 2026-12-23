using Azure.Messaging.ServiceBus;
using Xunit;
using Xunit.Sdk;

namespace ServiceBusLite.Conformance.Differential;

internal static class SessionProcessorScenario
{
    public static readonly TimeSpan LongDelay = TimeSpan.FromSeconds(305);

    public static Task ShortAsync(DifferentialTarget target, CancellationToken cancellationToken) =>
        RunAsync(target, TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5), cancellationToken);

    public static Task LongAsync(DifferentialTarget target, CancellationToken cancellationToken) =>
        RunAsync(target, TimeSpan.FromSeconds(30), LongDelay, cancellationToken);

    private static async Task RunAsync(
        DifferentialTarget target, TimeSpan lockDuration, TimeSpan handlerDelay, CancellationToken cancellationToken)
    {
        var queue = await target.CreateQueueAsync("session", options =>
        {
            options.RequiresSession = true;
            options.LockDuration = lockDuration;
        }, cancellationToken);
        var sessionId = $"{target.RunId}-session";
        var messageId = $"{target.RunId}-message";
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("session-work")
        {
            SessionId = sessionId,
            MessageId = messageId
        }, cancellationToken);

        await using var processor = client.CreateSessionProcessor(queue, new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = 1,
            MaxConcurrentCallsPerSession = 1,
            AutoCompleteMessages = true,
            MaxAutoLockRenewalDuration = handlerDelay + TimeSpan.FromMinutes(1),
            SessionIdleTimeout = TimeSpan.FromSeconds(10)
        });
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var work = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var deliveries = 0;
        string? failure = null;
        processor.ProcessMessageAsync += async args =>
        {
            if (Interlocked.Increment(ref deliveries) != 1 || args.Message.DeliveryCount != 1 ||
                args.SessionId != sessionId || args.Message.SessionId != sessionId ||
                args.Message.MessageId != messageId || args.Message.Body.ToString() != "session-work")
            {
                Interlocked.CompareExchange(ref failure, "Unexpected session delivery.", null);
                handled.TrySetResult();
                return;
            }

            // Leave all broker I/O during the delay to the SDK's automatic session renewal.
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(work.Token, args.CancellationToken);
            await Task.Delay(handlerDelay, linked.Token);
            handled.TrySetResult();
        };
        processor.ProcessErrorAsync += args =>
        {
            var reason = args.Exception is ServiceBusException error
                ? $"{error.Reason}, transient={error.IsTransient}" : "SDK details withheld";
            Interlocked.CompareExchange(ref failure, $"Session processor {args.ErrorSource}: {reason}.", null);
            work.Cancel();
            handled.TrySetResult();
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync(cancellationToken);
        try
        {
            await handled.Task.WaitAsync(cancellationToken);
        }
        finally
        {
            // Drain the callback and its SDK auto-completion before checking settlement.
            using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await processor.StopProcessingAsync(stop.Token);
            await processor.CloseAsync(stop.Token);
        }

        if (failure is not null)
        {
            throw new XunitException(failure);
        }

        Assert.Equal(1, deliveries);
        await using var receiver = await AcceptReleasedSessionAsync(client, queue, sessionId, cancellationToken);
        Assert.True(await receiver.PeekMessageAsync(cancellationToken: cancellationToken) is null,
            "Session message remained after SDK auto-completion.");
    }

    private static async Task<ServiceBusSessionReceiver> AcceptReleasedSessionAsync(
        ServiceBusClient client, string queue, string sessionId, CancellationToken cancellationToken)
    {
        // The broker may still be processing the processor's link detach.
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                return await client.AcceptSessionAsync(queue, sessionId, cancellationToken: cancellationToken);
            }
            catch (ServiceBusException error) when (
                error.Reason == ServiceBusFailureReason.SessionCannotBeLocked && attempt < 5)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken);
            }
        }
    }
}

public sealed class LongLocalSessionFactAttribute : FactAttribute
{
    public LongLocalSessionFactAttribute()
    {
        if (Environment.GetEnvironmentVariable("SERVICEBUS_DIFFERENTIAL_LONG_LOCAL") != "YES")
        {
            Skip = "Set SERVICEBUS_DIFFERENTIAL_LONG_LOCAL=YES to run the five-minute local session scenario.";
        }
    }
}

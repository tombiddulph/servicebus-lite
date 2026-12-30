#:property PublishAot=false
#:package Azure.Messaging.ServiceBus

using Azure.Messaging.ServiceBus;

if (args.Length != 1 || !ushort.TryParse(args[0], out var port) || port == 0)
{
    throw new ArgumentException("Expected the loopback AMQP port.");
}

using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
var token = deadline.Token;
await using var client = new ServiceBusClient(
    $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
    new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) } });
await using var sender = client.CreateSender("native-smoke");

await VerifyPeekAsync();
await VerifyScheduleAndCancelAsync();
await VerifyDeferredAsync();
await VerifyRenewAsync();
await VerifyDeadLetterAsync();
await VerifyErrorMappingAsync();
Console.WriteLine(
    "PASS management peek, schedule/cancel, deferred receive, renew, dead-letter retrieval and lock-loss/error mapping");

async Task VerifyPeekAsync()
{
    await using var receiver = client.CreateReceiver("native-smoke");
    if (await receiver.PeekMessageAsync(cancellationToken: token) is not null)
    {
        throw new InvalidOperationException("Fresh queue was not empty.");
    }

    await sender.SendMessageAsync(new ServiceBusMessage("peek-1") { MessageId = "peek-1" }, token);
    await sender.SendMessageAsync(new ServiceBusMessage("peek-2") { MessageId = "peek-2" }, token);

    var first = await receiver.PeekMessageAsync(cancellationToken: token);
    if (first is null || first.Body.ToString() != "peek-1" || first.MessageId != "peek-1" || first.SequenceNumber <= 0)
    {
        throw new InvalidOperationException("First peek did not return the expected message.");
    }

    var next = await receiver.PeekMessageAsync(first.SequenceNumber + 1, token);
    if (next is null || next.Body.ToString() != "peek-2" || next.MessageId != "peek-2" ||
        next.SequenceNumber <= first.SequenceNumber)
    {
        throw new InvalidOperationException("Sequence-number peek did not advance.");
    }

    var both = await receiver.PeekMessagesAsync(10, 0, token);
    if (both.Count != 2 || both[0].SequenceNumber != first.SequenceNumber ||
        both[1].SequenceNumber != next.SequenceNumber)
    {
        throw new InvalidOperationException(
            $"Batch peek changed order or state: count={both.Count} expected=({first.SequenceNumber},{next.SequenceNumber}) actual=({string.Join(",", both.Select(m => m.SequenceNumber))}).");
    }

    // Without an explicit sequence the SDK continues after the last peeked message.
    if (await receiver.PeekMessagesAsync(10, cancellationToken: token) is not { Count: 0 })
    {
        throw new InvalidOperationException("Implicit batch peek did not continue past the last peeked sequence.");
    }

    var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), token);
    if (received is null || received.SequenceNumber != first.SequenceNumber ||
        received.Body.ToString() != "peek-1")
    {
        throw new InvalidOperationException("Peek locked or reordered messages.");
    }

    await receiver.CompleteMessageAsync(received, token);
    received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), token);
    if (received is null || received.SequenceNumber != next.SequenceNumber)
    {
        throw new InvalidOperationException("Second peeked message was not received.");
    }

    await receiver.CompleteMessageAsync(received, token);
    if (await receiver.PeekMessageAsync(cancellationToken: token) is not null)
    {
        throw new InvalidOperationException("Peek did not report an empty queue.");
    }
}

async Task VerifyScheduleAndCancelAsync()
{
    await using var receiver = client.CreateReceiver("native-smoke");
    var cancelledDue = DateTimeOffset.UtcNow.AddSeconds(5);
    var cancelled = await sender.ScheduleMessageAsync(
        new ServiceBusMessage("canceled") { MessageId = "canceled" }, cancelledDue, token);
    if (cancelled <= 0)
    {
        throw new InvalidOperationException("Scheduled sequence number was not positive.");
    }

    await sender.CancelScheduledMessageAsync(cancelled, token);
    var repeated = await ExpectServiceBusExceptionAsync(() => sender.CancelScheduledMessageAsync(cancelled, token));
    if (repeated.Reason != ServiceBusFailureReason.MessageNotFound || repeated.IsTransient)
    {
        throw new InvalidOperationException(
            $"Repeated cancel mapped to {repeated.Reason} (transient={repeated.IsTransient}), expected non-transient MessageNotFound.");
    }

    var due = DateTimeOffset.UtcNow.AddSeconds(2);
    var scheduled = await sender.ScheduleMessageAsync(
        new ServiceBusMessage("scheduled")
        {
            MessageId = "scheduled",
            ApplicationProperties = { ["kind"] = "timer" }
        }, due, token);
    await using (var earlyCheck = client.CreateReceiver("native-smoke"))
    {
        if (scheduled <= 0 || await earlyCheck.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250), token) is not null)
        {
            throw new InvalidOperationException("Scheduled messages were visible before their due time.");
        }
    }

    var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(6), token);
    if (received is null || received.SequenceNumber != scheduled ||
        received.Body.ToString() != "scheduled" || received.MessageId != "scheduled" ||
        received.ApplicationProperties["kind"] as string != "timer")
    {
        throw new InvalidOperationException("Scheduled message was not activated with its properties.");
    }

    await receiver.CompleteMessageAsync(received, token);

    var batchDue = DateTimeOffset.UtcNow.AddSeconds(2);
    IReadOnlyList<long> batch = await sender.ScheduleMessagesAsync(
    [
        new ServiceBusMessage("batch-1") { MessageId = "batch-1" },
        new ServiceBusMessage("batch-2") { MessageId = "batch-2" }
    ], batchDue, token);
    if (batch.Count != 2 || batch[0] <= 0 || batch[1] <= batch[0])
    {
        throw new InvalidOperationException("Batch schedule did not return ordered sequence numbers.");
    }

    await sender.CancelScheduledMessagesAsync(batch, token);
    if (await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(3), token) is not null)
    {
        throw new InvalidOperationException("Canceled scheduled batch was still delivered.");
    }
}

async Task VerifyDeferredAsync()
{
    await using var receiver = client.CreateReceiver("native-smoke");
    await sender.SendMessagesAsync(
    [
        new ServiceBusMessage("deferred-1") { MessageId = "deferred-1" },
        new ServiceBusMessage("deferred-2") { MessageId = "deferred-2" }
    ], token);
    var held = new List<ServiceBusReceivedMessage>();
    var receiveBudget = TimeSpan.FromSeconds(5);
    var receiveTimer = System.Diagnostics.Stopwatch.StartNew();
    // The SDK's maxMessages is an upper bound, even when both sends have completed.
    while (held.Count < 2)
    {
        var waitRemaining = receiveBudget - receiveTimer.Elapsed;
        if (waitRemaining <= TimeSpan.Zero)
        {
            break;
        }

        held.AddRange(await receiver.ReceiveMessagesAsync(2 - held.Count, waitRemaining, token));
    }

    if (held.Count != 2 || held[0].MessageId != "deferred-1" || held[0].Body.ToString() != "deferred-1" ||
        held[1].MessageId != "deferred-2" || held[1].Body.ToString() != "deferred-2")
    {
        throw new InvalidOperationException(
            $"Deferred setup expected deferred-1, deferred-2 in order; received {held.Count} after " +
            $"{receiveTimer.Elapsed}: [{string.Join(", ", held.Select(m => $"(id={m.MessageId}, body={m.Body}, sequence={m.SequenceNumber}, delivery={m.DeliveryCount})"))}].");
    }

    foreach (var message in held)
    {
        await receiver.DeferMessageAsync(message, cancellationToken: token);
    }

    await using (var hiddenCheck = client.CreateReceiver("native-smoke"))
    {
        if (await hiddenCheck.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250), token) is not null)
        {
            throw new InvalidOperationException("Deferred messages remained visible to receive.");
        }
    }

    var peekedDeferred = await receiver.PeekMessageAsync(held[0].SequenceNumber, token);
    if (peekedDeferred is null || peekedDeferred.SequenceNumber != held[0].SequenceNumber ||
        peekedDeferred.State != ServiceBusMessageState.Deferred)
    {
        throw new InvalidOperationException("Deferred message was not peekable with Deferred state.");
    }

    var exception = await ExpectServiceBusExceptionAsync(() =>
        receiver.ReceiveDeferredMessagesAsync([held[1].SequenceNumber, long.MaxValue], token));
    if (exception.Reason != ServiceBusFailureReason.MessageNotFound)
    {
        throw new InvalidOperationException(
            $"Missing deferred sequence mapped to {exception.Reason}, expected MessageNotFound.");
    }

    var deferred = await receiver.ReceiveDeferredMessageAsync(held[0].SequenceNumber, token);
    if (deferred is null || deferred.SequenceNumber != held[0].SequenceNumber ||
        deferred.Body.ToString() != "deferred-1" || string.IsNullOrEmpty(deferred.LockToken) ||
        deferred.State != ServiceBusMessageState.Deferred)
    {
        throw new InvalidOperationException("Deferred receive did not restore the message, state, and lock token.");
    }

    await receiver.CompleteMessageAsync(deferred, token);
    var spent = await ExpectServiceBusExceptionAsync(() => receiver.CompleteMessageAsync(deferred, token));
    if (spent.Reason != ServiceBusFailureReason.MessageLockLost)
    {
        throw new InvalidOperationException(
            $"Completing a spent deferred lock mapped to {spent.Reason}, expected MessageLockLost.");
    }

    var remaining = await receiver.ReceiveDeferredMessagesAsync([held[1].SequenceNumber], token);
    if (remaining.Count != 1 || remaining[0].Body.ToString() != "deferred-2")
    {
        throw new InvalidOperationException("Atomic missing-sequence failure consumed a deferred message.");
    }

    await receiver.CompleteMessageAsync(remaining[0], token);

    await sender.SendMessageAsync(new ServiceBusMessage("deferred-delete"), token);
    var toDelete = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), token);
    if (toDelete is null || toDelete.Body.ToString() != "deferred-delete")
    {
        throw new InvalidOperationException("Receive-and-delete deferred setup failed.");
    }

    long deleteSequence = toDelete.SequenceNumber;
    await receiver.DeferMessageAsync(toDelete, cancellationToken: token);
    await using var receiveAndDelete = client.CreateReceiver("native-smoke", new ServiceBusReceiverOptions
    {
        ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete
    });
    var deleted = await receiveAndDelete.ReceiveDeferredMessageAsync(deleteSequence, token);
    if (deleted is null || deleted.Body.ToString() != "deferred-delete")
    {
        throw new InvalidOperationException("Receive-and-delete deferred retrieval failed.");
    }

    var missing = await ExpectServiceBusExceptionAsync(() =>
        receiveAndDelete.ReceiveDeferredMessageAsync(deleteSequence, token));
    if (missing.Reason != ServiceBusFailureReason.MessageNotFound)
    {
        throw new InvalidOperationException(
            $"Deleted deferred message mapped to {missing.Reason}, expected MessageNotFound.");
    }
}

async Task VerifyRenewAsync()
{
    await using var receiver = client.CreateReceiver("native-smoke");
    await sender.SendMessageAsync(new ServiceBusMessage("renew") { MessageId = "renew" }, token);
    var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), token);
    if (received is null || received.Body.ToString() != "renew")
    {
        throw new InvalidOperationException("Renew setup failed.");
    }

    var oldExpiration = received.LockedUntil;
    await receiver.RenewMessageLockAsync(received, token);
    if (received.LockedUntil <= oldExpiration)
    {
        throw new InvalidOperationException(
            $"Renew did not extend the lock ({oldExpiration:O} -> {received.LockedUntil:O}).");
    }

    await receiver.CompleteMessageAsync(received, token);
    var staleRenew = await ExpectServiceBusExceptionAsync(() => receiver.RenewMessageLockAsync(received, token));
    if (staleRenew.Reason != ServiceBusFailureReason.MessageLockLost)
    {
        throw new InvalidOperationException(
            $"Renewing a spent lock mapped to {staleRenew.Reason}, expected MessageLockLost.");
    }

    var staleComplete = await ExpectServiceBusExceptionAsync(() => receiver.CompleteMessageAsync(received, token));
    if (staleComplete.Reason != ServiceBusFailureReason.MessageLockLost)
    {
        throw new InvalidOperationException(
            $"Completing a spent lock mapped to {staleComplete.Reason}, expected MessageLockLost.");
    }
}

async Task VerifyDeadLetterAsync()
{
    await using var receiver = client.CreateReceiver("native-smoke");
    await sender.SendMessageAsync(new ServiceBusMessage("dead-letter")
    {
        MessageId = "dead-letter",
        ApplicationProperties = { ["origin"] = "test" }
    }, token);
    var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), token);
    if (received is null || received.Body.ToString() != "dead-letter")
    {
        throw new InvalidOperationException("Dead-letter setup failed.");
    }

    await receiver.DeadLetterMessageAsync(received, "invalid", "test reason", token);
    if (await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250), token) is not null)
    {
        throw new InvalidOperationException("Dead-lettered message remained on the main queue.");
    }

    await using var deadLetters = client.CreateReceiver("native-smoke", new ServiceBusReceiverOptions
    {
        SubQueue = SubQueue.DeadLetter
    });
    var peeked = await deadLetters.PeekMessageAsync(cancellationToken: token);
    if (peeked is null || peeked.Body.ToString() != "dead-letter" || peeked.MessageId != "dead-letter" ||
        peeked.DeadLetterReason != "invalid" || peeked.DeadLetterErrorDescription != "test reason" ||
        peeked.ApplicationProperties["origin"] as string != "test")
    {
        throw new InvalidOperationException("Dead-letter peek did not preserve body, reason or properties.");
    }

    var dead = await deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(5), token);
    if (dead is null || dead.SequenceNumber != peeked.SequenceNumber ||
        dead.Body.ToString() != "dead-letter" || dead.DeadLetterReason != "invalid" ||
        dead.DeadLetterErrorDescription != "test reason")
    {
        throw new InvalidOperationException("Dead-letter retrieval did not return the dead-lettered message.");
    }

    await deadLetters.CompleteMessageAsync(dead, token);
    if (await deadLetters.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250), token) is not null ||
        await deadLetters.PeekMessageAsync(cancellationToken: token) is not null)
    {
        throw new InvalidOperationException("Completed dead-letter message remained in the subqueue.");
    }
}

async Task VerifyErrorMappingAsync()
{
    await using var disabledSender = client.CreateSender("disabled");
    var disabled = await ExpectServiceBusExceptionAsync(() =>
        disabledSender.ScheduleMessageAsync(new ServiceBusMessage("blocked"), DateTimeOffset.UtcNow.AddMinutes(1), token));
    if (disabled.Reason != ServiceBusFailureReason.MessagingEntityDisabled)
    {
        throw new InvalidOperationException(
            $"Scheduling on a disabled entity mapped to {disabled.Reason}, expected MessagingEntityDisabled.");
    }

    // The managed endpoint still allows inspection of a disabled entity.
    await using var disabledReceiver = client.CreateReceiver("disabled");
    if (await disabledReceiver.PeekMessageAsync(cancellationToken: token) is not null)
    {
        throw new InvalidOperationException("Disabled entity peek returned a message.");
    }

    await using var missingReceiver = client.CreateReceiver("native-smoke-missing");
    var missingEntity = await ExpectServiceBusExceptionAsync(() =>
        missingReceiver.PeekMessageAsync(cancellationToken: token));
    if (missingEntity.Reason != ServiceBusFailureReason.MessagingEntityNotFound)
    {
        throw new InvalidOperationException(
            $"Peeking a missing entity mapped to {missingEntity.Reason}, expected MessagingEntityNotFound.");
    }
}

static async Task<ServiceBusException> ExpectServiceBusExceptionAsync(Func<Task> action)
{
    try
    {
        await action();
    }
    catch (ServiceBusException exception)
    {
        return exception;
    }

    throw new InvalidOperationException("Expected a ServiceBusException.");
}

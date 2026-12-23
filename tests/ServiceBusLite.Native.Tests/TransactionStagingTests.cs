using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transactions;
using ServiceBusLite.Native.Transport;
using Xunit;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite.Native.Tests;

public sealed class TransactionStagingTests
{
    [Fact]
    public async Task Transactional_send_commits_and_rolls_back_through_coordinator_wire_flow()
    {
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5),
        });
        using var fixture = TransactionListenerFixture.Start(registry => registry.Register("orders", queue));
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("orders");
        await TransactionTestClient.WaitForAnyHandleAsync(fixture);

        byte[] commit = TxnId(await client.DeclareAsync());
        Outcome accepted = await client.SendTransactedAsync("orders", commit, "committed", "message-1");
        AssertAcceptedAcknowledgement(accepted, commit);
        Assert.Empty(queue.Peek());
        Assert.IsType<Accepted>(await client.DischargeAsync(commit, fail: false));

        Assert.Equal(1, queue.Inspect().Counts.Active);
        ReceivedMessage committed = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal("message-1", committed.MessageId);
        Assert.Equal("committed", ReadBody(committed));
        Assert.Equal(SettlementResult.Success, queue.Complete(committed.LockToken!));
        Assert.Empty(queue.Peek());

        byte[] rollback = TxnId(await client.DeclareAsync());
        AssertAcceptedAcknowledgement(
            await client.SendTransactedAsync("orders", rollback, "rolled-back", "message-2"), rollback);
        Assert.IsType<Accepted>(await client.DischargeAsync(rollback, fail: true));
        Assert.Empty(queue.Peek());

        byte[] retry = TxnId(await client.DeclareAsync());
        AssertAcceptedAcknowledgement(
            await client.SendTransactedAsync("orders", retry, "retried", "message-2"), retry);
        Assert.IsType<Accepted>(await client.DischargeAsync(retry, fail: false));
        ReceivedMessage retried = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal("retried", ReadBody(retried));
        Assert.Equal(SettlementResult.Success, queue.Complete(retried.LockToken!));

        byte[] duplicate = TxnId(await client.DeclareAsync());
        AssertAcceptedAcknowledgement(
            await client.SendTransactedAsync("orders", duplicate, "duplicate", "message-2"), duplicate);
        Assert.IsType<Accepted>(await client.DischargeAsync(duplicate, fail: false));
        Assert.Empty(queue.Peek());
    }

    [Fact]
    public async Task Cross_entity_commit_moves_message_and_rollback_preserves_lock_and_duplicate_history()
    {
        using var source = new MessageQueue("source");
        using var destination = new MessageQueue("destination", new QueueOptions
        {
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5),
        });
        using var fixture = TransactionListenerFixture.Start(registry =>
        {
            registry.Register("source", source);
            registry.Register("destination", destination);
        });
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("source");
        NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        Assert.True(fixture.Registry.TryGet("destination", out NativeEntityBinding destinationBinding));

        source.Enqueue(Decode("original", "source-id"));
        ReceivedMessage first = source.Receive(ReceiveMode.PeekLock)!;
        byte[] commit = TxnId(await client.DeclareAsync());
        StageSettlement(fixture, handle, commit, source, first.LockToken!, new Accepted());
        StageSend(fixture, handle, commit, destinationBinding, "moved", "dup-id");
        Assert.IsType<Accepted>(await client.DischargeAsync(commit, fail: false));

        Assert.Null(source.Receive(ReceiveMode.PeekLock));
        Assert.Equal(1, destination.Inspect().Counts.Active);
        ReceivedMessage moved = destination.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal("moved", ReadBody(moved));
        Assert.Equal("dup-id", moved.MessageId);
        Assert.Equal(SettlementResult.Success, destination.Complete(moved.LockToken!));
        Assert.Null(destination.Receive(ReceiveMode.PeekLock));

        source.Enqueue(Decode("original-2", "source-id-2"));
        ReceivedMessage second = source.Receive(ReceiveMode.PeekLock)!;
        byte[] rollback = TxnId(await client.DeclareAsync());
        StageSettlement(fixture, handle, rollback, source, second.LockToken!, new Accepted());
        StageSend(fixture, handle, rollback, destinationBinding, "rolled-back", "new-id");
        Assert.IsType<Accepted>(await client.DischargeAsync(rollback, fail: true));

        QueueSnapshot sourceState = source.Inspect();
        Assert.Equal(0, sourceState.Counts.Active);
        Assert.Equal(1, sourceState.Counts.Locked);
        Assert.Single(sourceState.Messages, snapshot => snapshot.SequenceNumber == second.SequenceNumber);
        Assert.Empty(destination.Peek());
        Assert.Equal(SettlementResult.Success, source.Complete(second.LockToken!));
        Assert.Null(source.Receive(ReceiveMode.PeekLock));

        byte[] retry = TxnId(await client.DeclareAsync());
        StageSend(fixture, handle, retry, destinationBinding, "retried", "new-id");
        Assert.IsType<Accepted>(await client.DischargeAsync(retry, fail: false));
        Assert.Equal(1, destination.Inspect().Counts.Active);
        ReceivedMessage retried = destination.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal("retried", ReadBody(retried));
        Assert.Equal(SettlementResult.Success, destination.Complete(retried.LockToken!));
        Assert.Null(destination.Receive(ReceiveMode.PeekLock));

        byte[] duplicate = TxnId(await client.DeclareAsync());
        StageSend(fixture, handle, duplicate, destinationBinding, "duplicate", "new-id");
        Assert.IsType<Accepted>(await client.DischargeAsync(duplicate, fail: false));
        Assert.Null(destination.Receive(ReceiveMode.PeekLock));
    }

    [Fact]
    public async Task Staged_settlement_outcomes_map_to_complete_abandon_defer_and_dead_letter()
    {
        using var source = new MessageQueue("source");
        using var fixture = TransactionListenerFixture.Start(registry => registry.Register("source", source));
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("source");
        NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);

        source.Enqueue(Decode("complete", "complete-id"));
        source.Enqueue(Decode("abandon", "abandon-id"));
        source.Enqueue(Decode("defer", "defer-id"));
        source.Enqueue(Decode("dead-letter", "dead-id"));
        ReceivedMessage complete = source.Receive(ReceiveMode.PeekLock)!;
        ReceivedMessage abandon = source.Receive(ReceiveMode.PeekLock)!;
        ReceivedMessage defer = source.Receive(ReceiveMode.PeekLock)!;
        ReceivedMessage dead = source.Receive(ReceiveMode.PeekLock)!;

        var rejected = new Rejected
        {
            Error = new Error
            {
                Condition = AmqpErrorCode.InternalError,
                Info = new Fields
                {
                    [new AmqpSymbol("DeadLetterReason")] = "invalid",
                    [new AmqpSymbol("DeadLetterErrorDescription")] = "details",
                },
            },
        };

        byte[] txnId = TxnId(await client.DeclareAsync());
        StageSettlement(fixture, handle, txnId, source, complete.LockToken!, new Accepted());
        StageSettlement(fixture, handle, txnId, source, abandon.LockToken!, new Released());
        StageSettlement(fixture, handle, txnId, source, defer.LockToken!,
            new Modified { UndeliverableHere = true });
        StageSettlement(fixture, handle, txnId, source, dead.LockToken!, rejected);
        Assert.IsType<Accepted>(await client.DischargeAsync(txnId, fail: false));

        Assert.Equal(1, source.Inspect().Counts.Active);
        ReceivedMessage redelivered = source.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(abandon.SequenceNumber, redelivered.SequenceNumber);
        Assert.Equal(2, redelivered.DeliveryCount);

        ReceivedMessage retrieved = source.RetrieveDeferred(defer.SequenceNumber, ReceiveMode.PeekLock)!;
        Assert.Equal("defer", ReadBody(retrieved));
        Assert.Equal(SettlementResult.Success, source.Complete(retrieved.LockToken!));

        ReceivedMessage deadMessage = Assert.Single(source.DeadLetterQueue.Peek());
        Assert.Equal("invalid", deadMessage.DeadLetterReason);
        Assert.Equal("details", deadMessage.DeadLetterDescription);
        Assert.Equal("dead-letter", ReadBody(deadMessage));

        Assert.Equal(SettlementResult.Success, source.Complete(redelivered.LockToken!));
        Assert.Empty(source.Peek());
    }

    [Fact]
    public async Task Dead_letter_rollback_leaves_lock_and_destination_unchanged()
    {
        using var source = new MessageQueue("source");
        using var destination = new MessageQueue("destination");
        using var fixture = TransactionListenerFixture.Start(registry =>
        {
            registry.Register("source", source);
            registry.Register("destination", destination);
        });
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("source");
        NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        Assert.True(fixture.Registry.TryGet("destination", out NativeEntityBinding destinationBinding));

        source.Enqueue(Decode("source", "source-id"));
        ReceivedMessage locked = source.Receive(ReceiveMode.PeekLock)!;
        byte[] txnId = TxnId(await client.DeclareAsync());
        var rejected = new Rejected
        {
            Error = new Error
            {
                Condition = AmqpErrorCode.InternalError,
                Info = new Fields { [new AmqpSymbol("DeadLetterReason")] = "rollback" },
            },
        };
        StageSettlement(fixture, handle, txnId, source, locked.LockToken!, rejected);
        StageSend(fixture, handle, txnId, destinationBinding, "discarded", "discarded-id");
        Assert.IsType<Accepted>(await client.DischargeAsync(txnId, fail: true));

        Assert.Empty(source.DeadLetterQueue.Peek());
        Assert.Empty(destination.Peek());
        Assert.Equal(1, source.Inspect(MessageState.Locked).Counts.Locked);
        Assert.Equal(SettlementResult.Success, source.Complete(locked.LockToken!));
    }

    [Fact]
    public async Task Invalid_staging_rejects_wrong_connection_stale_lock_duplicate_disposition_and_dlq_rejection()
    {
        using var source = new MessageQueue("source");
        using var fixture = TransactionListenerFixture.Start(registry => registry.Register("source", source));
        await using var owner = await TransactionTestClient.ConnectAsync(fixture.Port);
        await using var other = await TransactionTestClient.ConnectAsync(fixture.Port);
        await owner.OpenSenderAsync("source");
        NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        Assert.True(fixture.Registry.TryGet("source", out NativeEntityBinding binding));

        byte[] ownerTransaction = TxnId(await owner.DeclareAsync());
        byte[] otherTransaction = TxnId(await other.DeclareAsync());
        BrokerMessage message = Decode("locked", "locked-id");
        AmqpException unknown = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSend(handle, otherTransaction, binding, [message]));
        Assert.Equal("amqp:transaction:unknown-id", unknown.Error.Condition.ToString());
        AmqpException missingId = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSend(handle, null, binding, [message]));
        Assert.Equal("amqp:transaction:unknown-id", missingId.Error.Condition.ToString());

        source.Enqueue(message);
        ReceivedMessage locked = source.Receive(ReceiveMode.PeekLock)!;
        StageSettlement(fixture, handle, ownerTransaction, source, locked.LockToken!, new Accepted());
        AmqpException duplicate = Assert.Throws<AmqpException>(() =>
            StageSettlement(fixture, handle, ownerTransaction, source, locked.LockToken!, new Accepted()));
        Assert.Equal("amqp:illegal-state", duplicate.Error.Condition.ToString());
        Assert.Equal("The message is already part of this transaction.", duplicate.Error.Description);

        Assert.Equal(SettlementResult.Success, source.Abandon(locked.LockToken!));
        byte[] staleTransaction = TxnId(await owner.DeclareAsync());
        AmqpException stale = Assert.Throws<AmqpException>(() =>
            StageSettlement(fixture, handle, staleTransaction, source, locked.LockToken!, new Accepted()));
        Assert.Equal("com.microsoft:message-lock-lost", stale.Error.Condition.ToString());

        source.Enqueue(Decode("dead-letter", "dead-id"));
        ReceivedMessage toDeadLetter = source.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(
            SettlementResult.Success,
            source.DeadLetter(toDeadLetter.LockToken!, "Invalid", "Rejected by test"));
        ReceivedMessage deadLocked = source.DeadLetterQueue.Receive(ReceiveMode.PeekLock)!;
        byte[] deadLetterTransaction = TxnId(await owner.DeclareAsync());
        var rejected = new Rejected { Error = new Error { Condition = AmqpErrorCode.InternalError } };
        AmqpException dlqRejected = Assert.Throws<AmqpException>(() =>
            StageSettlement(
                fixture,
                handle,
                deadLetterTransaction,
                source.DeadLetterQueue,
                deadLocked.LockToken!,
                rejected));
        Assert.Equal("amqp:not-allowed", dlqRejected.Error.Condition.ToString());
        Assert.Equal("The message cannot be settled in its current state.", dlqRejected.Error.Description);

        using var sessionQueue = new MessageQueue("session", new QueueOptions { RequiresSession = true });
        byte[] sessionTransaction = TxnId(await owner.DeclareAsync());
        AmqpException sessionSettlement = Assert.Throws<AmqpException>(() =>
            StageSettlement(fixture, handle, sessionTransaction, sessionQueue, "token", new Accepted()));
        Assert.Equal("amqp:not-allowed", sessionSettlement.Error.Condition.ToString());
        Assert.Equal(
            "Transactional settlement is not supported for session receivers.",
            sessionSettlement.Error.Description);

        Assert.IsType<Accepted>(await owner.DischargeAsync(ownerTransaction, fail: true));
        Assert.IsType<Accepted>(await owner.DischargeAsync(staleTransaction, fail: true));
        Assert.IsType<Accepted>(await owner.DischargeAsync(deadLetterTransaction, fail: true));
        Assert.IsType<Accepted>(await owner.DischargeAsync(sessionTransaction, fail: true));
        Assert.IsType<Accepted>(await other.DischargeAsync(otherTransaction, fail: true));
        Assert.Equal(SettlementResult.Success, source.DeadLetterQueue.Complete(deadLocked.LockToken!));
    }

    private static void AssertAcceptedAcknowledgement(Outcome outcome, byte[] txnId)
    {
        Assert.NotEmpty(txnId);
        Assert.IsType<Accepted>(outcome);
    }

    private static byte[] TxnId(Declared declared)
    {
        ArraySegment<byte> segment = declared.TxnId;
        byte[] copy = new byte[segment.Count];
        segment.AsSpan().CopyTo(copy);
        return copy;
    }

    private static void StageSettlement(
        TransactionListenerFixture fixture,
        NativeLinkHandle handle,
        byte[] txnId,
        MessageQueue queue,
        string lockToken,
        DeliveryState outcome) =>
        fixture.Transactions.StageSettlement(handle, txnId, queue, lockToken,
            new TransactionalState
            {
                TxnId = new ArraySegment<byte>(txnId),
                Outcome = outcome as Outcome,
            });

    private static void StageSend(
        TransactionListenerFixture fixture,
        NativeLinkHandle handle,
        byte[] txnId,
        NativeEntityBinding entity,
        string body,
        string messageId) =>
        fixture.Transactions.StageSend(handle, txnId, entity, [Decode(body, messageId)]);

    private static BrokerMessage Decode(string body, string id) =>
        AmqpMessageCodec.DecodeSingle(TransactionTestClient.CreateDataMessage(body, id));

    private static string ReadBody(ReceivedMessage message)
    {
        AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(message.Payload);
        return Encoding.UTF8.GetString(envelope.Body.DataBytes.Span);
    }
}

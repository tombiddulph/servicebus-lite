using System.Reflection;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transactions;
using ServiceBusLite.Native.Transport;
using Xunit;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite.Native.Tests;

public sealed class TransactionAtomicityTests
{
    [Fact]
    public async Task Commit_failure_restores_send_settlement_and_duplicate_history()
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

        source.Enqueue(Decode("source", "source-id"));
        ReceivedMessage locked = source.Receive(ReceiveMode.PeekLock)!;
        byte[] transaction = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSettlement(
            handle,
            transaction,
            source,
            locked.LockToken!,
            new TransactionalState { TxnId = new ArraySegment<byte>(transaction), Outcome = new Accepted() });
        fixture.Transactions.StageSend(
            handle, transaction, destinationBinding, [Decode("discarded", "atomic-id")]);

        // Steal the source lock outside the transaction before discharge.
        Assert.Equal(SettlementResult.Success, source.Abandon(locked.LockToken!));

        Rejected commit = Assert.IsType<Rejected>(await client.DischargeAsync(transaction, fail: false));
        Assert.Equal("com.microsoft:message-lock-lost", commit.Error!.Condition.ToString());
        Assert.Equal(0, destination.Inspect().Counts.Active);
        Assert.Equal(1, source.Inspect().Counts.Active);
        Assert.Equal(0, source.Inspect().Counts.Locked);

        byte[] retry = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSend(
            handle, retry, destinationBinding, [Decode("retried", "atomic-id")]);
        Assert.IsType<Accepted>(await client.DischargeAsync(retry, fail: false));
        Assert.Equal(1, destination.Inspect().Counts.Active);
        ReceivedMessage retried = destination.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal("retried", ReadBody(retried));
        Assert.Equal(SettlementResult.Success, destination.Complete(retried.LockToken!));
    }

    [Fact]
    public async Task Disabled_entity_is_rejected_at_commit_and_staged_work_is_discarded()
    {
        using var queue = new MessageQueue("source");
        using var fixture = TransactionListenerFixture.Start(registry => registry.Register("source", queue));
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("source");
        NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        Assert.True(fixture.Registry.TryGet("source", out NativeEntityBinding binding));

        byte[] transaction = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSend(handle, transaction, binding, [Decode("staged", "staged-id")]);
        queue.UpdateOptions(new QueueOptions { Status = MessagingStatus.SendDisabled });

        Rejected commit = Assert.IsType<Rejected>(await client.DischargeAsync(transaction, fail: false));
        Assert.Equal("com.microsoft:entity-disabled", commit.Error!.Condition.ToString());
        Assert.Equal(0, queue.Inspect().Counts.Active);

        queue.UpdateOptions(new QueueOptions { Status = MessagingStatus.Active });
        byte[] retry = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSend(handle, retry, binding, [Decode("staged", "staged-id")]);
        Assert.IsType<Accepted>(await client.DischargeAsync(retry, fail: false));
        Assert.Equal(1, queue.Inspect().Counts.Active);
    }

    [Fact]
    public async Task Connection_disconnect_rolls_back_work_and_releases_transaction_slots_and_duplicate_ids()
    {
        using var destination = new MessageQueue("destination", new QueueOptions
        {
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5),
        });
        using var fixture = TransactionListenerFixture.Start(registry => registry.Register("destination", destination));

        var first = await TransactionTestClient.ConnectAsync(fixture.Port);
        await first.OpenSenderAsync("destination");
        NativeLinkHandle firstHandle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        Assert.True(fixture.Registry.TryGet("destination", out NativeEntityBinding binding));
        byte[] lost = TxnId(await first.DeclareAsync());
        fixture.Transactions.StageSend(firstHandle, lost, binding, [Decode("discarded", "disconnect-id")]);
        long connectionId = firstHandle.ConnectionId;
        Assert.Equal(1, fixture.Transactions.PendingTransactionCountForConnection(connectionId));
        await first.DisposeAsync();

        await TransactionTestClient.WaitUntilAsync(
            () => fixture.Transactions.PendingTransactionCountForConnection(connectionId) == 0,
            "disconnected transaction rollback");
        Assert.Equal(0, destination.Inspect().Counts.Active);

        await using var second = await TransactionTestClient.ConnectAsync(fixture.Port);
        await second.OpenSenderAsync("destination");
        NativeLinkHandle secondHandle = await TransactionTestClient.WaitForAnyHandleAsync(
            fixture,
            handle => handle.ConnectionId != connectionId);
        byte[] fresh = TxnId(await second.DeclareAsync());
        fixture.Transactions.StageSend(secondHandle, fresh, binding, [Decode("retried", "disconnect-id")]);
        Assert.IsType<Accepted>(await second.DischargeAsync(fresh, fail: false));
        Assert.Equal(1, destination.Inspect().Counts.Active);
    }

    [Fact]
    public async Task Routing_validate_hook_rejects_commit_and_prepared_send_commits_or_rolls_back()
    {
        using var root = new MessageQueue("root");
        using var collected = new MessageQueue("collected");
        var resolved = new List<string>();
        var collectedCalls = new List<string>();
        using var fixture = TransactionListenerFixture.Start(
            registry => registry.Register("root", root),
            transactionsFactory: registry => new NativeTransactions(new NativeTransactionOptions
            {
                Registry = registry,
                Routing = new NativeTransactionRoutingHooks
                {
                    ResolveTarget = name =>
                    {
                        resolved.Add(name);
                        return name.Equals("topic-target", StringComparison.Ordinal) ? collected : null;
                    },
                    CollectTargets = (queue, targets) =>
                    {
                        collectedCalls.Add(queue.Name);
                        if (queue.Name.Equals("root", StringComparison.Ordinal))
                        {
                            targets.Add(collected);
                        }
                    },
                },
            }));
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("root");
        NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        Assert.True(fixture.Registry.TryGet("root", out NativeEntityBinding binding));

        byte[] prepared = TxnId(await client.DeclareAsync());
        fixture.Transactions.StagePreparedSend(
            handle,
            prepared,
            new NativeTransactionRoute(
                [new NativeTransactionSend(root, Decode("prepared", "prepared-id"), null)],
                [root],
                AuthorizationAddress: "root"));
        Assert.IsType<Accepted>(await client.DischargeAsync(prepared, fail: false));
        Assert.Equal(1, root.Inspect().Counts.Active);
        Assert.Contains("root", collectedCalls);
        ReceivedMessage preparedMessage = root.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal("prepared", ReadBody(preparedMessage));
        Assert.Equal(SettlementResult.Success, root.Complete(preparedMessage.LockToken!));

        byte[] rejected = TxnId(await client.DeclareAsync());
        fixture.Transactions.StagePreparedSend(
            handle,
            rejected,
            new NativeTransactionRoute(
                [new NativeTransactionSend(root, Decode("rejected", "rejected-id"), null)],
                [root],
                ValidateAtCommit: () => new Error
                {
                    Condition = AmqpErrorCode.NotFound,
                    Description = "Topic was deleted.",
                }));
        Rejected commit = Assert.IsType<Rejected>(await client.DischargeAsync(rejected, fail: false));
        Assert.Equal("amqp:not-found", commit.Error!.Condition.ToString());
        Assert.Equal("Topic was deleted.", commit.Error.Description);
        Assert.Equal(0, root.Inspect().Counts.Active);

        root.UpdateOptions(new QueueOptions { ForwardDeadLetteredMessagesTo = "topic-target" });
        root.Enqueue(Decode("dead", "dead-id"));
        ReceivedMessage locked = root.Receive(ReceiveMode.PeekLock)!;
        byte[] deadLetter = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSettlement(
            handle,
            deadLetter,
            root,
            locked.LockToken!,
            new TransactionalState
            {
                TxnId = new ArraySegment<byte>(deadLetter),
                Outcome = new Rejected
                {
                    Error = new Error
                    {
                        Condition = AmqpErrorCode.InternalError,
                        Info = new Fields { [new AmqpSymbol("DeadLetterReason")] = "routed" },
                    },
                },
            });
        Assert.IsType<Accepted>(await client.DischargeAsync(deadLetter, fail: false));
        Assert.Contains("topic-target", resolved);
        Assert.Equal(0, collected.Inspect().Counts.Total);
        Assert.Equal(1, root.DeadLetterQueue.Inspect().Counts.Active);
    }

    [Fact]
    public async Task Durable_commit_failure_restores_memory_checkpoint_and_sqlite_transaction()
    {
        string directory = Directory.CreateTempSubdirectory("sbl-native-txn-").FullName;
        string databasePath = Path.Combine(directory, "broker.db");
        try
        {
            using var queue = new MessageQueue("orders", databasePath);
            using var fixture = TransactionListenerFixture.Start(
                registry => registry.Register("orders", queue),
                transactionsFactory: registry =>
                {
                    var options = new NativeTransactionOptions { Registry = registry };
                    object? store = typeof(MessageQueue)
                        .GetField("_store", BindingFlags.Instance | BindingFlags.NonPublic)!
                        .GetValue(queue);
                    Assert.NotNull(store);
                    typeof(NativeTransactionOptions)
                        .GetProperty(nameof(NativeTransactionOptions.MessageStore))!
                        .SetValue(options, store);
                    return new NativeTransactions(options);
                });
            await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
            await client.OpenSenderAsync("orders");
            NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
            Assert.True(fixture.Registry.TryGet("orders", out NativeEntityBinding binding));

            queue.Enqueue(Decode("held", "held-id"));
            ReceivedMessage locked = queue.Receive(ReceiveMode.PeekLock)!;
            using (var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Pooling = false,
            }.ToString()))
            {
                database.Open();
                using SqliteCommand trigger = database.CreateCommand();
                trigger.CommandText = """
                    CREATE TRIGGER fail_transaction_insert BEFORE INSERT ON queue_messages
                    WHEN NEW.queue_name = 'ORDERS'
                    BEGIN
                        SELECT RAISE(ABORT, 'simulated transaction failure');
                    END;
                    """;
                trigger.ExecuteNonQuery();
            }

            byte[] transaction = TxnId(await client.DeclareAsync());
            fixture.Transactions.StageSettlement(
                handle,
                transaction,
                queue,
                locked.LockToken!,
                new TransactionalState { TxnId = new ArraySegment<byte>(transaction), Outcome = new Accepted() });
            fixture.Transactions.StageSend(
                handle, transaction, binding, [Decode("staged", "staged-id")]);
            Rejected commit = Assert.IsType<Rejected>(await client.DischargeAsync(transaction, fail: false));
            Assert.Equal("amqp:internal-error", commit.Error!.Condition.ToString());

            QueueSnapshot snapshot = queue.Inspect();
            Assert.Equal(0, snapshot.Counts.Active);
            Assert.Equal(1, snapshot.Counts.Locked);
            using (var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Pooling = false,
            }.ToString()))
            {
                database.Open();
                using SqliteCommand count = database.CreateCommand();
                count.CommandText = "SELECT COUNT(*) FROM queue_messages WHERE queue_name = 'ORDERS'";
                Assert.Equal(1L, (long)count.ExecuteScalar()!);
            }

            Assert.Equal(SettlementResult.Success, queue.Complete(locked.LockToken!));
            Assert.Equal(0, queue.Inspect().Counts.Total);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dead_letter_settlement_rollback_restores_source_lock_and_dlq(bool prepopulateDeadLetterQueue)
    {
        string directory = Directory.CreateTempSubdirectory("sbl-native-dlq-txn-").FullName;
        string databasePath = Path.Combine(directory, "broker.db");
        try
        {
            using var queue = new MessageQueue("orders", databasePath);
            if (prepopulateDeadLetterQueue)
            {
                queue.Enqueue(Decode("seed", "seed-id"));
                ReceivedMessage seed = queue.Receive(ReceiveMode.PeekLock)!;
                Assert.Equal(SettlementResult.Success, queue.DeadLetter(seed.LockToken!, "seed"));
            }

            using var fixture = TransactionListenerFixture.Start(
                registry => registry.Register("orders", queue),
                transactionsFactory: registry =>
                {
                    var options = new NativeTransactionOptions { Registry = registry };
                    object? store = typeof(MessageQueue)
                        .GetField("_store", BindingFlags.Instance | BindingFlags.NonPublic)!
                        .GetValue(queue);
                    Assert.NotNull(store);
                    typeof(NativeTransactionOptions)
                        .GetProperty(nameof(NativeTransactionOptions.MessageStore))!
                        .SetValue(options, store);
                    return new NativeTransactions(options);
                });
            await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
            await client.OpenSenderAsync("orders");
            NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);

            queue.Enqueue(Decode("payload", "msg-1"));
            queue.Enqueue(Decode("trigger", "fail-second"));
            ReceivedMessage lockedFirst = queue.Receive(ReceiveMode.PeekLock)!;
            ReceivedMessage lockedSecond = queue.Receive(ReceiveMode.PeekLock)!;

            // Allow the first DeadLetter settlement to execute completely (moving msg-1 to DLQ),
            // then abort on the second settlement's delete so both memory checkpoints and SQLite roll back.
            using (var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Pooling = false,
            }.ToString()))
            {
                database.Open();
                using SqliteCommand trigger = database.CreateCommand();
                trigger.CommandText = """
                    CREATE TRIGGER fail_second_complete BEFORE DELETE ON queue_messages
                    WHEN OLD.message_id = 'fail-second'
                    BEGIN
                        SELECT RAISE(ABORT, 'simulated second settlement failure');
                    END;
                    """;
                trigger.ExecuteNonQuery();
            }

            byte[] transaction = TxnId(await client.DeclareAsync());
            fixture.Transactions.StageSettlement(
                handle,
                transaction,
                queue,
                lockedFirst.LockToken!,
                new TransactionalState
                {
                    TxnId = new ArraySegment<byte>(transaction),
                    Outcome = new Rejected
                    {
                        Error = new Error
                        {
                            Condition = AmqpErrorCode.InternalError,
                            Description = "bad message",
                            Info = new Fields
                            {
                                [new AmqpSymbol("DeadLetterReason")] = "tx-reason",
                                [new AmqpSymbol("DeadLetterErrorDescription")] = "tx-desc",
                            },
                        },
                    },
                });
            fixture.Transactions.StageSettlement(
                handle,
                transaction,
                queue,
                lockedSecond.LockToken!,
                new TransactionalState
                {
                    TxnId = new ArraySegment<byte>(transaction),
                    Outcome = new Accepted(),
                });

            Rejected commit = Assert.IsType<Rejected>(await client.DischargeAsync(transaction, fail: false));
            Assert.Equal("amqp:internal-error", commit.Error!.Condition.ToString());

            QueueSnapshot snapshot = queue.Inspect();
            Assert.Equal(2, snapshot.Counts.Locked);
            MessageSnapshot restoredFirst = Assert.Single(snapshot.Messages, m => m.MessageId == "msg-1");
            Assert.Equal(MessageState.Locked, restoredFirst.State);
            Assert.Null(restoredFirst.DeadLetterReason);
            Assert.Null(restoredFirst.DeadLetterDescription);
            Assert.NotNull(queue.RenewLock(lockedFirst.LockToken!));
            Assert.NotNull(queue.RenewLock(lockedSecond.LockToken!));
            Assert.Equal(prepopulateDeadLetterQueue ? 1 : 0, queue.DeadLetterQueue.Inspect(maxMessages: 0).Counts.Total);

            FieldInfo activeField = typeof(MessageQueue).GetField("_activeCheckpoints", BindingFlags.Instance | BindingFlags.NonPublic)!;
            Assert.Null(activeField.GetValue(queue));
            Assert.Null(activeField.GetValue(queue.DeadLetterQueue));

            // Drop trigger and confirm msg-1 and msg-2 settle cleanly with original locks.
            using (var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Pooling = false,
            }.ToString()))
            {
                database.Open();
                using SqliteCommand drop = database.CreateCommand();
                drop.CommandText = "DROP TRIGGER fail_second_complete;";
                drop.ExecuteNonQuery();
            }

            Assert.Equal(SettlementResult.Success, queue.Complete(lockedFirst.LockToken!));
            Assert.Equal(SettlementResult.Success, queue.Complete(lockedSecond.LockToken!));
            Assert.Equal(0, queue.Inspect(maxMessages: 0).Counts.Total);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static byte[] TxnId(Declared declared)
    {
        ArraySegment<byte> segment = declared.TxnId;
        byte[] copy = new byte[segment.Count];
        segment.AsSpan().CopyTo(copy);
        return copy;
    }

    private static BrokerMessage Decode(string body, string id) =>
        AmqpMessageCodec.DecodeSingle(TransactionTestClient.CreateDataMessage(body, id));

    private static string ReadBody(ReceivedMessage message)
    {
        AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(message.Payload);
        return System.Text.Encoding.UTF8.GetString(envelope.Body.DataBytes.Span);
    }
}

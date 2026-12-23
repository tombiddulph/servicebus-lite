using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transactions;
using ServiceBusLite.Native.Transport;
using Xunit;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite.Native.Tests;

public sealed class TransactionLimitsTests
{
    [Fact]
    public async Task Staged_operation_and_delivery_limits_fault_transaction_without_partial_commit()
    {
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5),
        });
        using var fixture = TransactionListenerFixture.Start(registry => registry.Register("orders", queue));
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("orders");
        NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        Assert.True(fixture.Registry.TryGet("orders", out NativeEntityBinding binding));

        byte[] transaction = TxnId(await client.DeclareAsync());
        for (int index = 0; index < NativeTransactions.MaxStagedOperationsPerTransaction; index++)
        {
            fixture.Transactions.StageSend(
                handle, transaction, binding, [Decode($"staged-{index}", $"operation-{index}")]);
        }

        AmqpException operationLimit = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSend(
                handle, transaction, binding, [Decode("overlimit", "operation-overlimit")]));
        Assert.Equal("amqp:resource-limit-exceeded", operationLimit.Error.Condition.ToString());

        Rejected commit = Assert.IsType<Rejected>(await client.DischargeAsync(transaction, fail: false));
        Assert.Equal("amqp:resource-limit-exceeded", commit.Error!.Condition.ToString());
        Assert.Equal(0, queue.Inspect().Counts.Active);

        byte[] retry = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSend(
            handle, retry, binding, [Decode("retried", "operation-overlimit"), Decode("prior", "operation-0")]);
        Assert.IsType<Accepted>(await client.DischargeAsync(retry, fail: false));
        Assert.Equal(2, queue.Inspect().Counts.Active);

        byte[] batch = TxnId(await client.DeclareAsync());
        List<BrokerMessage> overDelivery = [.. Enumerable
            .Range(0, NativeTransactions.MaxStagedDeliveriesPerTransaction + 1)
            .Select(index => Decode($"batch-{index}", $"delivery-{index}"))];
        AmqpException deliveryLimit = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSend(handle, batch, binding, overDelivery));
        Assert.Equal("amqp:resource-limit-exceeded", deliveryLimit.Error.Condition.ToString());
        Rejected batchCommit = Assert.IsType<Rejected>(await client.DischargeAsync(batch, fail: false));
        Assert.Equal("amqp:resource-limit-exceeded", batchCommit.Error!.Condition.ToString());
        Assert.Equal(2, queue.Inspect().Counts.Active);
    }

    [Fact]
    public async Task Staged_byte_limit_faults_without_partial_commit_or_duplicate_consumption()
    {
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5),
        });
        using var fixture = TransactionListenerFixture.Start(registry => registry.Register("orders", queue));
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("orders");
        NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        Assert.True(fixture.Registry.TryGet("orders", out NativeEntityBinding binding));

        byte[] transaction = TxnId(await client.DeclareAsync());
        for (int index = 0; index < 16; index++)
        {
            fixture.Transactions.StageSend(
                handle, transaction, binding, [DecodeLarge($"byte-{index}")]);
        }

        AmqpException byteLimit = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSend(handle, transaction, binding, [DecodeLarge("byte-overlimit")]));
        Assert.Equal("amqp:resource-limit-exceeded", byteLimit.Error.Condition.ToString());
        Rejected commit = Assert.IsType<Rejected>(await client.DischargeAsync(transaction, fail: false));
        Assert.Equal("amqp:resource-limit-exceeded", commit.Error!.Condition.ToString());
        Assert.Equal(0, queue.Inspect().Counts.Active);

        byte[] retry = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSend(
            handle, retry, binding,
            [
                Decode("byte-retried", "byte-overlimit"),
                Decode("byte-prior-retried", "byte-0"),
            ]);
        Assert.IsType<Accepted>(await client.DischargeAsync(retry, fail: false));
        Assert.Equal(2, queue.Inspect().Counts.Active);
    }

    [Fact]
    public async Task Staged_settlement_operation_limit_faults_without_partial_settlement()
    {
        using var source = new MessageQueue("source");
        using var fixture = TransactionListenerFixture.Start(registry => registry.Register("source", source));
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("source");
        NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);

        var tokens = new List<string>();
        for (int index = 0; index < NativeTransactions.MaxStagedOperationsPerTransaction + 1; index++)
        {
            source.Enqueue(Decode($"message-{index}", $"message-{index}"));
            tokens.Add(source.Receive(ReceiveMode.PeekLock)!.LockToken!);
        }

        byte[] transaction = TxnId(await client.DeclareAsync());
        for (int index = 0; index < NativeTransactions.MaxStagedOperationsPerTransaction; index++)
        {
            fixture.Transactions.StageSettlement(
                handle,
                transaction,
                source,
                tokens[index],
                new TransactionalState
                {
                    TxnId = new ArraySegment<byte>(transaction),
                    Outcome = new Accepted(),
                });
        }

        AmqpException overLimit = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSettlement(
                handle,
                transaction,
                source,
                tokens[^1],
                new TransactionalState
                {
                    TxnId = new ArraySegment<byte>(transaction),
                    Outcome = new Accepted(),
                }));
        Assert.Equal("amqp:resource-limit-exceeded", overLimit.Error.Condition.ToString());

        Rejected commit = Assert.IsType<Rejected>(await client.DischargeAsync(transaction, fail: false));
        Assert.Equal("amqp:resource-limit-exceeded", commit.Error!.Condition.ToString());
        Assert.Equal(0, source.Inspect().Counts.Active);
        Assert.Equal(
            NativeTransactions.MaxStagedOperationsPerTransaction + 1,
            source.Inspect().Counts.Locked);

        foreach (string token in tokens)
        {
            Assert.Equal(SettlementResult.Success, source.Complete(token));
        }

        Assert.Equal(0, source.Inspect().Counts.Total);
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

    private static BrokerMessage DecodeLarge(string id) =>
        AmqpMessageCodec.DecodeSingle(AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties { MessageId = id, FieldMask = 0x1 },
            Body = AmqpBody.FromData([new byte[250 * 1024]]),
        }));
}

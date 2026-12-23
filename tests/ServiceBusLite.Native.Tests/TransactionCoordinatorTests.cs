using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transactions;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class TransactionCoordinatorTests
{
    [Fact]
    public async Task Coordinator_declares_discharges_and_bounds_pending_transactions_per_connection()
    {
        using var fixture = TransactionListenerFixture.Start(_ => { });
        await using var owner = await TransactionTestClient.ConnectAsync(fixture.Port);
        await using var other = await TransactionTestClient.ConnectAsync(fixture.Port);

        var transactions = new List<byte[]>();
        for (int index = 0; index < NativeTransactions.MaxPendingTransactionsPerConnection; index++)
        {
            Declared declared = await owner.DeclareAsync();
            byte[] id = TxnId(declared);
            Assert.NotEmpty(id);
            transactions.Add(id);
        }

        Assert.Equal(
            NativeTransactions.MaxPendingTransactionsPerConnection,
            transactions.Select(Convert.ToHexString).Distinct(StringComparer.Ordinal).Count());

        Rejected rejected = Assert.IsType<Rejected>(await owner.SendCommandAsync(49UL, [null]));
        Assert.Equal("amqp:resource-limit-exceeded", rejected.Error!.Condition.ToString());

        Declared otherDeclared = await other.DeclareAsync();
        Assert.NotEmpty(TxnId(otherDeclared));

        Assert.IsType<Accepted>(await owner.DischargeAsync(transactions[0], fail: true));
        Declared replacement = await owner.DeclareAsync();
        Assert.NotEmpty(TxnId(replacement));

        foreach (byte[] txnId in transactions.Skip(1).Append(TxnId(replacement)))
        {
            Assert.IsType<Accepted>(await owner.DischargeAsync(txnId, fail: true));
        }

        Assert.IsType<Accepted>(await other.DischargeAsync(TxnId(otherDeclared), fail: true));
        await TransactionTestClient.WaitUntilAsync(
            () => fixture.Transactions.PendingTransactionCount == 0,
            "pending transaction count to return to zero");
    }

    [Fact]
    public async Task Coordinator_rejects_invalid_commands_global_ids_and_unknown_transactions()
    {
        using var fixture = TransactionListenerFixture.Start(_ => { });
        await using var owner = await TransactionTestClient.ConnectAsync(fixture.Port);
        await using var other = await TransactionTestClient.ConnectAsync(fixture.Port);

        byte[] first = TxnId(await owner.DeclareAsync());
        await owner.CloseCoordinatorAsync();
        SendingAmqpLink replacement = await owner.OpenReplacementCoordinatorAsync();

        Rejected stale = Assert.IsType<Rejected>(
            await TransactionTestClient.SendCommandAsync(replacement, 50UL, [first, false]));
        Assert.Equal("amqp:transaction:unknown-id", stale.Error!.Condition.ToString());

        Declared second = Assert.IsType<Declared>(
            await TransactionTestClient.SendCommandAsync(replacement, 49UL, [null]));
        byte[] secondId = TxnId(second);

        Rejected global = Assert.IsType<Rejected>(
            await TransactionTestClient.SendCommandAsync(replacement, 49UL, ["global-id"]));
        Assert.Equal("amqp:not-implemented", global.Error!.Condition.ToString());

        Rejected missing = Assert.IsType<Rejected>(
            await TransactionTestClient.SendCommandAsync(replacement, 50UL, [null, false]));
        Assert.Equal("amqp:invalid-field", missing.Error!.Condition.ToString());
        Assert.Equal("The transaction identifier is required.", missing.Error.Description);

        Rejected malformedDescriptor = Assert.IsType<Rejected>(
            await TransactionTestClient.SendCommandAsync(replacement, 99UL, [null]));
        Assert.Equal("amqp:invalid-field", malformedDescriptor.Error!.Condition.ToString());

        Rejected malformedBody = Assert.IsType<Rejected>(
            await TransactionTestClient.SendRawBodyAsync(replacement, AmqpMessageCodec.Encode(new AmqpMessageContent
            {
                Body = AmqpBody.FromData(["not-a-command"u8.ToArray()]),
            })));
        Assert.Equal("amqp:invalid-field", malformedBody.Error!.Condition.ToString());

        Rejected wrongConnection = Assert.IsType<Rejected>(await other.DischargeAsync(secondId, fail: false));
        Assert.Equal("amqp:transaction:unknown-id", wrongConnection.Error!.Condition.ToString());

        Assert.IsType<Accepted>(
            await TransactionTestClient.SendCommandAsync(replacement, 50UL, [secondId, true]));
        Rejected reused = Assert.IsType<Rejected>(
            await TransactionTestClient.SendCommandAsync(replacement, 50UL, [secondId, true]));
        Assert.Equal("amqp:transaction:unknown-id", reused.Error!.Condition.ToString());
    }

    [Fact]
    public async Task Closing_coordinator_link_rolls_back_its_work_and_releases_slots_without_touching_other_links()
    {
        using var queue = new MessageQueue("destination");
        using var fixture = TransactionListenerFixture.Start(registry => registry.Register("destination", queue));
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("destination");
        NativeLinkHandle handle = await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        long connectionId = handle.ConnectionId;
        Assert.True(fixture.Registry.TryGet("destination", out NativeEntityBinding binding));

        byte[] first = TxnId(await client.DeclareAsync());
        Broker.Message message = AmqpMessageCodec.DecodeSingle(TransactionTestClient.CreateDataMessage("staged"));
        fixture.Transactions.StageSend(handle, first, binding, [message]);
        await TransactionTestClient.WaitUntilAsync(
            () => fixture.Transactions.PendingTransactionCountForConnection(connectionId) == 1,
            "staged transaction");

        SendingAmqpLink secondCoordinator = await client.OpenReplacementCoordinatorAsync();
        byte[] survivor = TxnId(await TransactionTestClient.SendCommandAsync(secondCoordinator, 49UL, [null]));

        await client.CloseCoordinatorAsync();
        await TransactionTestClient.WaitUntilAsync(
            () => fixture.Transactions.PendingTransactionCountForConnection(connectionId) == 1,
            "owner link transactions to roll back");
        Assert.Empty(queue.Peek());

        Rejected rolledBack = Assert.IsType<Rejected>(
            await TransactionTestClient.SendCommandAsync(secondCoordinator, 50UL, [first, false]));
        Assert.Equal("amqp:transaction:unknown-id", rolledBack.Error!.Condition.ToString());

        Assert.IsType<Accepted>(
            await TransactionTestClient.SendCommandAsync(secondCoordinator, 50UL, [survivor, true]));

        var fresh = new List<byte[]>();
        for (int index = 0; index < NativeTransactions.MaxPendingTransactionsPerConnection; index++)
        {
            fresh.Add(TxnId(await TransactionTestClient.SendCommandAsync(secondCoordinator, 49UL, [null])));
        }

        foreach (byte[] txnId in fresh)
        {
            Assert.IsType<Accepted>(
                await TransactionTestClient.SendCommandAsync(secondCoordinator, 50UL, [txnId, true]));
        }
    }

    private static byte[] TxnId(Declared declared)
    {
        ArraySegment<byte> segment = declared.TxnId;
        byte[] copy = new byte[segment.Count];
        segment.AsSpan().CopyTo(copy);
        return copy;
    }

    private static byte[] TxnId(Outcome outcome) => TxnId(Assert.IsType<Declared>(outcome));
}

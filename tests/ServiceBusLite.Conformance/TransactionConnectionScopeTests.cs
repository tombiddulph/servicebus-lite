using System.Net;
using System.Net.Sockets;
using Amqp;
using Amqp.Framing;
using Amqp.Transactions;
using Azure.Messaging.ServiceBus;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class TransactionConnectionScopeTests
{
    [Fact]
    public async Task Staged_operations_and_discharge_are_scoped_to_the_declaring_connection()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;

        using var owner = await TransactionRawClient.ConnectAsync(port);
        using var other = await TransactionRawClient.ConnectAsync(port);

        var ownerTransaction = Assert.IsType<Declared>(await owner.SendCommandAsync(new Declare())).TxnId;
        Assert.NotEmpty(ownerTransaction);
        Assert.IsType<Accepted>(await owner.SendTransactedAsync("orders", ownerTransaction, "owner-message"));

        // Another connection cannot stage work or discharge a transaction declared by the owner.
        var rejectedSend = Assert.IsType<Rejected>(
            await other.SendTransactedAsync("orders", ownerTransaction, "stolen-message"));
        Assert.Equal(ErrorCode.TransactionUnknownId, rejectedSend.Error.Condition.ToString());
        var rejectedDischarge = Assert.IsType<Rejected>(await other.DischargeAsync(ownerTransaction, false));
        Assert.Equal(ErrorCode.TransactionUnknownId, rejectedDischarge.Error.Condition.ToString());

        // A separate transaction on the other connection has its own identity and staged work.
        var otherTransaction = Assert.IsType<Declared>(await other.SendCommandAsync(new Declare())).TxnId;
        Assert.NotEqual(Convert.ToHexString(ownerTransaction), Convert.ToHexString(otherTransaction));
        Assert.IsType<Accepted>(await other.SendTransactedAsync("orders", otherTransaction, "other-message"));

        Assert.IsType<Accepted>(await owner.DischargeAsync(ownerTransaction, false));
        Assert.IsType<Accepted>(await other.DischargeAsync(otherTransaction, false));

        var rejectedReuse = Assert.IsType<Rejected>(
            await other.SendTransactedAsync("orders", ownerTransaction, "reused-id"));
        Assert.Equal(ErrorCode.TransactionUnknownId, rejectedReuse.Error.Condition.ToString());

        await using var client = new ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(5) }
            });
        await using var receiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        var received = await TransactionDeliveries.ReceiveAsync(receiver, 2, ct);
        Assert.Equal(["other-message", "owner-message"], received.Select(message => message.Body.ToString()).Order());
        foreach (var message in received)
        {
            await receiver.CompleteMessageAsync(message, ct);
        }

        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

internal static class TransactionDeliveries
{
    public static async Task<IReadOnlyList<ServiceBusReceivedMessage>> ReceiveAsync(
        ServiceBusReceiver receiver, int count, CancellationToken ct = default)
    {
        // maxMessages is an upper bound. A committed transaction can span SDK batches.
        var started = System.Diagnostics.Stopwatch.StartNew();
        var messages = new List<ServiceBusReceivedMessage>(count);
        while (messages.Count < count)
        {
            var remaining = TimeSpan.FromSeconds(5) - started.Elapsed;
            if (remaining <= TimeSpan.Zero)
            {
                break;
            }

            var batch = await receiver.ReceiveMessagesAsync(count - messages.Count, remaining, ct);
            if (batch.Count == 0)
            {
                break;
            }

            messages.AddRange(batch);
        }
        Assert.Equal(count, messages.Count);
        return messages;
    }
}

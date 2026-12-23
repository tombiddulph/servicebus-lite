using System.Collections.Concurrent;
using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class LifecycleParityTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Expired_lock_token_cannot_renew_or_settle_redelivery(bool durable)
    {
        var directory = durable ? Directory.CreateTempSubdirectory("servicebus-lite-") : null;

        try
        {
            var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
            var options = new QueueOptions { LockDuration = TimeSpan.FromSeconds(5) };
            using var queue = durable
                ? new MessageQueue("q", Path.Combine(directory!.FullName, "queues.db"), options, clock)
                : new MessageQueue("q", options, clock);
            queue.Enqueue(MessageHelpers.New());
            var firstDelivery = queue.Receive(ReceiveMode.PeekLock);
            Assert.NotNull(firstDelivery);

            clock.Advance(options.LockDuration - TimeSpan.FromTicks(1));
            Assert.Null(queue.Receive(ReceiveMode.PeekLock));
            clock.Advance(TimeSpan.FromTicks(1));
            Assert.Null(queue.RenewLock(firstDelivery.LockToken!));

            var attempts = new ConcurrentBag<ReceivedMessage?>();
            Parallel.Invoke(
                () => attempts.Add(queue.Receive(ReceiveMode.PeekLock)),
                () => attempts.Add(queue.Receive(ReceiveMode.PeekLock)));
            var redelivery = Assert.Single(attempts.OfType<ReceivedMessage>());
            Assert.Equal(2, redelivery.DeliveryCount);
            Assert.NotEqual(firstDelivery.LockToken, redelivery.LockToken);
            Assert.Equal(SettlementResult.LockLost, queue.Complete(firstDelivery.LockToken!));
            Assert.Equal(0, queue.Count);
            DateTimeOffset? renewed = null;
            SettlementResult? settled = null;
            clock.Advance(TimeSpan.FromSeconds(1));
            Parallel.Invoke(
                () => renewed = queue.RenewLock(redelivery.LockToken!),
                () => settled = queue.Complete(redelivery.LockToken!));
            Assert.Equal(SettlementResult.Success, settled);
            if (renewed is not null)
            {
                Assert.Equal(clock.GetUtcNow() + options.LockDuration, renewed);
            }

            Assert.Null(queue.RenewLock(redelivery.LockToken!));
            Assert.Equal(0, queue.Count);
        }
        finally
        {
            directory?.Delete(recursive: true);
        }
    }
}

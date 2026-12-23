using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class NativeQueuesTests
{
    private static QueueMetadata Queue(string status = "Active") => new("Orders",
        $"""<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>{status}</Status></QueueDescription>""");

    [Fact]
    public void Metadata_updates_preserve_generation_and_delete_recreate_invalidates_old_handles()
    {
        using var metadata = new QueueMetadataStore();
        using var queues = new NativeQueues(metadata, TimeProvider.System);
        Assert.True(metadata.TryAdd(Queue()));
        Assert.True(queues.Registry.TryGet("orders", out var original));
        Assert.True(metadata.TryUpdate(Queue("SendDisabled")));
        Assert.True(queues.Registry.IsCurrent(original));
        Assert.False(original.CanSend);
        Assert.True(original.CanReceive);
        Assert.True(metadata.TryRemove("ORDERS"));
        Assert.True(metadata.TryAdd(Queue()));
        Assert.False(queues.Registry.IsCurrent(original));
        Assert.True(queues.Registry.TryGet("orders", out var current));
        Assert.True(current.CanSend);
        Assert.NotEqual(original.Generation, current.Generation);
        Assert.Throws<ObjectDisposedException>(() => original.Queue.Enqueue(new Message()));
    }

    [Fact]
    public void Reopen_keeps_wire_bytes_and_committed_delete_removes_old_generation()
    {
        var sandbox = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Combine(sandbox.FullName, "store.db");
            byte[] wire = [0x00, 0x53, 0x75, 0xa0, 1, 42];
            using (var metadata = new QueueMetadataStore(path))
            {
                Assert.True(metadata.TryAdd(Queue()));
                using var queues = new NativeQueues(metadata, TimeProvider.System);
                Assert.True(queues.Registry.TryGet("orders", out var binding));
                binding.Queue.Enqueue(new Message { Payload = wire });
            }
            using (var metadata = new QueueMetadataStore(path))
            using (var queues = new NativeQueues(metadata, TimeProvider.System))
            {
                Assert.True(queues.Registry.TryGet("orders", out var binding));
                Assert.Equal(wire, Assert.Single(binding.Queue.Peek(1)).Payload);
                Assert.True(metadata.TryRemove("orders"));
                Assert.True(metadata.TryAdd(Queue()));
                Assert.True(queues.Registry.TryGet("orders", out var empty));
                Assert.Empty(empty.Queue.Peek(1));
            }
        }
        finally { sandbox.Delete(recursive: true); }
    }
}

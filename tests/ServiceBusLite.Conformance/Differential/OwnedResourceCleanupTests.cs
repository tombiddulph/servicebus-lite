using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Differential;

public sealed class OwnedResourceCleanupTests
{
    [Fact]
    public async Task Failed_creates_are_not_owned_and_never_trigger_deletes()
    {
        Exception[] failures =
        [
            new ServiceBusException("conflict", ServiceBusFailureReason.MessagingEntityAlreadyExists, "existing", null),
            new TimeoutException("ambiguous timeout"),
            new OperationCanceledException("ambiguous cancellation"),
            new InvalidOperationException("failed creation")
        ];

        foreach (var failure in failures)
        {
            foreach (var topic in new[] { false, true })
            {
                var admin = new FakeAdmin();
                if (topic)
                {
                    admin.TopicCreateFailure = failure;
                }
                else
                {
                    admin.QueueCreateFailure = failure;
                }

                var target = DifferentialTarget.CreateReferenceForTest(ReferenceTargetKind.Azure, admin);

                var thrown = topic
                    ? await Record.ExceptionAsync(() => target.CreateTopicAsync("failed", CancellationToken.None))
                    : await Record.ExceptionAsync(() => target.CreateQueueAsync(
                        "failed", configure: null, CancellationToken.None));
                Assert.Same(failure, thrown);
                Assert.Empty(admin.DeleteSequence);
                await target.DisposeAsync();
                Assert.Empty(admin.DeleteSequence);
                Assert.True(admin.Disposed);
            }
        }
    }

    [Fact]
    public async Task Only_confirmed_creates_are_cleaned_up_in_reverse_creation_order()
    {
        var admin = new FakeAdmin();
        var target = DifferentialTarget.CreateReferenceForTest(ReferenceTargetKind.MicrosoftEmulator, admin);
        var queue = await target.CreateQueueAsync("queue", configure: null, CancellationToken.None);
        var topic = await target.CreateTopicAsync("topic", CancellationToken.None);

        admin.QueueCreateFailure = new ServiceBusException(
            "conflict", ServiceBusFailureReason.MessagingEntityAlreadyExists, "existing", null);
        var failed = await Record.ExceptionAsync(
            () => target.CreateQueueAsync("not-owned", configure: null, CancellationToken.None));
        Assert.IsType<ServiceBusException>(failed);
        admin.QueueCreateFailure = null;
        admin.TopicCreateFailure = new TimeoutException("ambiguous timeout");
        var ambiguous = await Record.ExceptionAsync(() => target.CreateTopicAsync("ambiguous", CancellationToken.None));
        Assert.IsType<TimeoutException>(ambiguous);
        Assert.Equal([queue], admin.CreatedQueues);
        Assert.Equal([topic], admin.CreatedTopics);

        await target.DisposeAsync();
        Assert.Equal([$"topic:{topic}", $"queue:{queue}"], admin.DeleteSequence);
        Assert.DoesNotContain(admin.DeleteSequence, entry => entry.Contains("not-owned", StringComparison.Ordinal));
        Assert.DoesNotContain(admin.DeleteSequence, entry => entry.Contains("ambiguous", StringComparison.Ordinal));
    }

    private sealed class FakeAdmin : IDifferentialAdmin
    {
        public Exception? QueueCreateFailure { get; set; }
        public Exception? TopicCreateFailure { get; set; }
        public List<string> CreatedQueues { get; } = [];
        public List<string> CreatedTopics { get; } = [];
        public List<string> DeleteSequence { get; } = [];
        public bool Disposed { get; private set; }

        public Task CreateQueueAsync(CreateQueueOptions options, CancellationToken cancellationToken)
        {
            if (QueueCreateFailure is { } failure)
            {
                return Task.FromException(failure);
            }

            CreatedQueues.Add(options.Name);
            return Task.CompletedTask;
        }

        public Task CreateTopicAsync(CreateTopicOptions options, CancellationToken cancellationToken)
        {
            if (TopicCreateFailure is { } failure)
            {
                return Task.FromException(failure);
            }

            CreatedTopics.Add(options.Name);
            return Task.CompletedTask;
        }

        public Task CreateSubscriptionAsync(
            CreateSubscriptionOptions options,
            CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<bool> HasQueuesAsync(CancellationToken cancellationToken) => Task.FromResult(false);

        public Task<bool> HasTopicsAsync(CancellationToken cancellationToken) => Task.FromResult(false);

        public Task DeleteQueueAsync(string name, CancellationToken cancellationToken)
        {
            DeleteSequence.Add($"queue:{name}");
            return Task.CompletedTask;
        }

        public Task DeleteTopicAsync(string name, CancellationToken cancellationToken)
        {
            DeleteSequence.Add($"topic:{name}");
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            Disposed = true;
            return ValueTask.CompletedTask;
        }
    }
}

using Azure.Messaging.ServiceBus;
using Xunit;
using Xunit.Sdk;

namespace ServiceBusLite.Conformance;

public sealed class OfficialSdkReferenceQueueTests
{
    [OfficialReferenceFact]
    public async Task Official_sdk_batches_and_redelivers_messages_on_an_opt_in_reference_queue()
    {
        var connectionString = Environment.GetEnvironmentVariable("SERVICEBUS_REFERENCE_CONNECTION_STRING");
        var queue = Environment.GetEnvironmentVariable("SERVICEBUS_REFERENCE_QUEUE");

        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await using var client = new ServiceBusClient(connectionString, new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });
            await using var sender = client.CreateSender(queue);
            await using var receiver = client.CreateReceiver(queue);

            if (await receiver.PeekMessageAsync(cancellationToken: timeout.Token) is not null)
            {
                throw new XunitException("Reference queue is not empty; no messages were sent or settled.");
            }

            var tag = Guid.NewGuid().ToString("N");
            var body = $"servicebus-lite-reference:{tag}";
            var messageIds = new[] { $"{tag}-1", $"{tag}-2" };
            using var batch = await sender.CreateMessageBatchAsync(timeout.Token);
            foreach (var messageId in messageIds)
            {
                Assert.True(batch.TryAddMessage(new ServiceBusMessage(body) { MessageId = messageId }));
            }

            await sender.SendMessagesAsync(batch, timeout.Token);
            var remaining = messageIds.ToHashSet(StringComparer.Ordinal);
            var received = new List<ServiceBusReceivedMessage>(messageIds.Length);
            foreach (var _ in messageIds)
            {
                var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), timeout.Token);
                if (message is null || !remaining.Remove(message.MessageId) || message.Body.ToString() != body)
                {
                    throw new XunitException("Reference queue returned missing or unexpected messages; no received messages were settled.");
                }

                received.Add(message);
            }

            var abandoned = received[0];
            await receiver.AbandonMessageAsync(abandoned, cancellationToken: timeout.Token);
            var redelivery = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), timeout.Token);
            if (redelivery is null || redelivery.MessageId != abandoned.MessageId ||
                redelivery.Body.ToString() != body || redelivery.DeliveryCount != abandoned.DeliveryCount + 1)
            {
                throw new XunitException("Reference queue did not redeliver the abandoned tagged message; no received messages were completed.");
            }

            await receiver.CompleteMessageAsync(redelivery, timeout.Token);
            await receiver.CompleteMessageAsync(received[1], timeout.Token);
        }
        catch (XunitException)
        {
            throw;
        }
        catch (Exception)
        {
            throw new XunitException("Official SDK reference scenario failed; SDK details are withheld to avoid printing endpoint or credentials.");
        }
    }
}

public sealed class OfficialReferenceFactAttribute : FactAttribute
{
    public OfficialReferenceFactAttribute()
    {
        if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("SERVICEBUS_REFERENCE_CONNECTION_STRING")) ||
            string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("SERVICEBUS_REFERENCE_QUEUE")) ||
            !string.Equals(Environment.GetEnvironmentVariable("SERVICEBUS_REFERENCE_ALLOW_DEDICATED_QUEUE"), "YES", StringComparison.Ordinal))
        {
            Skip = "Set SERVICEBUS_REFERENCE_CONNECTION_STRING, SERVICEBUS_REFERENCE_QUEUE, and SERVICEBUS_REFERENCE_ALLOW_DEDICATED_QUEUE=YES to run against an authorized empty dedicated queue.";
        }
    }
}

using System.Text;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;

namespace ServiceBusLite;

internal sealed partial class NativeReader
{
    private const string DeadLetterReasonProperty = "DeadLetterReason";
    private const string DeadLetterErrorDescriptionProperty = "DeadLetterErrorDescription";
    private static readonly UTF8Encoding StrictUtf8Search = new(false, true);

    public Task<MessageSearchPage> SearchMessagesAsync(
        MessageSearchQuery query,
        long fromSequence,
        CancellationToken cancellationToken)
    {
        if (query is null || fromSequence < 0 || query.Sequence is <= 0 || query.DeliveryCount < 0 ||
            query.EnqueuedFrom >= query.EnqueuedBefore || (query.PropertyName is null) != (query.Property is null) ||
            query.PropertyName is "" || query.BodyContains is { Length: 0 or > 256 })
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Invalid search filters.");
        }

        bool checkProperty = query.PropertyName is not null && query.Property is not null;
        bool checkBody = query.BodyContains is not null;
        bool needDetail = checkProperty || checkBody;

        byte[]? utf8PropertyName = checkProperty ? Encoding.UTF8.GetBytes(query.PropertyName!) : null;
        Func<object?, bool>? propertyMatches = null;
        if (checkProperty)
        {
            PropertyValue expected = query.Property!;
            propertyMatches = value => ManagementEnvelope.Property(value) == expected;
        }

        bool hasValidTerm = false;
        byte[]? utf8Term = null;
        if (checkBody)
        {
            try
            {
                utf8Term = StrictUtf8Search.GetBytes(query.BodyContains!);
                hasValidTerm = true;
            }
            catch (EncoderFallbackException)
            {
                hasValidTerm = false;
            }
        }

        MessageSearchPage result = WithBroker(() =>
        {
            MessageQueue queue = Resolve(query.Entity, query.Subqueue);
            using QueueLockScope queueScope = LockForwardingClosure(queue);

            var matches = new List<MessageSummary>();
            int scanned = 0, details = 0, nonText = 0, oversized = 0;
            long? resume = null;
            bool exact = query.Sequence.HasValue;
            long start = query.Sequence ?? fromSequence;

            try
            {
                queue.ScanForSearch(start, exact, (sequenceNumber, state, deliveryCount, enqueuedTime,
                    expiresAt, lockedUntil, scheduledFor, message) =>
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (scanned == MessageSearchOperations.MaxScanned ||
                        matches.Count == MessageSearchOperations.MaxResults ||
                        details == MessageSearchOperations.MaxDetails)
                    {
                        resume = exact ? null : sequenceNumber;
                        return MessageQueue.SearchScanDecision.Stop;
                    }

                    scanned++;
                    if (!MatchesHeaders(query, sequenceNumber, enqueuedTime, deliveryCount, message))
                    {
                        return MessageQueue.SearchScanDecision.Continue;
                    }

                    if (needDetail)
                    {
                        details++;
                        bool inspectPropertyInEnvelope = checkProperty;
                        if (checkProperty)
                        {
                            if (query.PropertyName == DeadLetterReasonProperty && message.DeadLetterReason is { } reason)
                            {
                                if (new PropertyValue("string", reason) != query.Property)
                                {
                                    return MessageQueue.SearchScanDecision.Continue;
                                }

                                inspectPropertyInEnvelope = false;
                            }
                            else if (query.PropertyName == DeadLetterErrorDescriptionProperty &&
                                message.DeadLetterReason is not null &&
                                message.DeadLetterDescription is { } description)
                            {
                                if (new PropertyValue("string", description) != query.Property)
                                {
                                    return MessageQueue.SearchScanDecision.Continue;
                                }

                                inspectPropertyInEnvelope = false;
                            }
                        }

                        if (inspectPropertyInEnvelope || checkBody)
                        {
                            AmqpSearchBodyResult inspection;
                            try
                            {
                                inspection = AmqpMessageParser.InspectForSearch(
                                    message.PayloadMemory.Span,
                                    inspectPropertyInEnvelope,
                                    utf8PropertyName,
                                    propertyMatches,
                                    checkBody,
                                    hasValidTerm,
                                    utf8Term,
                                    MessageSearchOperations.MaxBodyBytes);
                            }
                            catch (Exception ex) when (ex is not (OutOfMemoryException or OperationCanceledException))
                            {
                                throw new ManagementException(ManagementError.Unavailable,
                                    "The stored message could not be decoded.");
                            }

                            switch (inspection)
                            {
                                case AmqpSearchBodyResult.Match:
                                    break;
                                case AmqpSearchBodyResult.NoMatch:
                                    return MessageQueue.SearchScanDecision.Continue;
                                case AmqpSearchBodyResult.NonText:
                                    nonText++;
                                    return MessageQueue.SearchScanDecision.Continue;
                                case AmqpSearchBodyResult.Oversized:
                                    oversized++;
                                    return MessageQueue.SearchScanDecision.Continue;
                            }
                        }
                    }

                    matches.Add(new MessageSummary(
                        new MessageKey(query.Entity, query.Subqueue, sequenceNumber),
                        (DeliveryState)state,
                        enqueuedTime,
                        deliveryCount,
                        message.PayloadMemory.Length,
                        message.MessageId,
                        message.CorrelationId,
                        message.Subject,
                        message.ContentType,
                        expiresAt,
                        lockedUntil,
                        scheduledFor,
                        message.DeadLetterReason));
                    return MessageQueue.SearchScanDecision.Continue;
                });
            }
            catch (ObjectDisposedException)
            {
                throw Stale();
            }

            return new MessageSearchPage(matches, resume, scanned, Stale: 0, nonText, oversized);
        }, cancellationToken);

        return Task.FromResult(result);
    }

    private static bool MatchesHeaders(
        MessageSearchQuery query,
        long sequenceNumber,
        DateTimeOffset enqueuedTime,
        int deliveryCount,
        Broker.Message message) =>
        (query.Sequence is null || sequenceNumber == query.Sequence) &&
        (query.MessageId is null || message.MessageId == query.MessageId) &&
        (query.CorrelationId is null || message.CorrelationId == query.CorrelationId) &&
        (query.Subject is null || message.Subject == query.Subject) &&
        (query.EnqueuedFrom is null || enqueuedTime >= query.EnqueuedFrom) &&
        (query.EnqueuedBefore is null || enqueuedTime < query.EnqueuedBefore) &&
        (query.DeliveryCount is null || deliveryCount == query.DeliveryCount) &&
        (query.ContentType is null || message.ContentType == query.ContentType) &&
        (query.DeadLetterReason is null || message.DeadLetterReason == query.DeadLetterReason);
}

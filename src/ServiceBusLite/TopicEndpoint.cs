
using Amqp;
using Amqp.Framing;
using Amqp.Listener;
using Amqp.Transactions;
using Amqp.Types;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using AmqpMessage = Amqp.Message;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite;
public sealed class TopicEndpoint : IMessageProcessor
{
    private static readonly Symbol PartitionKeySymbol = new("x-opt-partition-key");

    private sealed record TopicState(
        IReadOnlyList<(MessageQueue Queue, SubscriptionRouter Router)> Subscriptions,
        bool RequiresDuplicateDetection,
        TimeSpan DuplicateWindow,
        bool Deleted);

    private volatile TopicState _state;
    private readonly MessageQueue? _scheduled;
    private readonly Lock _sync = new();
    private readonly string _name;
    private readonly DuplicateHistory _duplicateHistory = new();
    private readonly TimeProvider _fallbackClock;
    private readonly AmqpHost? _host;

    public int Credit => 100;
    internal Lock SyncRoot => _sync;

    public TopicEndpoint(
        TopicConfiguration config,
        IReadOnlyDictionary<string, MessageQueue> subscriptions)
        : this(config, subscriptions, null, new SqlOptions())
    {
    }

    internal TopicEndpoint(
        TopicConfiguration config,
        IReadOnlyDictionary<string, MessageQueue> subscriptions,
        MessageQueue? scheduled,
        SqlOptions sqlOptions,
        AmqpHost? host = null)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(subscriptions);
        _name = config.Name;
        _scheduled = scheduled;
        _fallbackClock = scheduled?.Clock ?? subscriptions.Values.FirstOrDefault()?.Clock ?? TimeProvider.System;
        var (requiresDuplicateDetection, duplicateWindow) = DuplicateSettings(config);
        _host = host;
        _state = new(BuildSubscriptions(config, subscriptions, sqlOptions), requiresDuplicateDetection, duplicateWindow, false);
    }

    private static (bool Required, TimeSpan Window) DuplicateSettings(TopicConfiguration config)
    {
        var window = config.Properties.DuplicateDetectionHistoryTimeWindow ?? TimeSpan.FromMinutes(10);
        if (window <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(config), "Duplicate detection window must be positive.");
        }

        return (config.Properties.RequiresDuplicateDetection == true, window);
    }

    private DuplicateDetectionContext? DuplicateContext()
    {
        var state = _state;
        return state.RequiresDuplicateDetection
            ? new DuplicateDetectionContext(_scheduled?.DuplicateHistory ?? _duplicateHistory,
                (_scheduled?.Name ?? _name).ToUpperInvariant(), state.DuplicateWindow)
            : null;
    }

    internal void UpdateConfiguration(
        TopicConfiguration config,
        IReadOnlyDictionary<string, MessageQueue> subscriptions,
        Action commit,
        SqlOptions sqlOptions)
    {
        var routes = BuildSubscriptions(config, subscriptions, sqlOptions);
        var duplicate = DuplicateSettings(config);
        lock (_sync)
        {
            // Keep the old routes and queues usable if the metadata transaction fails.
            commit();
            _state = new(routes, duplicate.Required, duplicate.Window, _state.Deleted);
        }
    }

    internal void MarkDeleted()
    {
        lock (_sync)
        {
            _state = new([], false, _state.DuplicateWindow, true);
            _duplicateHistory.Clear();
            _scheduled?.DuplicateHistory.Clear();
        }
    }

    private sealed record PendingDuplicate(int Start, int Count, DuplicateDetectionContext Context,
        string MessageId, DateTimeOffset Now);

    private void PrepareStandalone(AmqpMessage message,
        List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> prepared,
        List<PendingDuplicate>? duplicates, ReadOnlyMemory<byte>? encoded = null)
    {
        var start = prepared.Count;
        PrepareSend(message, prepared, encoded);
        if (duplicates is null || DuplicateContext() is not { } context)
        {
            return;
        }

        var messageId = StringIdentifier(message.Properties?.GetMessageId());
        if (messageId is not null)
        {
            duplicates.Add(new(start, prepared.Count - start, context, messageId, _fallbackClock.GetUtcNow()));
        }
    }

    private static void ApplyStandaloneDuplicates(
        List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> prepared,
        IReadOnlyList<PendingDuplicate> duplicates)
    {
        var removed = 0;
        foreach (var duplicate in duplicates)
        {
            var expiresAt = duplicate.Context.Window >= DateTimeOffset.MaxValue - duplicate.Now
                ? DateTimeOffset.MaxValue
                : duplicate.Now + duplicate.Context.Window;
            if (duplicate.Context.History.TryAccept(duplicate.Context.Key, duplicate.MessageId,
                    duplicate.Now, expiresAt))
            {
                continue;
            }

            if (duplicate.Count == 0)
            {
                continue;
            }

            prepared.RemoveRange(duplicate.Start - removed, duplicate.Count);
            removed += duplicate.Count;
        }
    }

    private static (MessageQueue Queue, SubscriptionRouter Router)[] BuildSubscriptions(
        TopicConfiguration config,
        IReadOnlyDictionary<string, MessageQueue> subscriptions,
        SqlOptions sqlOptions)
    {
        var queues = subscriptions.ToDictionary(
            pair => pair.Key,
            pair => pair.Value,
            StringComparer.OrdinalIgnoreCase);
        return [.. config.Subscriptions.Select(subscription =>
        {
            if (!queues.TryGetValue(subscription.Name, out var queue))
            {
                throw new ArgumentException($"No queue was supplied for subscription '{subscription.Name}'.", nameof(subscriptions));
            }

            return (queue, SubscriptionRouter.FromConfiguration(subscription, sqlOptions));
        })];
    }

    public void Process(MessageContext messageContext)
    {
        if (messageContext.DeliveryState is TransactionalState transactional)
        {
            ProcessTransactional(messageContext, transactional);
            return;
        }

        lock (_sync)
        {
            if (_state.Deleted)
            {
                messageContext.Complete(new Error(ErrorCode.NotFound));
                return;
            }

            using var operation = Telemetry.StartOperation("publish", deferTrace: true, targetKind: "topic", targetIdentity: _name);
            ReadOnlyMemory<byte>? encoded = null;
            if (BatchDecoder.IsBatch(messageContext.Message))
            {
                if (messageContext.Message.Encode().Length > AmqpHost.MaxMessageSize)
                {
                    messageContext.Complete(new Error(AmqpHost.SizeExceeded));
                    return;
                }
            }
            else
            {
                try
                {
                    encoded = AmqpHost.EncodeSend(messageContext.Message);
                }
                catch (AmqpException ex) when (ex.Error.Condition == AmqpHost.SizeExceeded)
                {
                    messageContext.Complete(ex.Error);
                    return;
                }
            }
            try
            {
                var messages = BatchDecoder.Decode(messageContext.Message);
                operation?.StartTrace(batch: messages);

                var prepared = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>();
                var duplicates = _scheduled is null ? new List<PendingDuplicate>() : null;
                for (var index = 0; index < messages.Count; index++)
                {
                    PrepareStandalone(messages[index], prepared, duplicates, messages.Count == 1 ? encoded : null);
                }

                if (duplicates is not null)
                {
                    ApplyStandaloneDuplicates(prepared, duplicates);
                }

                MessageQueue.EnqueueBatch(prepared);
            }
            catch (AmqpException ex) when (ex.Error.Condition == AmqpHost.SizeExceeded ||
                ex.Error.Condition == "com.microsoft:entity-disabled")
            {
                messageContext.Complete(ex.Error);
                return;
            }
            catch (Microsoft.Data.Sqlite.SqliteException exception)
            {
                messageContext.Complete(AmqpStorageError.Create(exception));
                return;
            }
            catch (Exception ex) when (ex is InvalidDataException or AmqpException or ArgumentException or InvalidOperationException or InvalidCastException or ObjectDisposedException)
            {
                messageContext.Complete(new Error(ErrorCode.InvalidField));
                return;
            }
            messageContext.Complete();
            operation?.Succeed();
        }
    }

    private void ProcessTransactional(MessageContext messageContext, TransactionalState transactional)
    {
        using var operation = Telemetry.StartOperation("publish", deferTrace: true, targetKind: "topic", targetIdentity: _name);
        ReadOnlyMemory<byte>? encoded = null;
        if (BatchDecoder.IsBatch(messageContext.Message))
        {
            if (messageContext.Message.Encode().Length > AmqpHost.MaxMessageSize)
            {
                messageContext.Complete(new Error(AmqpHost.SizeExceeded));
                return;
            }
        }
        else
        {
            try
            {
                encoded = AmqpHost.EncodeSend(messageContext.Message);
            }
            catch (AmqpException ex) when (ex.Error.Condition == AmqpHost.SizeExceeded)
            {
                messageContext.Complete(ex.Error);
                return;
            }
        }

        try
        {
            if (_host is null)
            {
                throw new AmqpException(ErrorCode.NotAllowed, "Transactions are not enabled.");
            }

            var messages = BatchDecoder.Decode(messageContext.Message);
            operation?.StartTrace(batch: messages);
            _host.StageTopicSend(messageContext.Link.Session.Connection, transactional.TxnId, this, messages, encoded);
            AmqpHost.CompleteListenerMessage(messageContext, new TransactionalState
            {
                TxnId = transactional.TxnId,
                Outcome = new Accepted()
            });
            operation?.Succeed();
        }
        catch (AmqpException ex) when (ex.Error.Condition == AmqpHost.SizeExceeded ||
            ex.Error.Condition == "com.microsoft:entity-disabled")
        {
            messageContext.Complete(ex.Error);
        }
        catch (Microsoft.Data.Sqlite.SqliteException exception)
        {
            messageContext.Complete(AmqpStorageError.Create(exception));
        }
        catch (Exception ex) when (ex is InvalidDataException or AmqpException or ArgumentException or InvalidOperationException or InvalidCastException or ObjectDisposedException)
        {
            messageContext.Complete(new Error(ErrorCode.InvalidField));
        }
    }

    internal Error? ValidateTransactionalSend()
    {
        lock (_sync)
        {
            if (_state.Deleted)
            {
                return new Error(ErrorCode.NotFound) { Description = "The messaging entity could not be found." };
            }

            return _scheduled is { CanSend: false } ? AmqpHost.DisabledError() : null;
        }
    }

    internal IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> PrepareTransactionalSend(
        IReadOnlyList<AmqpMessage> messages, ReadOnlyMemory<byte>? preEncoded = null)
    {
        lock (_sync)
        {
            if (_state.Deleted)
            {
                throw new AmqpException(ErrorCode.NotFound, "The messaging entity could not be found.");
            }

            if (_scheduled is { CanSend: false })
            {
                throw new AmqpException(AmqpHost.DisabledError());
            }

            var prepared = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>();
            for (var index = 0; index < messages.Count; index++)
            {
                PrepareSend(messages[index], prepared, index == 0 ? preEncoded : null);
            }

            return prepared;
        }
    }

    internal void PublishDue()
    {
        lock (_sync)
        {
            PublishDueCore();
        }
    }

    internal bool TryPublishDue()
    {
        if (!_sync.TryEnter())
        {
            return false;
        }

        try
        {
            PublishDueCore();
            return true;
        }
        finally
        {
            _sync.Exit();
        }
    }

    private void PublishDueCore() => _scheduled?.PublishDue(pending =>
    {
        var bytes = pending.PayloadMemory;
        using var message = AmqpMessage.Decode(AmqpHost.ToByteBuffer(bytes));
        var prepared = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>();
        PrepareRoutes(message, bytes, prepared, null);
        return prepared;
    });

    internal void ProcessMessage(AmqpMessage message)
    {
        lock (_sync)
        {
            if (_state.Deleted)
            {
                throw new AmqpException(ErrorCode.NotFound, "Topic has been deleted.");
            }

            var prepared = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>();
            var duplicates = _scheduled is null ? new List<PendingDuplicate>() : null;
            PrepareStandalone(message, prepared, duplicates);
            if (duplicates is not null)
            {
                ApplyStandaloneDuplicates(prepared, duplicates);
            }

            MessageQueue.EnqueueBatch(prepared);
        }
    }

    private static IReadOnlyList<DuplicateCheck> BuildChecks(IReadOnlyList<DuplicateCheck>? baseChecks, DuplicateCheck? check)
    {
        if ((baseChecks is null || baseChecks.Count == 0) && check is null)
        {
            return [];
        }

        if (check is null)
        {
            return baseChecks!;
        }

        if (baseChecks is not null && baseChecks.Any(existing => existing.Context.Key == check.Context.Key))
        {
            return baseChecks;
        }

        var result = new DuplicateCheck[(baseChecks?.Count ?? 0) + 1];
        for (var index = 0; index < (baseChecks?.Count ?? 0); index++)
        {
            result[index] = baseChecks![index];
        }

        result[^1] = check;
        return result;
    }

    internal void PrepareForwarded(BrokerMessage message, DateTimeOffset? scheduledFor,
        List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> prepared)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (_state.Deleted)
        {
            throw new AmqpException(ErrorCode.NotFound, "Topic has been deleted.");
        }

        if (_scheduled is { CanSend: false })
        {
            throw new AmqpException(AmqpHost.DisabledError());
        }

        var duplicate = DuplicateContext();
        var topicCheck = duplicate is null ? null : new DuplicateCheck(duplicate);
        var encoded = message.PayloadMemory;
        using var decoded = AmqpMessage.Decode(AmqpHost.ToByteBuffer(encoded));
        var start = prepared.Count;
        if (_scheduled?.TopicName is { } topic)
        {
            prepared.Add((_scheduled, new BrokerMessage
            {
                PublishTopic = topic,
                DiagnosticBody = message.DiagnosticBody,
                MessageId = message.MessageId,
                CorrelationId = message.CorrelationId,
                DuplicateChecks = BuildChecks(message.DuplicateChecks, topicCheck)
            }, null));
        }
        PrepareRoutes(decoded, encoded, prepared, message.DiagnosticBody, scheduledFor, readScheduledTime: false,
            baseChecks: message.DuplicateChecks, topicCheck: topicCheck);
        if (message.DeadLetterReason is { } reason)
        {
            for (var index = start; index < prepared.Count; index++)
            {
                if (prepared[index].Message.PublishTopic is not null)
                {
                    continue;
                }

                prepared[index].Message.DeadLetterReason = reason;
                prepared[index].Message.DeadLetterDescription = message.DeadLetterDescription;
            }
        }
    }

    internal void PrepareSend(AmqpMessage message, List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> prepared,
        ReadOnlyMemory<byte>? encoded = null)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (_scheduled is { CanSend: false })
        {
            throw new AmqpException(AmqpHost.DisabledError());
        }

        var payload = encoded ?? AmqpHost.EncodeSend(message);
        var capture = _scheduled?.History is { CaptureBodies: true };
        var check = _scheduled is not null && DuplicateContext() is { } duplicate
            ? new DuplicateCheck(duplicate)
            : null;
        var checks = BuildChecks(null, check);
        var messageId = StringIdentifier(message.Properties?.GetMessageId());
        if (_scheduled is not null && AmqpHost.ScheduledEnqueueTime(message) is { } due)
        {
            ReadProperties(message);
            prepared.Add((_scheduled, AmqpHost.StoredEnvelope(message, payload, captureBody: capture,
                duplicateChecks: checks), due));
            return;
        }
        var body = capture ? ManagementEnvelope.CapturedBody(message) : null;
        // A publish can match zero rules. Keep it in the same commit as its copies.
        if (_scheduled?.TopicName is { } topic)
        {
            prepared.Add((_scheduled, new BrokerMessage
            {
                PublishTopic = topic,
                DiagnosticBody = body,
                MessageId = messageId,
                CorrelationId = StringIdentifier(message.Properties?.GetCorrelationId()),
                DuplicateChecks = checks
            }, null));
        }

        PrepareRoutes(message, payload, prepared, body, topicCheck: check);
    }

    private void PrepareRoutes(AmqpMessage message, ReadOnlyMemory<byte> encoded,
        List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> prepared, byte[]? body,
        DateTimeOffset? scheduledFor = null, bool readScheduledTime = true,
        IReadOnlyList<DuplicateCheck>? baseChecks = null, DuplicateCheck? topicCheck = null)
    {
        if (readScheduledTime)
        {
            scheduledFor = AmqpHost.ScheduledEnqueueTime(message);
        }

        var checks = BuildChecks(baseChecks, topicCheck);
        var (systemProperties, applicationProperties) = ReadProperties(message);
        var subscriptions = _state.Subscriptions;
        var partitionKey = PartitionKey(message);
        var timeToLive = AmqpHost.MessageTtl(message);

        foreach (var (queue, router) in subscriptions)
        {
            var rules = new List<string>();
            var copies = router.RouteWithRules(systemProperties, applicationProperties, rules);
            for (var index = 0; index < copies.Count; index++)
            {
                var routed = copies[index];
                var sessionId = StringProperty(routed.SystemProperties, "SessionId");
                if (queue.RequiresSession && string.IsNullOrWhiteSpace(sessionId))
                {
                    throw new AmqpException(ErrorCode.InvalidField, "SessionId is required for a session-enabled subscription.");
                }

                var payload = encoded;
                if (routed.HasAction)
                {
                    using var copy = AmqpMessage.Decode(AmqpHost.ToByteBuffer(encoded));
                    if (message.ApplicationProperties is not null || routed.ApplicationProperties.Count != 0)
                    {
                        copy.ApplicationProperties = new ApplicationProperties();
                        foreach (var property in routed.ApplicationProperties)
                        {
                            copy.ApplicationProperties[property.Key] = property.Value;
                        }
                    }

                    payload = Encode(copy);
                }

                prepared.Add((queue, new BrokerMessage
                {
                    PayloadMemory = payload,
                    CopyRule = rules[index],
                    TopicCopy = true,
                    DiagnosticBody = body,
                    MessageId = StringProperty(routed.SystemProperties, "MessageId"),
                    ContentType = StringProperty(routed.SystemProperties, "ContentType"),
                    CorrelationId = StringProperty(routed.SystemProperties, "CorrelationId"),
                    Subject = StringProperty(routed.SystemProperties, "Subject"),
                    PartitionKey = partitionKey,
                    SessionId = sessionId,
                    TimeToLive = timeToLive,
                    DuplicateChecks = checks,
                    UserProperties = routed.ApplicationProperties.ToDictionary(
                        property => property.Key,
                        property => property.Value is byte[] bytes ? bytes.ToArray() : property.Value,
                        StringComparer.Ordinal)
                }, scheduledFor));
            }
        }
    }

    internal static (Dictionary<string, object?> System, Dictionary<string, object?> Application) ReadProperties(
        AmqpMessage message)
    {
        var system = new Dictionary<string, object?>(StringComparer.Ordinal);
        var properties = message.Properties;
        if (properties is not null)
        {
            Add(system, "MessageId", StringIdentifier(properties.GetMessageId()));
            Add(system, "To", properties.To);
            Add(system, "ReplyTo", properties.ReplyTo);
            Add(system, "CorrelationId", StringIdentifier(properties.GetCorrelationId()));
            var contentType = properties.ContentType?.ToString();
            if (!string.IsNullOrEmpty(contentType))
            {
                system["ContentType"] = contentType;
            }

            Add(system, "Subject", properties.Subject);
            Add(system, "Label", properties.Subject);
            Add(system, "SessionId", properties.GroupId);
            Add(system, "ReplyToSessionId", properties.ReplyToGroupId);
        }

        var application = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (message.ApplicationProperties?.Map is { } map)
        {
            foreach (var property in map)
            {
                application.Add((string)property.Key, property.Value);
            }
        }

        return (system, application);
    }

    private static string? StringProperty(Dictionary<string, object?> properties, string name) =>
        properties.TryGetValue(name, out var value) ? value as string : null;

    private static string? PartitionKey(AmqpMessage message)
    {
        if (message.MessageAnnotations?.Map is not { } annotations)
        {
            return null;
        }

        foreach (var annotation in annotations)
        {
            if (Equals(annotation.Key, PartitionKeySymbol))
            {
                return annotation.Value as string;
            }
        }

        return null;
    }

    private static ReadOnlyMemory<byte> Encode(AmqpMessage message)
    {
        ByteBuffer encoded = message.Encode();
        return encoded.Buffer.AsMemory(encoded.Offset, encoded.Length);
    }

    private static void Add(Dictionary<string, object?> properties, string name, object? value)
    {
        if (value is not null)
        {
            properties[name] = value;
        }
    }

    internal static string? StringIdentifier(object? value) => value switch
    {
        null => null,
        byte[] bytes => Convert.ToBase64String(bytes),
        IFormattable formattable => formattable.ToString(null, System.Globalization.CultureInfo.InvariantCulture),
        _ => value.ToString()
    };
}

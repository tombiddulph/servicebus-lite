using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Native.Codec;

namespace ServiceBusLite.Native.Routing;

/// <summary>
/// Per-topic routing state. Copies share canonical payload bytes when no rule
/// action fires and rewrite only the application-properties section otherwise.
/// </summary>
internal sealed class NativeTopicPublisher
{
    internal const string ScheduledEnqueueTimeKey = "x-opt-scheduled-enqueue-time";

    private sealed record TopicState(
        IReadOnlyList<(string Subscription, MessageQueue Queue, SubscriptionRouter Router)> Subscriptions,
        bool RequiresDuplicateDetection,
        TimeSpan DuplicateWindow,
        bool ValidatePartitionPair,
        bool Deleted);

    private readonly Lock _sync = new();
    private readonly string _name;
    private readonly MessageQueue _scheduled;
    private volatile TopicState _state;

    internal NativeTopicPublisher(
        string name,
        MessageQueue scheduled,
        IReadOnlyDictionary<string, MessageQueue> subscriptions,
        IReadOnlyList<(SubscriptionConfiguration Subscription, SubscriptionRouter Router)> routes,
        TopicConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(scheduled);
        ArgumentNullException.ThrowIfNull(subscriptions);
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(configuration);
        _name = name;
        _scheduled = scheduled;
        var duplicate = DuplicateSettings(configuration);
        var queues = subscriptions.ToDictionary(
            pair => pair.Key,
            pair => pair.Value,
            StringComparer.OrdinalIgnoreCase);
        var routesByQueue = new List<(string Subscription, MessageQueue Queue, SubscriptionRouter Router)>(routes.Count);
        foreach ((SubscriptionConfiguration subscription, SubscriptionRouter router) in routes)
        {
            if (!queues.TryGetValue(subscription.Name, out MessageQueue? queue))
            {
                throw new ArgumentException(
                    $"No queue was supplied for subscription '{subscription.Name}'.",
                    nameof(subscriptions));
            }

            routesByQueue.Add((subscription.Name, queue, router));
        }

        _state = new(routesByQueue, duplicate.Required, duplicate.Window, ValidatesPartitionPair(configuration), false);
    }

    private static bool ValidatesPartitionPair(TopicConfiguration configuration) =>
        configuration.Properties.EnablePartitioning == true ||
        configuration.Subscriptions.Any(subscription => subscription.Properties.RequiresSession == true);

    internal Lock SyncRoot => _sync;

    internal Action CaptureConfiguration()
    {
        var previous = _state;
        return () =>
        {
            _state = previous;
            MessageQueue.BumpRoutingVersion();
        };
    }

    private static (bool Required, TimeSpan Window) DuplicateSettings(TopicConfiguration configuration)
    {
        TimeSpan window = configuration.Properties.DuplicateDetectionHistoryTimeWindow ?? TimeSpan.FromMinutes(10);
        if (window <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(configuration), "Duplicate detection window must be positive.");
        }

        return (configuration.Properties.RequiresDuplicateDetection == true, window);
    }

    internal void UpdateConfiguration(
        TopicConfiguration configuration,
        IReadOnlyDictionary<string, MessageQueue> subscriptions,
        Action commit,
        SqlOptions sqlOptions)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentNullException.ThrowIfNull(subscriptions);
        ArgumentNullException.ThrowIfNull(commit);
        ArgumentNullException.ThrowIfNull(sqlOptions);
        var routes = BuildSubscriptions(configuration, subscriptions, sqlOptions);
        var duplicate = DuplicateSettings(configuration);
        lock (_sync)
        {
            // Keep the old routes and queues usable if the metadata transaction fails.
            commit();
            _state = new(routes, duplicate.Required, duplicate.Window, ValidatesPartitionPair(configuration), _state.Deleted);
            MessageQueue.BumpRoutingVersion();
        }
    }

    internal void MarkDeleted()
    {
        lock (_sync)
        {
            _state = new([], false, _state.DuplicateWindow, _state.ValidatePartitionPair, true);
            MessageQueue.BumpRoutingVersion();
            _scheduled.DuplicateHistory.Clear();
        }
    }

    private static (string Subscription, MessageQueue Queue, SubscriptionRouter Router)[] BuildSubscriptions(
        TopicConfiguration configuration,
        IReadOnlyDictionary<string, MessageQueue> subscriptions,
        SqlOptions sqlOptions)
    {
        var queues = subscriptions.ToDictionary(
            pair => pair.Key,
            pair => pair.Value,
            StringComparer.OrdinalIgnoreCase);
        return [.. configuration.Subscriptions.Select(subscription =>
        {
            if (!queues.TryGetValue(subscription.Name, out MessageQueue? queue))
            {
                throw new ArgumentException(
                    $"No queue was supplied for subscription '{subscription.Name}'.",
                    nameof(subscriptions));
            }

            return (subscription.Name, queue, SubscriptionRouter.FromConfiguration(subscription, sqlOptions));
        })];
    }

    internal long[] Publish(IReadOnlyList<Broker.Message> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        lock (_sync)
        {
            if (_state.Deleted)
            {
                throw NativeRouting.NotFoundException(_name);
            }

            if (!_scheduled.CanSend)
            {
                throw NativeRouting.DisabledException();
            }

            var state = _state;
            var prepared = new List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)>();
            foreach (Broker.Message message in messages)
            {
                ArgumentNullException.ThrowIfNull(message);
                if (message.PayloadMemory.Length > AmqpMessageCodec.MaxMessageSize)
                {
                    throw new AmqpException(AmqpErrorCode.MessageSizeExceeded, "Encoded message exceeds 256 KiB.");
                }

                PrepareSend(message, prepared, state);
            }

            return MessageQueue.EnqueueBatch(prepared);
        }
    }

    internal IReadOnlyList<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)>
        PrepareTransactionalSend(IReadOnlyList<Broker.Message> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        lock (_sync)
        {
            if (_state.Deleted)
            {
                throw new AmqpException(AmqpErrorCode.NotFound, $"The messaging entity '{_name}' could not be found.");
            }

            if (!_scheduled.CanSend)
            {
                throw NativeRouting.DisabledException();
            }

            var state = _state;
            var prepared = new List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)>();
            foreach (Broker.Message message in messages)
            {
                ArgumentNullException.ThrowIfNull(message);
                if (message.PayloadMemory.Length > AmqpMessageCodec.MaxMessageSize)
                {
                    throw new AmqpException(AmqpErrorCode.MessageSizeExceeded, "Encoded message exceeds 256 KiB.");
                }

                PrepareSend(message, prepared, state);
            }

            return prepared;
        }
    }

    internal Error? ValidateTransactionalSend()
    {
        lock (_sync)
        {
            if (_state.Deleted)
            {
                return new Error
                {
                    Condition = AmqpErrorCode.NotFound,
                    Description = $"The messaging entity '{_name}' could not be found."
                };
            }

            return _scheduled.CanSend ? null : NativeRouting.DisabledError();
        }
    }

    private void PrepareSend(
        Broker.Message message,
        List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)> prepared,
        TopicState state)
    {
        if (!_scheduled.CanSend)
        {
            throw NativeRouting.DisabledException();
        }

        MessageQueue.StartFlow(_scheduled, message);
        Guid? flowId = message.FlowId;
        Guid? parentBranchId = message.BranchId ?? flowId;
        ReadOnlyMemory<byte> payload = message.PayloadMemory;
        AmqpEnvelope envelope = AmqpMessageParser.Parse(payload);
        if (PartitionKeyValidation.Exception(envelope.PartitionKey, envelope.SessionId, state.ValidatePartitionPair) is { } partitionError)
        {
            throw partitionError;
        }

        var duplicate = DuplicateContext(state);
        DuplicateCheck? check = duplicate is null ? null : new DuplicateCheck(duplicate);
        IReadOnlyList<DuplicateCheck> checks = BuildChecks(null, check);
        string? messageId = AmqpMessageCodec.StringIdentifier(envelope.MessageId);
        string? correlationId = AmqpMessageCodec.StringIdentifier(envelope.CorrelationId);
        if (MessageQueue.EffectiveSchedule(ScheduledEnqueueTime(envelope), _scheduled.Clock.GetUtcNow()) is { } due)
        {
            prepared.Add((_scheduled, new Broker.Message
            {
                PayloadMemory = payload,
                MessageId = messageId,
                CorrelationId = correlationId,
                Subject = envelope.Subject,
                ContentType = envelope.ContentType,
                SessionId = envelope.SessionId,
                DiagnosticBody = message.DiagnosticBody,
                UserProperties = message.UserProperties,
                PartitionKey = message.PartitionKey,
                DuplicateChecks = checks,
                FlowId = flowId,
                FlowStarted = true,
                BranchId = parentBranchId
            }, due));
            return;
        }

        DiagnosticMessage? topicIdentity = _scheduled.History is not null
            ? MessageQueue.CreateDiagnosticMessage(message)
            : null;
        var marker = new Broker.Message
        {
            PublishTopic = _name,
            DiagnosticBody = message.DiagnosticBody,
            DiagnosticIdentity = topicIdentity,
            MessageId = messageId,
            CorrelationId = correlationId,
            Subject = envelope.Subject,
            UserProperties = message.UserProperties,
            DuplicateChecks = checks,
            FlowId = flowId,
            FlowStarted = true,
            BranchId = parentBranchId
        };
        prepared.Add((_scheduled, marker, null));

        PrepareRoutes(
            state,
            envelope,
            payload,
            prepared,
            body: message.DiagnosticBody,
            scheduledFor: null,
            readScheduledTime: true,
            baseChecks: null,
            topicCheck: check,
            flowId: flowId,
            parentBranchId: parentBranchId,
            diagnosticParent: topicIdentity);
        marker.DiagnosticUnmatched = ReferenceEquals(prepared[^1].Message, marker);
    }

    internal void PrepareForwarded(
        Broker.Message message,
        DateTimeOffset? scheduledFor,
        List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)> prepared)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(prepared);
        TopicState state = _state;
        if (state.Deleted)
        {
            throw new AmqpException(AmqpErrorCode.NotFound, "Topic has been deleted.");
        }

        if (!_scheduled.CanSend)
        {
            throw NativeRouting.DisabledException();
        }

        MessageQueue.StartFlow(_scheduled, message);
        Guid? flowId = message.FlowId;
        Guid? parentBranchId = message.BranchId ?? flowId;
        DuplicateDetectionContext? duplicate = DuplicateContext(state);
        DuplicateCheck? topicCheck = duplicate is null ? null : new DuplicateCheck(duplicate);
        ReadOnlyMemory<byte> encoded = message.PayloadMemory;
        AmqpEnvelope envelope = AmqpMessageParser.Parse(encoded);
        int start = prepared.Count;
        DiagnosticMessage? prior =
            NativeRouting.FindLastStepIdentity(message.ForwardHops) ??
            message.DiagnosticParent ??
            message.DiagnosticIdentity;
        DiagnosticMessage? topicIdentity = null;
        if (_scheduled.History is not null)
        {
            topicIdentity = prior is not null
                ? MessageQueue.CreateDiagnosticChild(prior, message)
                : MessageQueue.CreateDiagnosticMessage(message);
        }

        var marker = new Broker.Message
        {
            PublishTopic = _name,
            DiagnosticBody = message.DiagnosticBody,
            DiagnosticIdentity = topicIdentity,
            DiagnosticParent = message.DiagnosticParent,
            ForwardedThrough = message.ForwardedThrough,
            ForwardHops = message.ForwardHops,
            MessageId = message.MessageId,
            CorrelationId = message.CorrelationId,
            Subject = message.Subject,
            UserProperties = message.UserProperties,
            DuplicateChecks = BuildChecks(message.DuplicateChecks, topicCheck),
            FlowId = flowId,
            FlowStarted = true,
            BranchId = parentBranchId
        };
        prepared.Add((_scheduled, marker, null));

        PrepareRoutes(
            state,
            envelope,
            encoded,
            prepared,
            message.DiagnosticBody,
            scheduledFor,
            readScheduledTime: false,
            baseChecks: message.DuplicateChecks,
            topicCheck: topicCheck,
            flowId: flowId,
            parentBranchId: parentBranchId,
            diagnosticParent: topicIdentity ?? prior);
        marker.DiagnosticUnmatched = ReferenceEquals(prepared[^1].Message, marker);
        if (message.DeadLetterReason is { } reason)
        {
            for (int index = start; index < prepared.Count; index++)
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

    private void PrepareRoutes(
        TopicState state,
        AmqpEnvelope envelope,
        ReadOnlyMemory<byte> encoded,
        List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)> prepared,
        byte[]? body,
        DateTimeOffset? scheduledFor,
        bool readScheduledTime,
        IReadOnlyList<DuplicateCheck>? baseChecks,
        DuplicateCheck? topicCheck,
        Guid? flowId,
        Guid? parentBranchId,
        DiagnosticMessage? diagnosticParent = null)
    {
        if (readScheduledTime)
        {
            scheduledFor = MessageQueue.EffectiveSchedule(ScheduledEnqueueTime(envelope), _scheduled.Clock.GetUtcNow());
        }

        IReadOnlyList<DuplicateCheck> checks = BuildChecks(baseChecks, topicCheck);
        (Dictionary<string, object?> systemProperties, Dictionary<string, object?> applicationProperties) =
            ReadProperties(envelope);
        string? partitionKey = envelope.PartitionKey;
        TimeSpan? timeToLive = envelope.TimeToLive;
        string? sourceMessageId = AmqpMessageCodec.StringIdentifier(envelope.Properties?.MessageId);
        string? sourceCorrelationId = AmqpMessageCodec.StringIdentifier(envelope.Properties?.CorrelationId);
        foreach ((string subscriptionName, MessageQueue queue, SubscriptionRouter router) in state.Subscriptions)
        {
            var rules = new List<string>();
            IReadOnlyList<RoutedMessage> copies =
                router.RouteWithRules(systemProperties, applicationProperties, rules);
            for (int index = 0; index < copies.Count; index++)
            {
                RoutedMessage routed = copies[index];
                string? ruleName = index < rules.Count ? rules[index] : null;
                Guid? branchId = null;
                if (flowId is { } routedFlowId && _scheduled.FlowTracker is { } tracker)
                {
                    branchId = Broker.Diagnostics.MessageFlowTracker.NewFlowId();
                    string? action = ruleName is null
                        ? null
                        : router.Rules.FirstOrDefault(rule => rule.Name == ruleName)?.ActionExpression;
                    tracker.Record(new Broker.Diagnostics.MessageFlowRecord(
                        routedFlowId,
                        Broker.Diagnostics.MessageFlowStepKind.RuleMatched,
                        sourceMessageId,
                        sourceCorrelationId,
                        _name,
                        queue.Name,
                        _name,
                        subscriptionName,
                        ruleName,
                        action,
                        null,
                        null,
                        action,
                        BranchId: branchId,
                        ParentBranchId: parentBranchId ?? routedFlowId,
                        Subject: envelope.Properties?.Subject));
                }

                string? sessionId = StringProperty(routed.SystemProperties, "SessionId");
                if (queue.RequiresSession && string.IsNullOrWhiteSpace(sessionId))
                {
                    throw new AmqpException(
                        AmqpErrorCode.InvalidField,
                        "SessionId is required for a session-enabled subscription.");
                }

                string? copyPartitionKey = routed.SystemPropertiesModified
                    ? StringProperty(routed.SystemProperties, "PartitionKey")
                    : partitionKey;
                TimeSpan? copyTimeToLive = routed.SystemPropertiesModified
                    ? TimeSpanProperty(routed.SystemProperties, "TimeToLive")
                    : timeToLive;

                var wireProperties = CloneProperties(
                    routed.ApplicationProperties, applicationProperties, envelope.ApplicationProperties);
                ReadOnlyMemory<byte> payload = encoded;
                if (routed.SystemPropertiesModified)
                {
                    payload = AmqpMessageCodec.RewriteMessage(
                        encoded,
                        wireProperties,
                        routed.SystemProperties);
                }
                else if (routed.HasAction)
                {
                    payload = AmqpMessageCodec.RewriteApplicationProperties(
                        encoded,
                        wireProperties);
                }

                prepared.Add((queue, new Broker.Message
                {
                    PayloadMemory = payload,
                    CopyRule = ruleName ?? rules[index],
                    TopicCopy = true,
                    DiagnosticBody = body,
                    DiagnosticParent = diagnosticParent,
                    MessageId = StringProperty(routed.SystemProperties, "MessageId"),
                    ContentType = StringProperty(routed.SystemProperties, "ContentType"),
                    CorrelationId = StringProperty(routed.SystemProperties, "CorrelationId"),
                    Subject = StringProperty(routed.SystemProperties, "Subject"),
                    PartitionKey = copyPartitionKey,
                    SessionId = sessionId,
                    TimeToLive = copyTimeToLive,
                    DuplicateChecks = checks,
                    UserProperties = wireProperties,
                    FlowId = flowId,
                    FlowStarted = true,
                    BranchId = branchId ?? parentBranchId ?? flowId
                }, scheduledFor));
            }
        }
    }

    private DuplicateDetectionContext? DuplicateContext(TopicState state)
    {
        return state.RequiresDuplicateDetection
            ? new DuplicateDetectionContext(
                _scheduled.DuplicateHistory,
                _scheduled.Name.ToUpperInvariant(),
                state.DuplicateWindow,
                _scheduled.History)
            : null;
    }

    private static IReadOnlyList<DuplicateCheck> BuildChecks(
        IReadOnlyList<DuplicateCheck>? baseChecks,
        DuplicateCheck? check)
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
        for (int index = 0; index < (baseChecks?.Count ?? 0); index++)
        {
            result[index] = baseChecks![index];
        }

        result[^1] = check;
        return result;
    }

    internal static (Dictionary<string, object?> System, Dictionary<string, object?> Application)
        ReadProperties(AmqpEnvelope envelope)
    {
        var system = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (envelope.Properties is { } properties)
        {
            Add(system, "MessageId", AmqpMessageCodec.StringIdentifier(properties.MessageId));
            Add(system, "To", properties.To);
            Add(system, "ReplyTo", properties.ReplyTo);
            Add(system, "CorrelationId", AmqpMessageCodec.StringIdentifier(properties.CorrelationId));
            Add(system, "ContentType", properties.ContentType?.Value);

            Add(system, "Subject", properties.Subject);
            Add(system, "Label", properties.Subject);
            Add(system, "SessionId", properties.GroupId);
            Add(system, "ReplyToSessionId", properties.ReplyToGroupId);
        }

        Add(system, "PartitionKey", envelope.PartitionKey);
        if (envelope.MessageAnnotations is { } annotations &&
            annotations.TryGetValue("x-opt-via-partition-key", out object? viaValue) &&
            viaValue is string viaPartitionKey)
        {
            Add(system, "ViaPartitionKey", viaPartitionKey);
        }

        if (ScheduledEnqueueTime(envelope) is { } scheduledEnqueueTime)
        {
            Add(system, "ScheduledEnqueueTimeUtc", scheduledEnqueueTime.UtcDateTime);
        }

        if (envelope.TimeToLive is { } timeToLive)
        {
            Add(system, "TimeToLive", timeToLive);
        }

        var application = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (envelope.ApplicationProperties is { } map)
        {
            foreach (KeyValuePair<string, object?> property in map)
            {
                // Project only lossless SDK scalars into the shared preview/delivery
                // evaluation map. Keep unsupported values present and opaque.
                application.Add(
                    property.Key,
                    property.Value switch
                    {
                        AmqpDecimal number when number.TryGetSdkDecimal(out decimal exact) => exact,
                        DescribedType
                        {
                            Descriptor: AmqpSymbol { Value: AmqpConstants.DateTimeOffsetName },
                            Value: long ticks
                        } when ticks >= 0 && ticks <= DateTimeOffset.MaxValue.Ticks =>
                            new DateTimeOffset(ticks, TimeSpan.Zero),
                        _ => property.Value,
                    }
                );
            }
        }

        return (system, application);
    }

    internal static DateTimeOffset? ScheduledEnqueueTime(AmqpEnvelope envelope)
    {
        if (envelope.MessageAnnotations is not { } annotations ||
            !annotations.TryGetValue(ScheduledEnqueueTimeKey, out object? value) ||
            value is null)
        {
            return null;
        }

        return value switch
        {
            DateTime dateTime => new DateTimeOffset(dateTime),
            DateTimeOffset dateTimeOffset => dateTimeOffset,
            _ => throw new InvalidDataException("Invalid scheduled enqueue time.")
        };
    }

    private static string? StringProperty(Dictionary<string, object?> properties, string name) =>
        properties.TryGetValue(name, out object? value) ? value as string : null;

    private static TimeSpan? TimeSpanProperty(Dictionary<string, object?> properties, string name) =>
        properties.TryGetValue(name, out object? value) && value is TimeSpan ts && ts > TimeSpan.Zero ? ts : null;

    private static Dictionary<string, object?> CloneProperties(
        Dictionary<string, object?> properties,
        Dictionary<string, object?> evaluated,
        IReadOnlyDictionary<string, object?>? original)
    {
        var result = new Dictionary<string, object?>(properties.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, object?> pair in properties)
        {
            // The router shallow-copies boxed scalars. Preserve the original wire
            // representation when an action left a normalized property untouched.
            object? value = pair.Value;
            if (value is decimal or DateTimeOffset && original is not null &&
                evaluated.TryGetValue(pair.Key, out object? before) && ReferenceEquals(before, value))
            {
                value = original[pair.Key];
            }

            result.Add(pair.Key, value is byte[] bytes ? bytes.ToArray() : value);
        }

        return result;
    }

    private static void Add(Dictionary<string, object?> properties, string name, object? value)
    {
        if (value is not null)
        {
            properties[name] = value;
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

    private void PublishDueCore()
    {
        _scheduled.PublishDue(pending =>
        {
            TopicState current = _state;
            if (current.Deleted)
            {
                return [];
            }

            MessageQueue.StartFlow(_scheduled, pending);
            ReadOnlyMemory<byte> bytes = pending.PayloadMemory;
            AmqpEnvelope envelope = AmqpMessageParser.Parse(bytes);
            var prepared = new List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)>();
            PrepareRoutes(
                current,
                envelope,
                bytes,
                prepared,
                body: null,
                scheduledFor: null,
                readScheduledTime: true,
                baseChecks: null,
                topicCheck: null,
                flowId: pending.FlowId,
                parentBranchId: pending.BranchId ?? pending.FlowId,
                diagnosticParent: pending.DiagnosticIdentity);
            return prepared;
        });
    }
}

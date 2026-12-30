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
/// Per-topic routing state. Copies share canonical payload bytes and immutable
/// application properties when no rule action fires and rewrite only the modified
/// sections otherwise.
/// </summary>
internal sealed class NativeTopicPublisher
{
    internal const string ScheduledEnqueueTimeKey = "x-opt-scheduled-enqueue-time";

    private static readonly Dictionary<string, object?> EmptyWireProperties = [with(StringComparer.Ordinal)];

    internal sealed record SubscriptionEntry(
        string Subscription,
        SubscriptionConfiguration Configuration,
        MessageQueue Queue,
        SubscriptionRouter Router,
        IReadOnlyDictionary<string, (RuleConfiguration Config, Rule Compiled)> CompiledRules);

    private sealed record TopicState(
        SubscriptionEntry[] Subscriptions,
        TopicRoutingIndex Index,
        int SqlMaxLength,
        int SqlMaxExpressions,
        bool RequiresDuplicateDetection,
        TimeSpan DuplicateWindow,
        bool ValidatePartitionPair,
        bool Deleted);

    private readonly Lock _sync = new();
    private readonly string _name;
    private readonly MessageQueue _scheduled;
    private readonly RoutingVersion _routingVersion;
    private volatile TopicState _state;

    internal NativeTopicPublisher(
        string name,
        MessageQueue scheduled,
        IReadOnlyDictionary<string, MessageQueue> subscriptions,
        IReadOnlyList<(SubscriptionConfiguration Subscription, SubscriptionRouter Router)> routes,
        TopicConfiguration configuration,
        SqlOptions? sqlOptions = null,
        RoutingVersion? routingVersion = null)
    {
        ArgumentNullException.ThrowIfNull(scheduled);
        ArgumentNullException.ThrowIfNull(subscriptions);
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(configuration);
        _name = name;
        _scheduled = scheduled;
        _routingVersion = routingVersion ?? scheduled.RoutingVersion;
        var effectiveSqlOptions = sqlOptions ?? new SqlOptions();
        var duplicate = DuplicateSettings(configuration);
        var queues = subscriptions.ToDictionary(
            pair => pair.Key,
            pair => pair.Value,
            StringComparer.OrdinalIgnoreCase);
        var entries = new SubscriptionEntry[routes.Count];
        for (int i = 0; i < routes.Count; i++)
        {
            (SubscriptionConfiguration subscription, SubscriptionRouter router) = routes[i];
            if (!queues.TryGetValue(subscription.Name, out MessageQueue? queue))
            {
                throw new ArgumentException(
                    $"No queue was supplied for subscription '{subscription.Name}'.",
                    nameof(subscriptions));
            }

            entries[i] = new SubscriptionEntry(
                subscription.Name,
                subscription,
                queue,
                router,
                BuildRuleCache(subscription, router));
        }

        _state = new TopicState(
            entries,
            TopicRoutingIndex.Build(entries),
            effectiveSqlOptions.MaxLength,
            effectiveSqlOptions.MaxExpressions,
            duplicate.Required,
            duplicate.Window,
            ValidatesPartitionPair(configuration),
            false);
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
            _routingVersion.Bump();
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
        TopicState previous = _state;
        SubscriptionEntry[] entries = BuildSubscriptions(configuration, subscriptions, sqlOptions, previous);
        var index = TopicRoutingIndex.Build(entries);
        var duplicate = DuplicateSettings(configuration);
        lock (_sync)
        {
            // Keep the old routes and queues usable if the metadata transaction fails.
            commit();
            _state = new TopicState(
                entries,
                index,
                sqlOptions.MaxLength,
                sqlOptions.MaxExpressions,
                duplicate.Required,
                duplicate.Window,
                ValidatesPartitionPair(configuration),
                _state.Deleted);
            _routingVersion.Bump();
        }
    }

    internal void MarkDeleted()
    {
        lock (_sync)
        {
            _state = new TopicState(
                [],
                TopicRoutingIndex.Build([]),
                _state.SqlMaxLength,
                _state.SqlMaxExpressions,
                false,
                _state.DuplicateWindow,
                _state.ValidatePartitionPair,
                true);
            _routingVersion.Bump();
            _scheduled.DuplicateHistory.Clear();
        }
    }

    private static SubscriptionEntry[] BuildSubscriptions(
        TopicConfiguration configuration,
        IReadOnlyDictionary<string, MessageQueue> subscriptions,
        SqlOptions sqlOptions,
        TopicState previous)
    {
        var queues = subscriptions.ToDictionary(
            pair => pair.Key,
            pair => pair.Value,
            StringComparer.OrdinalIgnoreCase);

        bool canReuseCompiled = previous.SqlMaxLength == sqlOptions.MaxLength
            && previous.SqlMaxExpressions == sqlOptions.MaxExpressions
            && previous.Subscriptions.Length > 0;
        Dictionary<string, SubscriptionEntry>? previousByName = null;
        if (canReuseCompiled)
        {
            previousByName = new Dictionary<string, SubscriptionEntry>(previous.Subscriptions.Length, StringComparer.OrdinalIgnoreCase);
            for (int i = 0; i < previous.Subscriptions.Length; i++)
            {
                previousByName[previous.Subscriptions[i].Subscription] = previous.Subscriptions[i];
            }
        }

        var result = new SubscriptionEntry[configuration.Subscriptions.Count];
        for (int i = 0; i < configuration.Subscriptions.Count; i++)
        {
            SubscriptionConfiguration subscription = configuration.Subscriptions[i];
            if (!queues.TryGetValue(subscription.Name, out MessageQueue? queue))
            {
                throw new ArgumentException(
                    $"No queue was supplied for subscription '{subscription.Name}'.",
                    nameof(subscriptions));
            }

            if (previousByName is not null &&
                previousByName.TryGetValue(subscription.Name, out SubscriptionEntry? prevEntry))
            {
                if (prevEntry.Configuration.CreateDefaultRuleWhenEmpty == subscription.CreateDefaultRuleWhenEmpty &&
                    RulesSequenceEqual(prevEntry.Configuration.Rules, subscription.Rules))
                {
                    result[i] = new SubscriptionEntry(
                        subscription.Name,
                        subscription,
                        queue,
                        prevEntry.Router,
                        prevEntry.CompiledRules);
                    continue;
                }

                var incrementalRouter = SubscriptionRouter.FromConfiguration(
                    subscription,
                    sqlOptions,
                    prevEntry.CompiledRules);
                result[i] = new SubscriptionEntry(
                    subscription.Name,
                    subscription,
                    queue,
                    incrementalRouter,
                    BuildRuleCache(subscription, incrementalRouter));
                continue;
            }

            var router = SubscriptionRouter.FromConfiguration(subscription, sqlOptions);
            result[i] = new SubscriptionEntry(
                subscription.Name,
                subscription,
                queue,
                router,
                BuildRuleCache(subscription, router));
        }

        return result;
    }

    private static bool RulesSequenceEqual(
        IReadOnlyList<RuleConfiguration> left,
        IReadOnlyList<RuleConfiguration> right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left.Count != right.Count)
        {
            return false;
        }

        for (int i = 0; i < left.Count; i++)
        {
            if (!SubscriptionRouter.RuleConfigurationEquals(left[i], right[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static IReadOnlyDictionary<string, (RuleConfiguration Config, Rule Compiled)> BuildRuleCache(
        SubscriptionConfiguration subscription,
        SubscriptionRouter router)
    {
        Rule[] rules = router.RulesSnapshot;
        if (subscription.Rules.Count == 0 || subscription.Rules.Count != rules.Length)
        {
            return EmptyRuleCache;
        }

        var cache = new Dictionary<string, (RuleConfiguration, Rule)>(subscription.Rules.Count, StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < subscription.Rules.Count; i++)
        {
            cache[subscription.Rules[i].Name] = (subscription.Rules[i], rules[i]);
        }

        return cache;
    }

    private static readonly Dictionary<string, (RuleConfiguration Config, Rule Compiled)> EmptyRuleCache =
        [with(StringComparer.OrdinalIgnoreCase)];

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
            int initialCapacity = state.Index.IsPureAlwaysMatch
                ? messages.Count * (state.Subscriptions.Length + 1)
                : messages.Count * 2;
            var prepared = new List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)>(initialCapacity);
            for (int i = 0; i < messages.Count; i++)
            {
                Broker.Message message = messages[i];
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
            int initialCapacity = state.Index.IsPureAlwaysMatch
                ? messages.Count * (state.Subscriptions.Length + 1)
                : messages.Count * 2;
            var prepared = new List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)>(initialCapacity);
            for (int i = 0; i < messages.Count; i++)
            {
                Broker.Message message = messages[i];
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

    private static AmqpEnvelope GetOrParseEnvelope(Broker.Message message, ReadOnlyMemory<byte> payload) =>
        message.ParsedEnvelope is AmqpEnvelope cached && cached.RawBytes.Equals(payload)
            ? cached
            : AmqpMessageParser.Parse(payload, materializeData: false);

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
        AmqpEnvelope envelope = GetOrParseEnvelope(message, payload);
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
            diagnosticParent: topicIdentity,
            precomputedMessageId: messageId,
            precomputedCorrelationId: correlationId);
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
        AmqpEnvelope envelope = GetOrParseEnvelope(message, encoded);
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
        DiagnosticMessage? diagnosticParent = null,
        string? precomputedMessageId = null,
        string? precomputedCorrelationId = null)
    {
        if (state.Subscriptions.Length == 0)
        {
            return;
        }

        if (readScheduledTime)
        {
            scheduledFor = MessageQueue.EffectiveSchedule(ScheduledEnqueueTime(envelope), _scheduled.Clock.GetUtcNow());
        }

        IReadOnlyList<DuplicateCheck> checks = BuildChecks(baseChecks, topicCheck);
        AmqpProperties? amqpProps = envelope.Properties;
        string? baseMessageId = precomputedMessageId ?? AmqpMessageCodec.StringIdentifier(amqpProps?.MessageId);
        string? baseCorrelationId = precomputedCorrelationId ?? AmqpMessageCodec.StringIdentifier(amqpProps?.CorrelationId);
        string? baseContentType = amqpProps?.ContentType?.Value;
        string? baseSubject = amqpProps?.Subject;
        string? baseSessionId = amqpProps?.GroupId;
        string? basePartitionKey = envelope.PartitionKey;
        TimeSpan? baseTimeToLive = envelope.TimeToLive;

        // Shared wire properties for all actionless copies (never mutated in place).
        Dictionary<string, object?> sharedWireProperties = CreateSharedWireProperties(envelope.ApplicationProperties);

        // Fast path 1: pure actionless always-match fan-out (e.g. 200 $Default subscriptions) with History off.
        if (_scheduled.History is null && state.Index.IsPureActionlessAlwaysMatch)
        {
            TopicRoutingIndex.IndexedRuleEntry[] alwaysEntries = state.Index.AlwaysMatchEntries;
            for (int i = 0; i < alwaysEntries.Length; i++)
            {
                TopicRoutingIndex.IndexedRuleEntry entry = alwaysEntries[i];
                SubscriptionEntry sub = state.Subscriptions[entry.SubscriptionIndex];
                EmitActionlessCopy(
                    sub.Subscription,
                    sub.Queue,
                    entry.Rule.Name,
                    encoded,
                    sharedWireProperties,
                    baseMessageId,
                    baseContentType,
                    baseCorrelationId,
                    baseSubject,
                    basePartitionKey,
                    baseSessionId,
                    baseTimeToLive,
                    checks,
                    body,
                    scheduledFor,
                    flowId,
                    parentBranchId,
                    diagnosticParent,
                    prepared);
            }

            return;
        }

        var propertyCache = new RoutingPropertyCache(envelope, baseMessageId, baseCorrelationId);

        // Fast path 2: topic-level selective routing index when History is off.
        if (_scheduled.History is null)
        {
            TopicRoutingIndex index = state.Index;
            if (index.IsPureAlwaysMatch)
            {
                TopicRoutingIndex.IndexedRuleEntry[] alwaysEntries = index.AlwaysMatchEntries;
                for (int i = 0; i < alwaysEntries.Length; i++)
                {
                    TopicRoutingIndex.IndexedRuleEntry entry = alwaysEntries[i];
                    SubscriptionEntry sub = state.Subscriptions[entry.SubscriptionIndex];
                    EmitMatchedRule(
                        sub,
                        entry.Rule,
                        envelope,
                        encoded,
                        sharedWireProperties,
                        ref propertyCache,
                        baseMessageId,
                        baseContentType,
                        baseCorrelationId,
                        baseSubject,
                        basePartitionKey,
                        baseSessionId,
                        baseTimeToLive,
                        checks,
                        body,
                        scheduledFor,
                        flowId,
                        parentBranchId,
                        diagnosticParent,
                        prepared);
                }

                return;
            }

            List<TopicRoutingIndex.IndexedRuleEntry>? multiMatches = null;
            int matchCount = index.CollectMatches(
                envelope,
                baseMessageId,
                baseCorrelationId,
                ref propertyCache,
                ref multiMatches,
                out TopicRoutingIndex.IndexedRuleEntry singleMatch);

            if (matchCount >= 0)
            {
                if (matchCount == 0)
                {
                    return;
                }

                if (matchCount == 1)
                {
                    SubscriptionEntry sub = state.Subscriptions[singleMatch.SubscriptionIndex];
                    EmitMatchedRule(
                        sub,
                        singleMatch.Rule,
                        envelope,
                        encoded,
                        sharedWireProperties,
                        ref propertyCache,
                        baseMessageId,
                        baseContentType,
                        baseCorrelationId,
                        baseSubject,
                        basePartitionKey,
                        baseSessionId,
                        baseTimeToLive,
                        checks,
                        body,
                        scheduledFor,
                        flowId,
                        parentBranchId,
                        diagnosticParent,
                        prepared);
                    return;
                }

                SortByGlobalOrder(multiMatches!);
                int currentSub = -1;
                bool emittedActionless = false;
                for (int i = 0; i < multiMatches!.Count; i++)
                {
                    TopicRoutingIndex.IndexedRuleEntry entry = multiMatches[i];
                    if (entry.SubscriptionIndex != currentSub)
                    {
                        currentSub = entry.SubscriptionIndex;
                        emittedActionless = false;
                    }

                    if (entry.Rule.Action is null)
                    {
                        if (emittedActionless)
                        {
                            continue;
                        }

                        emittedActionless = true;
                    }

                    SubscriptionEntry sub = state.Subscriptions[entry.SubscriptionIndex];
                    EmitMatchedRule(
                        sub,
                        entry.Rule,
                        envelope,
                        encoded,
                        sharedWireProperties,
                        ref propertyCache,
                        baseMessageId,
                        baseContentType,
                        baseCorrelationId,
                        baseSubject,
                        basePartitionKey,
                        baseSessionId,
                        baseTimeToLive,
                        checks,
                        body,
                        scheduledFor,
                        flowId,
                        parentBranchId,
                        diagnosticParent,
                        prepared);
                }

                return;
            }
        }

        // Full fallback path when diagnostic History capture is active or case-colliding
        // application properties require exact per-rule evaluation.
        CaseInsensitivePropertyDictionary fallbackSys = propertyCache.GetSystem();
        CaseInsensitivePropertyDictionary fallbackApp = propertyCache.GetApplication();
        bool fallbackHasNormalized = propertyCache.HasNormalizedAppProps;
        for (int s = 0; s < state.Subscriptions.Length; s++)
        {
            SubscriptionEntry sub = state.Subscriptions[s];
            Rule[] rules = sub.Router.RulesSnapshot;
            bool emittedActionless = false;
            for (int r = 0; r < rules.Length; r++)
            {
                Rule rule = rules[r];
                if (!rule.Filter(fallbackSys, fallbackApp))
                {
                    continue;
                }

                if (rule.Action is null)
                {
                    if (emittedActionless)
                    {
                        continue;
                    }

                    emittedActionless = true;
                    EmitActionlessCopy(
                        sub.Subscription,
                        sub.Queue,
                        rule.Name,
                        encoded,
                        sharedWireProperties,
                        baseMessageId,
                        baseContentType,
                        baseCorrelationId,
                        baseSubject,
                        basePartitionKey,
                        baseSessionId,
                        baseTimeToLive,
                        checks,
                        body,
                        scheduledFor,
                        flowId,
                        parentBranchId,
                        diagnosticParent,
                        prepared);
                    continue;
                }

                EmitActionCopy(
                    sub.Subscription,
                    sub.Queue,
                    rule,
                    envelope,
                    encoded,
                    fallbackSys,
                    fallbackApp,
                    fallbackHasNormalized,
                    baseMessageId,
                    baseContentType,
                    baseCorrelationId,
                    baseSubject,
                    basePartitionKey,
                    baseSessionId,
                    baseTimeToLive,
                    checks,
                    body,
                    scheduledFor,
                    flowId,
                    parentBranchId,
                    diagnosticParent,
                    prepared);
            }
        }
    }

    private void EmitMatchedRule(
        SubscriptionEntry sub,
        Rule rule,
        AmqpEnvelope envelope,
        ReadOnlyMemory<byte> encoded,
        Dictionary<string, object?> sharedWireProperties,
        ref RoutingPropertyCache propertyCache,
        string? baseMessageId,
        string? baseContentType,
        string? baseCorrelationId,
        string? baseSubject,
        string? basePartitionKey,
        string? baseSessionId,
        TimeSpan? baseTimeToLive,
        IReadOnlyList<DuplicateCheck> checks,
        byte[]? body,
        DateTimeOffset? scheduledFor,
        Guid? flowId,
        Guid? parentBranchId,
        DiagnosticMessage? diagnosticParent,
        List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)> prepared)
    {
        if (rule.Action is null)
        {
            EmitActionlessCopy(
                sub.Subscription,
                sub.Queue,
                rule.Name,
                encoded,
                sharedWireProperties,
                baseMessageId,
                baseContentType,
                baseCorrelationId,
                baseSubject,
                basePartitionKey,
                baseSessionId,
                baseTimeToLive,
                checks,
                body,
                scheduledFor,
                flowId,
                parentBranchId,
                diagnosticParent,
                prepared);
            return;
        }

        CaseInsensitivePropertyDictionary sysProps = propertyCache.GetSystem();
        CaseInsensitivePropertyDictionary appProps = propertyCache.GetApplication();
        EmitActionCopy(
            sub.Subscription,
            sub.Queue,
            rule,
            envelope,
            encoded,
            sysProps,
            appProps,
            propertyCache.HasNormalizedAppProps,
            baseMessageId,
            baseContentType,
            baseCorrelationId,
            baseSubject,
            basePartitionKey,
            baseSessionId,
            baseTimeToLive,
            checks,
            body,
            scheduledFor,
            flowId,
            parentBranchId,
            diagnosticParent,
            prepared);
    }

    private void EmitActionlessCopy(
        string subscriptionName,
        MessageQueue queue,
        string ruleName,
        ReadOnlyMemory<byte> encoded,
        Dictionary<string, object?> sharedWireProperties,
        string? baseMessageId,
        string? baseContentType,
        string? baseCorrelationId,
        string? baseSubject,
        string? basePartitionKey,
        string? baseSessionId,
        TimeSpan? baseTimeToLive,
        IReadOnlyList<DuplicateCheck> checks,
        byte[]? body,
        DateTimeOffset? scheduledFor,
        Guid? flowId,
        Guid? parentBranchId,
        DiagnosticMessage? diagnosticParent,
        List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)> prepared)
    {
        Guid? branchId = RecordFlowIfEnabled(
            flowId,
            parentBranchId,
            queue.Name,
            subscriptionName,
            ruleName,
            actionExpression: null,
            baseMessageId,
            baseCorrelationId,
            baseSubject);

        if (queue.RequiresSession && string.IsNullOrWhiteSpace(baseSessionId))
        {
            throw new AmqpException(
                AmqpErrorCode.InvalidField,
                "SessionId is required for a session-enabled subscription.");
        }

        prepared.Add((queue, new Broker.Message
        {
            PayloadMemory = encoded,
            CopyRule = ruleName,
            TopicCopy = true,
            SharedUserProperties = true,
            DiagnosticBody = body,
            DiagnosticParent = diagnosticParent,
            MessageId = baseMessageId,
            ContentType = baseContentType,
            CorrelationId = baseCorrelationId,
            Subject = baseSubject,
            PartitionKey = basePartitionKey,
            SessionId = baseSessionId,
            TimeToLive = baseTimeToLive,
            DuplicateChecks = checks,
            UserProperties = sharedWireProperties,
            FlowId = flowId,
            FlowStarted = true,
            BranchId = branchId ?? parentBranchId ?? flowId
        }, scheduledFor));
    }

    private void EmitActionCopy(
        string subscriptionName,
        MessageQueue queue,
        Rule rule,
        AmqpEnvelope envelope,
        ReadOnlyMemory<byte> encoded,
        CaseInsensitivePropertyDictionary systemProperties,
        CaseInsensitivePropertyDictionary applicationProperties,
        bool hasNormalizedAppProps,
        string? baseMessageId,
        string? baseContentType,
        string? baseCorrelationId,
        string? baseSubject,
        string? basePartitionKey,
        string? baseSessionId,
        TimeSpan? baseTimeToLive,
        IReadOnlyList<DuplicateCheck> checks,
        byte[]? body,
        DateTimeOffset? scheduledFor,
        Guid? flowId,
        Guid? parentBranchId,
        DiagnosticMessage? diagnosticParent,
        List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)> prepared)
    {
        Guid? branchId = RecordFlowIfEnabled(
            flowId,
            parentBranchId,
            queue.Name,
            subscriptionName,
            rule.Name,
            rule.ActionExpression,
            baseMessageId,
            baseCorrelationId,
            baseSubject);

        Dictionary<string, object?> userCopy = applicationProperties.CloneToDictionary(cloneBytes: true);
        Dictionary<string, object?>? sysCopy = null;

        if (rule.SqlAction is { } sqlAction)
        {
            if (sqlAction.ModifiesSystemProperties)
            {
                sysCopy = systemProperties.CloneToDictionary(cloneBytes: true);
                sqlAction.ApplyInPlace(sysCopy, userCopy);
            }
            else
            {
                sqlAction.ApplyUserInPlace(systemProperties, userCopy);
            }
        }
        else
        {
            sysCopy = systemProperties.CloneToDictionary(cloneBytes: true);
            rule.Action!(sysCopy, userCopy);
        }

        if (hasNormalizedAppProps && envelope.ApplicationProperties is { } originalAppProps)
        {
            RestoreUntouchedWirePropertiesInPlace(userCopy, applicationProperties, originalAppProps);
        }

        string? sessionId;
        string? messageId;
        string? contentType;
        string? correlationId;
        string? subject;
        string? copyPartitionKey;
        TimeSpan? copyTimeToLive;
        ReadOnlyMemory<byte> payload;

        if (rule.ModifiesSystemProperties && sysCopy is not null)
        {
            sessionId = StringProperty(sysCopy, "SessionId");
            if (queue.RequiresSession && string.IsNullOrWhiteSpace(sessionId))
            {
                throw new AmqpException(
                    AmqpErrorCode.InvalidField,
                    "SessionId is required for a session-enabled subscription.");
            }

            messageId = StringProperty(sysCopy, "MessageId");
            contentType = StringProperty(sysCopy, "ContentType");
            correlationId = StringProperty(sysCopy, "CorrelationId");
            subject = StringProperty(sysCopy, "Subject");
            copyPartitionKey = StringProperty(sysCopy, "PartitionKey");
            copyTimeToLive = TimeSpanProperty(sysCopy, "TimeToLive");
            payload = AmqpMessageCodec.RewriteMessage(encoded, userCopy, sysCopy);
        }
        else
        {
            sessionId = baseSessionId;
            if (queue.RequiresSession && string.IsNullOrWhiteSpace(sessionId))
            {
                throw new AmqpException(
                    AmqpErrorCode.InvalidField,
                    "SessionId is required for a session-enabled subscription.");
            }

            messageId = baseMessageId;
            contentType = baseContentType;
            correlationId = baseCorrelationId;
            subject = baseSubject;
            copyPartitionKey = basePartitionKey;
            copyTimeToLive = baseTimeToLive;
            payload = AmqpMessageCodec.RewriteApplicationProperties(encoded, userCopy);
        }

        prepared.Add((queue, new Broker.Message
        {
            PayloadMemory = payload,
            CopyRule = rule.Name,
            TopicCopy = true,
            SharedUserProperties = true,
            DiagnosticBody = body,
            DiagnosticParent = diagnosticParent,
            MessageId = messageId,
            ContentType = contentType,
            CorrelationId = correlationId,
            Subject = subject,
            PartitionKey = copyPartitionKey,
            SessionId = sessionId,
            TimeToLive = copyTimeToLive,
            DuplicateChecks = checks,
            UserProperties = userCopy,
            FlowId = flowId,
            FlowStarted = true,
            BranchId = branchId ?? parentBranchId ?? flowId
        }, scheduledFor));
    }

    private Guid? RecordFlowIfEnabled(
        Guid? flowId,
        Guid? parentBranchId,
        string queueName,
        string subscriptionName,
        string ruleName,
        string? actionExpression,
        string? sourceMessageId,
        string? sourceCorrelationId,
        string? subject)
    {
        if (flowId is { } routedFlowId && _scheduled.FlowTracker is { } tracker)
        {
            Guid branchId = Broker.Diagnostics.MessageFlowTracker.NewFlowId();
            tracker.Record(new Broker.Diagnostics.MessageFlowRecord(
                routedFlowId,
                Broker.Diagnostics.MessageFlowStepKind.RuleMatched,
                sourceMessageId,
                sourceCorrelationId,
                _name,
                queueName,
                _name,
                subscriptionName,
                ruleName,
                actionExpression,
                null,
                null,
                actionExpression,
                BranchId: branchId,
                ParentBranchId: parentBranchId ?? routedFlowId,
                Subject: subject));
            return branchId;
        }

        return null;
    }

    private static void SortByGlobalOrder(List<TopicRoutingIndex.IndexedRuleEntry> entries)
    {
        // Fast check: often already sorted.
        bool sorted = true;
        for (int i = 1; i < entries.Count; i++)
        {
            if (entries[i].GlobalOrder < entries[i - 1].GlobalOrder)
            {
                sorted = false;
                break;
            }
        }

        if (sorted)
        {
            return;
        }

        // Insertion sort for small match counts; List.Sort for larger counts.
        if (entries.Count <= 32)
        {
            for (int i = 1; i < entries.Count; i++)
            {
                TopicRoutingIndex.IndexedRuleEntry current = entries[i];
                int j = i - 1;
                while (j >= 0 && entries[j].GlobalOrder > current.GlobalOrder)
                {
                    entries[j + 1] = entries[j];
                    j--;
                }

                entries[j + 1] = current;
            }

            return;
        }

        entries.Sort(static (a, b) => a.GlobalOrder.CompareTo(b.GlobalOrder));
    }

    private static Dictionary<string, object?> CreateSharedWireProperties(
        IReadOnlyDictionary<string, object?>? original)
    {
        if (original is null || original.Count == 0)
        {
            return EmptyWireProperties;
        }

        if (original is Dictionary<string, object?> dict)
        {
            return dict;
        }

        var result = new Dictionary<string, object?>(original.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, object?> pair in original)
        {
            result.Add(pair.Key, pair.Value);
        }

        return result;
    }

    private static void RestoreUntouchedWirePropertiesInPlace(
        Dictionary<string, object?> modified,
        CaseInsensitivePropertyDictionary evaluated,
        IReadOnlyDictionary<string, object?> original)
    {
        List<(string Key, object? WireValue)>? updates = null;
        foreach (KeyValuePair<string, object?> pair in modified)
        {
            if (pair.Value is decimal or DateTimeOffset &&
                evaluated.TryGetValue(pair.Key, out object? before) &&
                ReferenceEquals(before, pair.Value))
            {
                (updates ??= []).Add((pair.Key, original[pair.Key]));
            }
        }

        if (updates is not null)
        {
            for (int i = 0; i < updates.Count; i++)
            {
                modified[updates[i].Key] = updates[i].WireValue;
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

    internal static CaseInsensitivePropertyDictionary BuildSystemProperties(
        AmqpEnvelope envelope,
        string? messageId,
        string? correlationId)
    {
        var system = new CaseInsensitivePropertyDictionary(12);
        if (envelope.Properties is { } properties)
        {
            Add(system, "MessageId", messageId);
            Add(system, "To", properties.To);
            Add(system, "ReplyTo", properties.ReplyTo);
            Add(system, "CorrelationId", correlationId);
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

        return system;
    }

    internal static (CaseInsensitivePropertyDictionary Properties, bool HasNormalized) BuildApplicationProperties(
        AmqpEnvelope envelope)
    {
        if (envelope.ApplicationProperties is not { Count: > 0 } map)
        {
            return (CaseInsensitivePropertyDictionary.Empty, false);
        }

        var application = new CaseInsensitivePropertyDictionary(map.Count);
        bool hasNormalized = false;
        if (map is Dictionary<string, object?> dict)
        {
            foreach (KeyValuePair<string, object?> property in dict)
            {
                object? normalized = NormalizePropertyValue(property.Value, ref hasNormalized);
                application.Add(property.Key, normalized);
            }
        }
        else
        {
            foreach (KeyValuePair<string, object?> property in map)
            {
                object? normalized = NormalizePropertyValue(property.Value, ref hasNormalized);
                application.Add(property.Key, normalized);
            }
        }

        return (application, hasNormalized);
    }

    private static object? NormalizePropertyValue(object? value, ref bool hasNormalized)
    {
        if (value is AmqpDecimal number && number.TryGetSdkDecimal(out decimal exact))
        {
            hasNormalized = true;
            return exact;
        }

        if (value is DescribedType
            {
                Descriptor: AmqpSymbol { Value: AmqpConstants.DateTimeOffsetName },
                Value: long ticks
            } && ticks >= 0 && ticks <= DateTimeOffset.MaxValue.Ticks)
        {
            hasNormalized = true;
            return new DateTimeOffset(ticks, TimeSpan.Zero);
        }

        return value;
    }

    internal static (Dictionary<string, object?> System, Dictionary<string, object?> Application)
        ReadProperties(AmqpEnvelope envelope)
    {
        string? messageId = AmqpMessageCodec.StringIdentifier(envelope.Properties?.MessageId);
        string? correlationId = AmqpMessageCodec.StringIdentifier(envelope.Properties?.CorrelationId);
        CaseInsensitivePropertyDictionary system = BuildSystemProperties(envelope, messageId, correlationId);
        (CaseInsensitivePropertyDictionary application, _) = BuildApplicationProperties(envelope);
        return (system.CloneToDictionary(cloneBytes: false), application.CloneToDictionary(cloneBytes: false));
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

    private static void Add(CaseInsensitivePropertyDictionary properties, string name, object? value)
    {
        if (value is not null)
        {
            properties.Set(name, value);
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
            AmqpEnvelope envelope = AmqpMessageParser.Parse(bytes, materializeData: false);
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

internal ref struct RoutingPropertyCache(
    AmqpEnvelope envelope,
    string? messageId,
    string? correlationId)
{
    private CaseInsensitivePropertyDictionary? _system;
    private CaseInsensitivePropertyDictionary? _application;
    private bool _hasNormalizedAppProps;

    public CaseInsensitivePropertyDictionary GetSystem() =>
        _system ??= NativeTopicPublisher.BuildSystemProperties(envelope, messageId, correlationId);

    public CaseInsensitivePropertyDictionary GetApplication()
    {
        if (_application is null)
        {
            (_application, _hasNormalizedAppProps) = NativeTopicPublisher.BuildApplicationProperties(envelope);
        }

        return _application;
    }

    public readonly bool HasNormalizedAppProps => _hasNormalizedAppProps;
}

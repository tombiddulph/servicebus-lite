using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Native.Codec;

namespace ServiceBusLite.Native.Routing;

/// <summary>
/// Pre-compiled topic-level equality routing index over all subscriptions and rules.
/// Places each rule in at most one index bucket (or <c>AlwaysMatch</c> / <c>Residual</c>),
/// enabling O(matches) selective routing while preserving exact <c>(SubscriptionIndex, RuleIndex)</c>
/// ordering and single-copy actionless deduplication.
/// </summary>
internal sealed class TopicRoutingIndex
{
    internal readonly struct IndexedRuleEntry(
        int globalOrder,
        int subscriptionIndex,
        Rule rule,
        bool needsFullCheck)
    {
        public readonly int GlobalOrder = globalOrder;
        public readonly int SubscriptionIndex = subscriptionIndex;
        public readonly Rule Rule = rule;
        public readonly bool NeedsFullCheck = needsFullCheck;
    }

    private readonly IndexedRuleEntry[] _alwaysMatch;
    private readonly IndexedRuleEntry[] _residualRules;

    private readonly Dictionary<string, IndexedRuleEntry[]>? _bySubject;
    private readonly Dictionary<string, IndexedRuleEntry[]>? _byCorrelationId;
    private readonly Dictionary<string, IndexedRuleEntry[]>? _byMessageId;
    private readonly Dictionary<string, IndexedRuleEntry[]>? _bySessionId;
    private readonly Dictionary<string, IndexedRuleEntry[]>? _byContentType;
    private readonly Dictionary<string, IndexedRuleEntry[]>? _byReplyTo;
    private readonly Dictionary<string, IndexedRuleEntry[]>? _byTo;
    private readonly Dictionary<string, IndexedRuleEntry[]>? _byReplyToSessionId;
    private readonly Dictionary<string, IndexedRuleEntry[]>? _byPartitionKey;

    private readonly (string PropertyName, Dictionary<string, IndexedRuleEntry[]> ByValue)[]? _sqlUserStringList;
    private readonly Dictionary<string, Dictionary<string, IndexedRuleEntry[]>>? _sqlUserStringMap;

    private readonly (string PropertyName, Dictionary<long, IndexedRuleEntry[]> ByValue)[]? _sqlUserInt64List;
    private readonly Dictionary<string, Dictionary<long, IndexedRuleEntry[]>>? _sqlUserInt64Map;

    private readonly (string PropertyName, IndexedRuleEntry[]? TrueEntries, IndexedRuleEntry[]? FalseEntries)[]? _sqlUserBoolList;
    private readonly Dictionary<string, (IndexedRuleEntry[]? TrueEntries, IndexedRuleEntry[]? FalseEntries)>? _sqlUserBoolMap;

    private readonly (string PropertyName, Dictionary<string, IndexedRuleEntry[]> ByValue)[]? _corrUserStringList;
    private readonly Dictionary<string, Dictionary<string, IndexedRuleEntry[]>>? _corrUserStringMap;

    private readonly (string PropertyName, Dictionary<object, IndexedRuleEntry[]> ByValue)[]? _corrUserObjectList;
    private readonly Dictionary<string, Dictionary<object, IndexedRuleEntry[]>>? _corrUserObjectMap;

    internal bool IsPureActionlessAlwaysMatch { get; }
    internal bool IsPureAlwaysMatch { get; }
    internal bool HasUserPropertyIndices { get; }
    internal bool HasResidualRules => _residualRules.Length > 0;
    internal IndexedRuleEntry[] AlwaysMatchEntries => _alwaysMatch;

    private TopicRoutingIndex(
        IndexedRuleEntry[] alwaysMatch,
        IndexedRuleEntry[] residualRules,
        Dictionary<string, IndexedRuleEntry[]>? bySubject,
        Dictionary<string, IndexedRuleEntry[]>? byCorrelationId,
        Dictionary<string, IndexedRuleEntry[]>? byMessageId,
        Dictionary<string, IndexedRuleEntry[]>? bySessionId,
        Dictionary<string, IndexedRuleEntry[]>? byContentType,
        Dictionary<string, IndexedRuleEntry[]>? byReplyTo,
        Dictionary<string, IndexedRuleEntry[]>? byTo,
        Dictionary<string, IndexedRuleEntry[]>? byReplyToSessionId,
        Dictionary<string, IndexedRuleEntry[]>? byPartitionKey,
        Dictionary<string, Dictionary<string, IndexedRuleEntry[]>>? sqlUserStringMap,
        Dictionary<string, Dictionary<long, IndexedRuleEntry[]>>? sqlUserInt64Map,
        Dictionary<string, (IndexedRuleEntry[]? TrueEntries, IndexedRuleEntry[]? FalseEntries)>? sqlUserBoolMap,
        Dictionary<string, Dictionary<string, IndexedRuleEntry[]>>? corrUserStringMap,
        Dictionary<string, Dictionary<object, IndexedRuleEntry[]>>? corrUserObjectMap,
        bool allRulesAlwaysMatchUniqueSub,
        bool allAlwaysMatchActionless)
    {
        _alwaysMatch = alwaysMatch;
        _residualRules = residualRules;
        _bySubject = bySubject;
        _byCorrelationId = byCorrelationId;
        _byMessageId = byMessageId;
        _bySessionId = bySessionId;
        _byContentType = byContentType;
        _byReplyTo = byReplyTo;
        _byTo = byTo;
        _byReplyToSessionId = byReplyToSessionId;
        _byPartitionKey = byPartitionKey;

        _sqlUserStringMap = sqlUserStringMap;
        _sqlUserStringList = sqlUserStringMap is null ? null : FlattenMap(sqlUserStringMap);
        _sqlUserInt64Map = sqlUserInt64Map;
        _sqlUserInt64List = sqlUserInt64Map is null ? null : FlattenMap(sqlUserInt64Map);
        _sqlUserBoolMap = sqlUserBoolMap;
        _sqlUserBoolList = sqlUserBoolMap is null ? null : FlattenBoolMap(sqlUserBoolMap);
        _corrUserStringMap = corrUserStringMap;
        _corrUserStringList = corrUserStringMap is null ? null : FlattenMap(corrUserStringMap);
        _corrUserObjectMap = corrUserObjectMap;
        _corrUserObjectList = corrUserObjectMap is null ? null : FlattenMap(corrUserObjectMap);

        HasUserPropertyIndices = sqlUserStringMap is not null
            || sqlUserInt64Map is not null
            || sqlUserBoolMap is not null
            || corrUserStringMap is not null
            || corrUserObjectMap is not null;

        IsPureAlwaysMatch = allRulesAlwaysMatchUniqueSub;
        IsPureActionlessAlwaysMatch = allRulesAlwaysMatchUniqueSub && allAlwaysMatchActionless;
    }

    internal static TopicRoutingIndex Build(
        IReadOnlyList<NativeTopicPublisher.SubscriptionEntry> subscriptions)
    {
        var alwaysMatch = new List<IndexedRuleEntry>();
        var residual = new List<IndexedRuleEntry>();

        Dictionary<string, List<IndexedRuleEntry>>? bySubject = null;
        Dictionary<string, List<IndexedRuleEntry>>? byCorrelationId = null;
        Dictionary<string, List<IndexedRuleEntry>>? byMessageId = null;
        Dictionary<string, List<IndexedRuleEntry>>? bySessionId = null;
        Dictionary<string, List<IndexedRuleEntry>>? byContentType = null;
        Dictionary<string, List<IndexedRuleEntry>>? byReplyTo = null;
        Dictionary<string, List<IndexedRuleEntry>>? byTo = null;
        Dictionary<string, List<IndexedRuleEntry>>? byReplyToSessionId = null;
        Dictionary<string, List<IndexedRuleEntry>>? byPartitionKey = null;

        Dictionary<string, Dictionary<string, List<IndexedRuleEntry>>>? sqlUserString = null;
        Dictionary<string, Dictionary<long, List<IndexedRuleEntry>>>? sqlUserInt64 = null;
        Dictionary<string, (List<IndexedRuleEntry>? TrueList, List<IndexedRuleEntry>? FalseList)>? sqlUserBool = null;
        Dictionary<string, Dictionary<string, List<IndexedRuleEntry>>>? corrUserString = null;
        Dictionary<string, Dictionary<object, List<IndexedRuleEntry>>>? corrUserObject = null;

        bool hasAnyIndexedOrResidual = false;
        bool hasDuplicateAlwaysSub = false;
        bool allAlwaysActionless = true;
        int lastAlwaysSub = -1;
        int globalOrder = 0;

        for (int subIndex = 0; subIndex < subscriptions.Count; subIndex++)
        {
            Rule[] rules = subscriptions[subIndex].Router.RulesSnapshot;
            for (int ruleIndex = 0; ruleIndex < rules.Length; ruleIndex++)
            {
                Rule rule = rules[ruleIndex];
                int order = globalOrder++;

                if (ReferenceEquals(rule, Rule.Default))
                {
                    alwaysMatch.Add(new IndexedRuleEntry(order, subIndex, rule, needsFullCheck: false));
                    if (lastAlwaysSub == subIndex)
                    {
                        hasDuplicateAlwaysSub = true;
                    }
                    lastAlwaysSub = subIndex;
                    if (rule.Action is not null)
                    {
                        allAlwaysActionless = false;
                    }
                    continue;
                }

                if (rule.CorrelationFilter is { } corr)
                {
                    int conditionCount = CountCorrelationConditions(corr);
                    if (conditionCount == 0)
                    {
                        alwaysMatch.Add(new IndexedRuleEntry(order, subIndex, rule, needsFullCheck: false));
                        if (lastAlwaysSub == subIndex)
                        {
                            hasDuplicateAlwaysSub = true;
                        }
                        lastAlwaysSub = subIndex;
                        if (rule.Action is not null)
                        {
                            allAlwaysActionless = false;
                        }
                        continue;
                    }

                    hasAnyIndexedOrResidual = true;
                    bool needsFull = conditionCount > 1;
                    var entry = new IndexedRuleEntry(order, subIndex, rule, needsFull);

                    if (corr.Subject is not null)
                    {
                        AddToBucket(ref bySubject, corr.Subject, entry);
                    }
                    else if (corr.CorrelationId is not null)
                    {
                        AddToBucket(ref byCorrelationId, corr.CorrelationId, entry);
                    }
                    else if (corr.MessageId is not null)
                    {
                        AddToBucket(ref byMessageId, corr.MessageId, entry);
                    }
                    else if (corr.SessionId is not null)
                    {
                        AddToBucket(ref bySessionId, corr.SessionId, entry);
                    }
                    else if (corr.ContentType is not null)
                    {
                        AddToBucket(ref byContentType, corr.ContentType, entry);
                    }
                    else if (corr.ReplyTo is not null)
                    {
                        AddToBucket(ref byReplyTo, corr.ReplyTo, entry);
                    }
                    else if (corr.To is not null)
                    {
                        AddToBucket(ref byTo, corr.To, entry);
                    }
                    else if (corr.ReplyToSessionId is not null)
                    {
                        AddToBucket(ref byReplyToSessionId, corr.ReplyToSessionId, entry);
                    }
                    else if (TryPickCorrelationUserProperty(corr, out string propKey, out object? propVal))
                    {
                        if (propVal is string strVal)
                        {
                            AddToNestedBucket(ref corrUserString, StringComparer.Ordinal, StringComparer.Ordinal, propKey, strVal, entry);
                        }
                        else if (propVal is not null and not byte[])
                        {
                            AddToNestedBucket(ref corrUserObject, StringComparer.Ordinal, EqualityComparer<object>.Default, propKey, propVal, entry);
                        }
                        else
                        {
                            residual.Add(new IndexedRuleEntry(order, subIndex, rule, needsFullCheck: true));
                        }
                    }
                    else
                    {
                        residual.Add(new IndexedRuleEntry(order, subIndex, rule, needsFullCheck: true));
                    }

                    continue;
                }

                if (rule.SqlFilter is { } sql)
                {
                    SqlIndexHint hint = sql.IndexHint;
                    switch (hint.Kind)
                    {
                        case SqlIndexKind.AlwaysFalse:
                            // Never matches; skip indexing completely.
                            hasAnyIndexedOrResidual = true;
                            continue;

                        case SqlIndexKind.AlwaysTrue:
                            alwaysMatch.Add(new IndexedRuleEntry(order, subIndex, rule, needsFullCheck: false));
                            if (lastAlwaysSub == subIndex)
                            {
                                hasDuplicateAlwaysSub = true;
                            }
                            lastAlwaysSub = subIndex;
                            if (rule.Action is not null)
                            {
                                allAlwaysActionless = false;
                            }
                            continue;

                        case SqlIndexKind.SystemStringEquals:
                            hasAnyIndexedOrResidual = true;
                            var sysEntry = new IndexedRuleEntry(order, subIndex, rule, hint.NeedsFullCheck);
                            switch (hint.PropertyName)
                            {
                                case "Subject": AddToBucket(ref bySubject, hint.StringValue!, sysEntry); break;
                                case "CorrelationId": AddToBucket(ref byCorrelationId, hint.StringValue!, sysEntry); break;
                                case "MessageId": AddToBucket(ref byMessageId, hint.StringValue!, sysEntry); break;
                                case "SessionId": AddToBucket(ref bySessionId, hint.StringValue!, sysEntry); break;
                                case "ContentType": AddToBucket(ref byContentType, hint.StringValue!, sysEntry); break;
                                case "ReplyTo": AddToBucket(ref byReplyTo, hint.StringValue!, sysEntry); break;
                                case "To": AddToBucket(ref byTo, hint.StringValue!, sysEntry); break;
                                case "ReplyToSessionId": AddToBucket(ref byReplyToSessionId, hint.StringValue!, sysEntry); break;
                                case "PartitionKey": AddToBucket(ref byPartitionKey, hint.StringValue!, sysEntry); break;
                                default:
                                    residual.Add(new IndexedRuleEntry(order, subIndex, rule, needsFullCheck: true));
                                    break;
                            }
                            continue;

                        case SqlIndexKind.UserStringEquals:
                            hasAnyIndexedOrResidual = true;
                            AddToNestedBucket(
                                ref sqlUserString,
                                StringComparer.OrdinalIgnoreCase,
                                StringComparer.Ordinal,
                                hint.PropertyName!,
                                hint.StringValue!,
                                new IndexedRuleEntry(order, subIndex, rule, hint.NeedsFullCheck));
                            continue;

                        case SqlIndexKind.UserInt64Equals:
                            hasAnyIndexedOrResidual = true;
                            AddToNestedBucket(
                                ref sqlUserInt64,
                                StringComparer.OrdinalIgnoreCase,
                                EqualityComparer<long>.Default,
                                hint.PropertyName!,
                                hint.Int64Value,
                                new IndexedRuleEntry(order, subIndex, rule, hint.NeedsFullCheck));
                            continue;

                        case SqlIndexKind.UserBoolEquals:
                            hasAnyIndexedOrResidual = true;
                            AddToBoolBucket(
                                ref sqlUserBool,
                                hint.PropertyName!,
                                hint.BoolValue,
                                new IndexedRuleEntry(order, subIndex, rule, hint.NeedsFullCheck));
                            continue;
                    }
                }

                hasAnyIndexedOrResidual = true;
                residual.Add(new IndexedRuleEntry(order, subIndex, rule, needsFullCheck: true));
            }
        }

        bool pureAlways = !hasAnyIndexedOrResidual && !hasDuplicateAlwaysSub && alwaysMatch.Count > 0;

        return new TopicRoutingIndex(
            alwaysMatch: [.. alwaysMatch],
            residualRules: [.. residual],
            bySubject: Freeze(bySubject),
            byCorrelationId: Freeze(byCorrelationId),
            byMessageId: Freeze(byMessageId),
            bySessionId: Freeze(bySessionId),
            byContentType: Freeze(byContentType),
            byReplyTo: Freeze(byReplyTo),
            byTo: Freeze(byTo),
            byReplyToSessionId: Freeze(byReplyToSessionId),
            byPartitionKey: Freeze(byPartitionKey),
            sqlUserStringMap: FreezeNested(sqlUserString, StringComparer.OrdinalIgnoreCase),
            sqlUserInt64Map: FreezeNested(sqlUserInt64, StringComparer.OrdinalIgnoreCase),
            sqlUserBoolMap: FreezeBoolMap(sqlUserBool),
            corrUserStringMap: FreezeNested(corrUserString, StringComparer.Ordinal),
            corrUserObjectMap: FreezeNested(corrUserObject, StringComparer.Ordinal),
            allRulesAlwaysMatchUniqueSub: pureAlways,
            allAlwaysMatchActionless: allAlwaysActionless);
    }

    internal int CollectMatches(
        AmqpEnvelope envelope,
        string? messageId,
        string? correlationId,
        ref RoutingPropertyCache propertyCache,
        ref List<IndexedRuleEntry>? multiMatches,
        out IndexedRuleEntry singleMatch)
    {
        int count = 0;
        singleMatch = default;

        // When application properties contain case-colliding keys (e.g. "color" and "COLOR"),
        // SQL exact-case lookup precedence cannot be satisfied by case-folded user buckets.
        // Fall back to direct per-subscription evaluation in NativeTopicPublisher.
        if (HasUserPropertyIndices)
        {
            CaseInsensitivePropertyDictionary appProps = propertyCache.GetApplication();
            if (appProps.HasCaseCollision)
            {
                return -1;
            }
        }

        // 1. Always-match rules
        for (int i = 0; i < _alwaysMatch.Length; i++)
        {
            RecordMatch(_alwaysMatch[i], ref count, ref singleMatch, ref multiMatches);
        }

        // 2. System field equality buckets
        AmqpProperties? props = envelope.Properties;
        if (_bySubject is not null && props?.Subject is { } subject &&
            _bySubject.TryGetValue(subject, out IndexedRuleEntry[]? subjectEntries))
        {
            EvaluateBucket(subjectEntries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
        }

        if (_byCorrelationId is not null && correlationId is not null &&
            _byCorrelationId.TryGetValue(correlationId, out IndexedRuleEntry[]? corrEntries))
        {
            EvaluateBucket(corrEntries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
        }

        if (_byMessageId is not null && messageId is not null &&
            _byMessageId.TryGetValue(messageId, out IndexedRuleEntry[]? msgIdEntries))
        {
            EvaluateBucket(msgIdEntries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
        }

        if (_bySessionId is not null && props?.GroupId is { } sessionId &&
            _bySessionId.TryGetValue(sessionId, out IndexedRuleEntry[]? sessionEntries))
        {
            EvaluateBucket(sessionEntries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
        }

        if (_byContentType is not null && props?.ContentType?.Value is { } contentType &&
            _byContentType.TryGetValue(contentType, out IndexedRuleEntry[]? ctEntries))
        {
            EvaluateBucket(ctEntries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
        }

        if (_byReplyTo is not null && props?.ReplyTo is { } replyTo &&
            _byReplyTo.TryGetValue(replyTo, out IndexedRuleEntry[]? replyToEntries))
        {
            EvaluateBucket(replyToEntries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
        }

        if (_byTo is not null && props?.To is { } to &&
            _byTo.TryGetValue(to, out IndexedRuleEntry[]? toEntries))
        {
            EvaluateBucket(toEntries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
        }

        if (_byReplyToSessionId is not null && props?.ReplyToGroupId is { } replyToSessionId &&
            _byReplyToSessionId.TryGetValue(replyToSessionId, out IndexedRuleEntry[]? rtsEntries))
        {
            EvaluateBucket(rtsEntries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
        }

        if (_byPartitionKey is not null && envelope.PartitionKey is { } partitionKey &&
            _byPartitionKey.TryGetValue(partitionKey, out IndexedRuleEntry[]? pkEntries))
        {
            EvaluateBucket(pkEntries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
        }

        // 3. User property equality buckets
        if (HasUserPropertyIndices)
        {
            CaseInsensitivePropertyDictionary appProps = propertyCache.GetApplication();
            if (appProps.Count > 0)
            {
                CollectUserMatches(appProps, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
            }
        }

        // 4. Residual rules (non-indexable predicates)
        if (_residualRules.Length > 0)
        {
            CaseInsensitivePropertyDictionary sysProps = propertyCache.GetSystem();
            CaseInsensitivePropertyDictionary appProps = propertyCache.GetApplication();
            for (int i = 0; i < _residualRules.Length; i++)
            {
                IndexedRuleEntry entry = _residualRules[i];
                if (entry.Rule.Filter(sysProps, appProps))
                {
                    RecordMatch(entry, ref count, ref singleMatch, ref multiMatches);
                }
            }
        }

        return count;
    }

    private void CollectUserMatches(
        CaseInsensitivePropertyDictionary appProps,
        ref RoutingPropertyCache propertyCache,
        ref int count,
        ref IndexedRuleEntry singleMatch,
        ref List<IndexedRuleEntry>? multiMatches)
    {
        if (_sqlUserStringList is not null)
        {
            if (_sqlUserStringList.Length <= appProps.Count)
            {
                for (int i = 0; i < _sqlUserStringList.Length; i++)
                {
                    (string propName, Dictionary<string, IndexedRuleEntry[]> byValue) = _sqlUserStringList[i];
                    if (appProps.TryGetValueIgnoreCase(propName, out object? val) &&
                        val is string strVal &&
                        byValue.TryGetValue(strVal, out IndexedRuleEntry[]? entries))
                    {
                        EvaluateBucket(entries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
                    }
                }
            }
            else
            {
                foreach (KeyValuePair<string, object?> pair in appProps)
                {
                    if (pair.Value is string strVal &&
                        _sqlUserStringMap!.TryGetValue(pair.Key, out Dictionary<string, IndexedRuleEntry[]>? byValue) &&
                        byValue.TryGetValue(strVal, out IndexedRuleEntry[]? entries))
                    {
                        EvaluateBucket(entries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
                    }
                }
            }
        }

        if (_sqlUserInt64List is not null)
        {
            if (_sqlUserInt64List.Length <= appProps.Count)
            {
                for (int i = 0; i < _sqlUserInt64List.Length; i++)
                {
                    (string propName, Dictionary<long, IndexedRuleEntry[]> byValue) = _sqlUserInt64List[i];
                    if (appProps.TryGetValueIgnoreCase(propName, out object? val))
                    {
                        EvaluateInt64Value(val, byValue, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
                    }
                }
            }
            else
            {
                foreach (KeyValuePair<string, object?> pair in appProps)
                {
                    if (pair.Value is not null &&
                        _sqlUserInt64Map!.TryGetValue(pair.Key, out Dictionary<long, IndexedRuleEntry[]>? byValue))
                    {
                        EvaluateInt64Value(pair.Value, byValue, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
                    }
                }
            }
        }

        if (_sqlUserBoolList is not null)
        {
            if (_sqlUserBoolList.Length <= appProps.Count)
            {
                for (int i = 0; i < _sqlUserBoolList.Length; i++)
                {
                    (string propName, IndexedRuleEntry[]? trueEntries, IndexedRuleEntry[]? falseEntries) = _sqlUserBoolList[i];
                    if (appProps.TryGetValueIgnoreCase(propName, out object? val) && val is bool b)
                    {
                        IndexedRuleEntry[]? entries = b ? trueEntries : falseEntries;
                        if (entries is not null)
                        {
                            EvaluateBucket(entries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
                        }
                    }
                }
            }
            else
            {
                foreach (KeyValuePair<string, object?> pair in appProps)
                {
                    if (pair.Value is bool b &&
                        _sqlUserBoolMap!.TryGetValue(pair.Key, out (IndexedRuleEntry[]? TrueEntries, IndexedRuleEntry[]? FalseEntries) buckets))
                    {
                        IndexedRuleEntry[]? entries = b ? buckets.TrueEntries : buckets.FalseEntries;
                        if (entries is not null)
                        {
                            EvaluateBucket(entries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
                        }
                    }
                }
            }
        }

        if (_corrUserStringList is not null)
        {
            if (_corrUserStringList.Length <= appProps.Count)
            {
                for (int i = 0; i < _corrUserStringList.Length; i++)
                {
                    (string propName, Dictionary<string, IndexedRuleEntry[]> byValue) = _corrUserStringList[i];
                    if (appProps.TryGetValue(propName, out object? val) &&
                        val is string strVal &&
                        byValue.TryGetValue(strVal, out IndexedRuleEntry[]? entries))
                    {
                        EvaluateBucket(entries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
                    }
                }
            }
            else
            {
                foreach (KeyValuePair<string, object?> pair in appProps)
                {
                    if (pair.Value is string strVal &&
                        _corrUserStringMap!.TryGetValue(pair.Key, out Dictionary<string, IndexedRuleEntry[]>? byValue) &&
                        byValue.TryGetValue(strVal, out IndexedRuleEntry[]? entries))
                    {
                        EvaluateBucket(entries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
                    }
                }
            }
        }

        if (_corrUserObjectList is not null)
        {
            if (_corrUserObjectList.Length <= appProps.Count)
            {
                for (int i = 0; i < _corrUserObjectList.Length; i++)
                {
                    (string propName, Dictionary<object, IndexedRuleEntry[]> byValue) = _corrUserObjectList[i];
                    if (appProps.TryGetValue(propName, out object? val) &&
                        val is not null &&
                        byValue.TryGetValue(val, out IndexedRuleEntry[]? entries))
                    {
                        EvaluateBucket(entries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
                    }
                }
            }
            else
            {
                foreach (KeyValuePair<string, object?> pair in appProps)
                {
                    if (pair.Value is not null &&
                        _corrUserObjectMap!.TryGetValue(pair.Key, out Dictionary<object, IndexedRuleEntry[]>? byValue) &&
                        byValue.TryGetValue(pair.Value, out IndexedRuleEntry[]? entries))
                    {
                        EvaluateBucket(entries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
                    }
                }
            }
        }
    }

    private static void EvaluateInt64Value(
        object? value,
        Dictionary<long, IndexedRuleEntry[]> byValue,
        ref RoutingPropertyCache propertyCache,
        ref int count,
        ref IndexedRuleEntry singleMatch,
        ref List<IndexedRuleEntry>? multiMatches)
    {
        if (TryGetExactInt64(value, out long int64Val, out bool ambiguousFloat))
        {
            if (byValue.TryGetValue(int64Val, out IndexedRuleEntry[]? entries))
            {
                EvaluateBucket(entries, ref propertyCache, ref count, ref singleMatch, ref multiMatches);
            }
        }
        else if (ambiguousFloat)
        {
            CaseInsensitivePropertyDictionary sysProps = propertyCache.GetSystem();
            CaseInsensitivePropertyDictionary appProps = propertyCache.GetApplication();
            foreach (IndexedRuleEntry[] entries in byValue.Values)
            {
                for (int i = 0; i < entries.Length; i++)
                {
                    if (entries[i].Rule.Filter(sysProps, appProps))
                    {
                        RecordMatch(entries[i], ref count, ref singleMatch, ref multiMatches);
                    }
                }
            }
        }
    }

    private static bool TryGetExactInt64(object? value, out long result, out bool ambiguousFloat)
    {
        ambiguousFloat = false;
        switch (value)
        {
            case long l: result = l; return true;
            case int i: result = i; return true;
            case short s: result = s; return true;
            case byte b: result = b; return true;
            case sbyte sb: result = sb; return true;
            case ushort us: result = us; return true;
            case uint ui: result = ui; return true;
            case ulong ul when ul <= long.MaxValue: result = (long)ul; return true;
            case decimal m when m == Math.Truncate(m) && m >= long.MinValue && m <= long.MaxValue:
                result = (long)m;
                return true;
            case double d when double.IsFinite(d):
                if (Math.Abs(d) < 9007199254740992.0)
                {
                    if (d == Math.Truncate(d))
                    {
                        result = (long)d;
                        return true;
                    }
                    result = 0;
                    return false;
                }
                ambiguousFloat = true;
                result = 0;
                return false;
            case float f when float.IsFinite(f):
                if (Math.Abs(f) < 16777216.0f)
                {
                    if (f == Math.Truncate(f))
                    {
                        result = (long)f;
                        return true;
                    }
                    result = 0;
                    return false;
                }
                ambiguousFloat = true;
                result = 0;
                return false;
            default:
                result = 0;
                return false;
        }
    }

    private static void EvaluateBucket(
        IndexedRuleEntry[] entries,
        ref RoutingPropertyCache propertyCache,
        ref int count,
        ref IndexedRuleEntry singleMatch,
        ref List<IndexedRuleEntry>? multiMatches)
    {
        for (int i = 0; i < entries.Length; i++)
        {
            IndexedRuleEntry entry = entries[i];
            if (!entry.NeedsFullCheck || entry.Rule.Filter(propertyCache.GetSystem(), propertyCache.GetApplication()))
            {
                RecordMatch(entry, ref count, ref singleMatch, ref multiMatches);
            }
        }
    }

    private static void RecordMatch(
        IndexedRuleEntry entry,
        ref int count,
        ref IndexedRuleEntry singleMatch,
        ref List<IndexedRuleEntry>? multiMatches)
    {
        if (count == 0)
        {
            singleMatch = entry;
            count = 1;
            return;
        }

        if (count == 1)
        {
            multiMatches ??= [with(4)];
            multiMatches.Add(singleMatch);
        }

        multiMatches!.Add(entry);
        count++;
    }

    private static int CountCorrelationConditions(CorrelationFilter filter)
    {
        int count = filter.ApplicationProperties.Count;
        if (filter.CorrelationId is not null)
        {
            count++;
        }
        if (filter.MessageId is not null)
        {
            count++;
        }
        if (filter.To is not null)
        {
            count++;
        }
        if (filter.ReplyTo is not null)
        {
            count++;
        }
        if (filter.Subject is not null)
        {
            count++;
        }
        if (filter.SessionId is not null)
        {
            count++;
        }
        if (filter.ReplyToSessionId is not null)
        {
            count++;
        }
        if (filter.ContentType is not null)
        {
            count++;
        }

        return count;
    }

    private static bool TryPickCorrelationUserProperty(
        CorrelationFilter filter,
        out string key,
        out object? value)
    {
        KeyValuePair<string, object?>[] entries = filter.ApplicationPropertyEntries;
        for (int i = 0; i < entries.Length; i++)
        {
            if (entries[i].Value is string)
            {
                key = entries[i].Key;
                value = entries[i].Value;
                return true;
            }
        }

        for (int i = 0; i < entries.Length; i++)
        {
            if (entries[i].Value is not null and not byte[])
            {
                key = entries[i].Key;
                value = entries[i].Value;
                return true;
            }
        }

        key = string.Empty;
        value = null;
        return false;
    }

    private static void AddToBucket(
        ref Dictionary<string, List<IndexedRuleEntry>>? map,
        string value,
        IndexedRuleEntry entry)
    {
        map ??= [with(StringComparer.Ordinal)];
        if (!map.TryGetValue(value, out List<IndexedRuleEntry>? list))
        {
            list = [with(1)];
            map.Add(value, list);
        }

        list.Add(entry);
    }

    private static void AddToNestedBucket<TVal>(
        ref Dictionary<string, Dictionary<TVal, List<IndexedRuleEntry>>>? map,
        IEqualityComparer<string> keyComparer,
        IEqualityComparer<TVal> valComparer,
        string propertyName,
        TVal value,
        IndexedRuleEntry entry)
        where TVal : notnull
    {
        map ??= [with(keyComparer)];
        if (!map.TryGetValue(propertyName, out Dictionary<TVal, List<IndexedRuleEntry>>? inner))
        {
            inner = [with(valComparer)];
            map.Add(propertyName, inner);
        }

        if (!inner.TryGetValue(value, out List<IndexedRuleEntry>? list))
        {
            list = [with(1)];
            inner.Add(value, list);
        }

        list.Add(entry);
    }

    private static void AddToBoolBucket(
        ref Dictionary<string, (List<IndexedRuleEntry>? TrueList, List<IndexedRuleEntry>? FalseList)>? map,
        string propertyName,
        bool value,
        IndexedRuleEntry entry)
    {
        map ??= [with(StringComparer.OrdinalIgnoreCase)];
        map.TryGetValue(propertyName, out (List<IndexedRuleEntry>? TrueList, List<IndexedRuleEntry>? FalseList) pair);
        if (value)
        {
            pair.TrueList ??= [with(1)];
            pair.TrueList.Add(entry);
        }
        else
        {
            pair.FalseList ??= [with(1)];
            pair.FalseList.Add(entry);
        }

        map[propertyName] = pair;
    }

    private static Dictionary<string, IndexedRuleEntry[]>? Freeze(
        Dictionary<string, List<IndexedRuleEntry>>? source)
    {
        if (source is null)
        {
            return null;
        }

        var result = new Dictionary<string, IndexedRuleEntry[]>(source.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, List<IndexedRuleEntry>> pair in source)
        {
            result.Add(pair.Key, [.. pair.Value]);
        }

        return result;
    }

    private static Dictionary<string, Dictionary<TVal, IndexedRuleEntry[]>>? FreezeNested<TVal>(
        Dictionary<string, Dictionary<TVal, List<IndexedRuleEntry>>>? source,
        IEqualityComparer<string> keyComparer)
        where TVal : notnull
    {
        if (source is null)
        {
            return null;
        }

        var result = new Dictionary<string, Dictionary<TVal, IndexedRuleEntry[]>>(source.Count, keyComparer);
        foreach (KeyValuePair<string, Dictionary<TVal, List<IndexedRuleEntry>>> outer in source)
        {
            var inner = new Dictionary<TVal, IndexedRuleEntry[]>(outer.Value.Count, outer.Value.Comparer);
            foreach (KeyValuePair<TVal, List<IndexedRuleEntry>> pair in outer.Value)
            {
                inner.Add(pair.Key, [.. pair.Value]);
            }

            result.Add(outer.Key, inner);
        }

        return result;
    }

    private static Dictionary<string, (IndexedRuleEntry[]? TrueEntries, IndexedRuleEntry[]? FalseEntries)>? FreezeBoolMap(
        Dictionary<string, (List<IndexedRuleEntry>? TrueList, List<IndexedRuleEntry>? FalseList)>? source)
    {
        if (source is null)
        {
            return null;
        }

        var result = new Dictionary<string, (IndexedRuleEntry[]?, IndexedRuleEntry[]?)>(source.Count, StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, (List<IndexedRuleEntry>? TrueList, List<IndexedRuleEntry>? FalseList)> pair in source)
        {
            result.Add(
                pair.Key,
                (pair.Value.TrueList is null ? null : [.. pair.Value.TrueList],
                 pair.Value.FalseList is null ? null : [.. pair.Value.FalseList]));
        }

        return result;
    }

    private static (string PropertyName, Dictionary<TVal, IndexedRuleEntry[]> ByValue)[] FlattenMap<TVal>(
        Dictionary<string, Dictionary<TVal, IndexedRuleEntry[]>> map)
        where TVal : notnull
    {
        var list = new (string, Dictionary<TVal, IndexedRuleEntry[]>)[map.Count];
        int i = 0;
        foreach (KeyValuePair<string, Dictionary<TVal, IndexedRuleEntry[]>> pair in map)
        {
            list[i++] = (pair.Key, pair.Value);
        }

        return list;
    }

    private static (string PropertyName, IndexedRuleEntry[]? TrueEntries, IndexedRuleEntry[]? FalseEntries)[] FlattenBoolMap(
        Dictionary<string, (IndexedRuleEntry[]? TrueEntries, IndexedRuleEntry[]? FalseEntries)> map)
    {
        var list = new (string, IndexedRuleEntry[]?, IndexedRuleEntry[]?)[map.Count];
        int i = 0;
        foreach (KeyValuePair<string, (IndexedRuleEntry[]? TrueEntries, IndexedRuleEntry[]? FalseEntries)> pair in map)
        {
            list[i++] = (pair.Key, pair.Value.TrueEntries, pair.Value.FalseEntries);
        }

        return list;
    }
}

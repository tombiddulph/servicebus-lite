using System.Collections;
using System.Globalization;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Faults;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;
using SettlementResult = ServiceBusLite.Broker.SettlementResult;

namespace ServiceBusLite.Native.Management;

internal sealed partial class NativeManagementEndpoint
{
    private const string ScheduledEnqueueTimeKey = "x-opt-scheduled-enqueue-time";
    private const string PeekOperation = "com.microsoft:peek-message";
    private const string ReceiveBySequenceOperation = "com.microsoft:receive-by-sequence-number";
    private const string ScheduleOperation = "com.microsoft:schedule-message";
    private const string CancelOperation = "com.microsoft:cancel-scheduled-message";
    private const string RenewLockOperation = "com.microsoft:renew-lock";
    private const string UpdateDispositionOperation = "com.microsoft:update-disposition";
    private const string RenewSessionLockOperation = "com.microsoft:renew-session-lock";
    private const string GetSessionStateOperation = "com.microsoft:get-session-state";
    private const string SetSessionStateOperation = "com.microsoft:set-session-state";
    private const string GetMessageSessionsOperation = "com.microsoft:get-message-sessions";
    private const string DeleteMessagesOperation = "com.microsoft:batch-delete-messages";
    // The managed endpoints return typed arrays for these fields; the SDK
    // decodes them as AMQP arrays, not as heterogeneous lists.
    private const byte LongFormatCode = 0x81;
    private const byte TimestampFormatCode = 0x83;
    private const byte String32FormatCode = 0xb1;

    private byte[] ProcessRequest(
        LinkRegistration registration,
        long connectionId,
        byte[] requestPayload,
        AmqpEnvelope request)
    {
        string operation = ReadString(request.ApplicationProperties, "operation") ?? string.Empty;
        bool authorized;
        try
        {
            authorized = _authorizer(connectionId, registration.Binding.Address, operation);
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or StackOverflowException))
        {
            authorized = false;
        }

        if (!authorized)
        {
            return TryEncodeReply(
                requestPayload,
                Status(401, "Unauthorized", UnauthorizedAccessCondition),
                EmptyMap()) ?? EncodeReplyWithoutRequest(
                    Status(401, "Unauthorized", UnauthorizedAccessCondition));
        }

        if (!_registry.IsCurrent(registration.Binding))
        {
            _onMissingEntity?.Invoke(
                MissingEntityOperation.AmqpManagementRequest,
                NativeMissingEntityTracker.InferEntityType(registration.Binding.EntityName, preferQueueForSingleSegment: false),
                registration.Binding.EntityName);
            string description = $"The messaging entity '{registration.Binding.EntityName}' could not be found.";
            return TryEncodeReply(requestPayload, Status(404, description, "amqp:not-found"), EmptyMap()) ??
                EncodeReplyWithoutRequest(Status(404, description, "amqp:not-found"));
        }

        var requestTime = registration.Binding.RootQueue.Clock.GetUtcNow();

        if (request.Body.Kind != AmqpBodyKind.AmqpValue || request.Body.Value is not AmqpMap body)
        {
            return Reply(requestPayload, Status(400, "Invalid or unsupported management request."), EmptyMap());
        }

        string? associatedLinkName = ReadString(request.ApplicationProperties, "associated-link-name");
        string? sessionOwner = ResolveSessionOwner(connectionId, associatedLinkName);
        Dictionary<string, object?> properties = Status(200);
        AmqpMap responseBody;
        MessageQueue queue = registration.Binding.Queue;
        bool scheduleOnly = IsScheduleOnly(registration.Binding);
        NativeFaultDecision? fault = null;
        NativeOperation? faultOperationScope = null;
        if (_faults is not null)
        {
            FaultOperation faultOperation = MapFaultOperation(operation);
            fault = _faults.Intercept(faultOperation, registration.Binding.Address);
            if (fault is not null)
            {
                string targetKindForFault = queue.TopicName is null ? "queue" : "topic";
                string logOperationForFault = faultOperation switch
                {
                    FaultOperation.Send => "publish",
                    FaultOperation.Receive => "receive",
                    FaultOperation.Settle => "settlement",
                    _ => "management"
                };
                faultOperationScope = NativeFaultTelemetry.StartForFault(
                    fault, logOperationForFault, targetKindForFault, registration.Binding.Address);
                if (fault.Type == FaultType.Latency)
                {
                    NativeFaultManager.Wait(fault, registration.Handle.Closed);
                }
                else
                {
                    try
                    {
                        switch (fault.Type)
                        {
                            case FaultType.ServerBusy:
                                return Reply(requestPayload,
                                    Status(503, "Injected transient server-busy fault.", ServerBusyCondition), EmptyMap());
                            case FaultType.MessageLockLost:
                                ReleaseFaultedMessageLocks(queue, body, operation);
                                return Reply(requestPayload,
                                    Status(410, "Message lock was lost.", NativeFaultErrors.MessageLockLostCondition),
                                    EmptyMap());
                            case FaultType.SessionLockLost:
                                ReleaseFaultedSessionLock(queue, body, operation, sessionOwner);
                                return Reply(requestPayload,
                                    Status(410, "Session lock was lost.", NativeFaultErrors.SessionLockLostCondition),
                                    EmptyMap());
                            case FaultType.DetachLink:
                                registration.Handle.Close(NativeFaultErrors.DetachForced());
                                return Reply(requestPayload,
                                    Status(503, "Injected forced link detach fault.", ServerBusyCondition), EmptyMap());
                            case FaultType.CloseConnection:
                                registration.Handle.CloseConnection(NativeFaultErrors.ConnectionForced());
                                return Reply(requestPayload,
                                    Status(503, "Injected forced connection close fault.", ServerBusyCondition), EmptyMap());
                        }
                    }
                    finally
                    {
                        faultOperationScope?.Dispose();
                        faultOperationScope = null;
                    }
                }
            }
        }

        try
        {
            if (IsRuleOperation(operation))
            {
                responseBody = ProcessRuleRequest(registration.Binding, operation, body, properties);
            }
            else
            {
                lock (queue.SyncRoot)
                {
                    // Bulk removal does not otherwise touch activity. Persist before deleting.
                    if (operation == DeleteMessagesOperation)
                    {
                        queue.RecordActivity(requestTime);
                    }
                    responseBody = operation switch
                    {
                        PeekOperation when !scheduleOnly => Peek(queue, body, properties, sessionOwner),
                        ReceiveBySequenceOperation when !scheduleOnly =>
                            queue.CanReceive ? ReceiveBySequenceNumber(queue, body, properties, sessionOwner) : Disabled(properties),
                        ScheduleOperation when registration.Binding.AllowSend =>
                            queue.CanSend ? Schedule(queue, body, scheduleOnly) : Disabled(properties),
                        CancelOperation when registration.Binding.AllowSend =>
                            queue.CanSend ? Cancel(queue, body, properties) : Disabled(properties),
                        RenewLockOperation when !scheduleOnly => RenewLock(queue, body, properties),
                        UpdateDispositionOperation when !scheduleOnly =>
                            UpdateDisposition(queue, body, properties, sessionOwner),
                        RenewSessionLockOperation when !scheduleOnly =>
                            RenewSessionLock(queue, body, properties, sessionOwner),
                        GetSessionStateOperation when !scheduleOnly =>
                            GetSessionState(queue, body, properties, sessionOwner),
                        SetSessionStateOperation when !scheduleOnly =>
                            SetSessionState(queue, body, properties, sessionOwner),
                        GetMessageSessionsOperation when !scheduleOnly => GetMessageSessions(queue, body),
                        DeleteMessagesOperation when !scheduleOnly =>
                            queue.CanReceive ? DeleteMessages(queue, body, properties, sessionOwner) : Disabled(properties),
                        _ => throw new ArgumentException("Unsupported management operation."),
                    };
                }
            }
            // Most operations already advanced the timestamp. Backfill only if the
            // operation did not record activity (for example an empty request).
            registration.Binding.RootQueue.RecordActivity(requestTime);
        }
        catch (ObjectDisposedException)
        {
            properties = Status(404);
            responseBody = EmptyMap();
        }
        catch (SqliteException exception)
        {
            bool busy = IsBusy(exception);
            properties = Status(
                busy ? 503 : 500,
                busy ? "Message storage is busy." : "Message storage failed.",
                busy ? ServerBusyCondition : InternalErrorCondition);
            responseBody = EmptyMap();
        }
        catch (Exception exception) when (IsInvalidRequestException(exception))
        {
            properties = Status(400, "Invalid or unsupported management request.");
            responseBody = EmptyMap();
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or StackOverflowException))
        {
            properties = Status(500, "Management operation failed.");
            responseBody = EmptyMap();
        }
        if (fault is { Type: FaultType.Latency } && faultOperationScope is not null &&
            properties.TryGetValue("statusCode", out object? status) && status is int code && code < 400)
        {
            faultOperationScope.Succeed();
        }

        faultOperationScope?.Dispose();
        return Reply(requestPayload, properties, responseBody);
    }

    private static FaultOperation MapFaultOperation(string operation) => operation switch
    {
        ScheduleOperation => FaultOperation.Send,
        RenewLockOperation or RenewSessionLockOperation => FaultOperation.RenewLock,
        UpdateDispositionOperation => FaultOperation.Settle,
        ReceiveBySequenceOperation => FaultOperation.Receive,
        _ => FaultOperation.Management
    };

    private static void ReleaseFaultedMessageLocks(MessageQueue queue, AmqpMap body, string operation)
    {
        if (operation is not (RenewLockOperation or UpdateDispositionOperation))
        {
            return;
        }

        try
        {
            lock (queue.SyncRoot)
            {
                foreach (Guid token in ReadGuids(body, "lock-tokens"))
                {
                    _ = queue.ReleaseLock(ToHex(token));
                }
            }
        }
        catch (Exception exception) when (exception is ObjectDisposedException or InvalidOperationException or
            ArgumentException or InvalidCastException or SqliteException)
        {
            // Releasing the simulated lost lock is best effort.
        }
    }

    private static void ReleaseFaultedSessionLock(MessageQueue queue, AmqpMap body, string operation,
        string? owner)
    {
        if (operation is not (RenewSessionLockOperation or UpdateDispositionOperation) || owner is null)
        {
            return;
        }

        try
        {
            string? sessionId = ReadSessionId(body);
            if (sessionId is null)
            {
                return;
            }

            lock (queue.SyncRoot)
            {
                if (queue.ReleaseSessionLock(sessionId, owner))
                {
                    queue.NotifyWaiters();
                }
            }
        }
        catch (Exception exception) when (exception is ObjectDisposedException or InvalidOperationException or
            ArgumentException or SqliteException)
        {
            // Releasing the simulated lost session lock is best effort.
        }
    }

    private string? ResolveSessionOwner(long connectionId, string? associatedLinkName)
    {
        if (_sessionOwnerResolver is null || string.IsNullOrWhiteSpace(associatedLinkName))
        {
            return null;
        }

        try
        {
            return _sessionOwnerResolver(connectionId, associatedLinkName);
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or StackOverflowException))
        {
            return null;
        }
    }

    private static bool IsScheduleOnly(NativeEntityBinding binding) =>
        binding.RootQueue.Name.EndsWith("/$scheduled", StringComparison.OrdinalIgnoreCase);

    private static AmqpMap Peek(
        MessageQueue queue,
        AmqpMap body,
        Dictionary<string, object?> properties,
        string? owner)
    {
        long from = ReadInt64(body, "from-sequence-number");
        int count = ReadInt32(body, "message-count");
        if (count is <= 0 or > MaxPeekMessages)
        {
            throw new ArgumentOutOfRangeException(nameof(body), "The peek message count is out of range.");
        }

        string? sessionId = ReadSessionId(body);
        if (queue.RequiresSession)
        {
            if (sessionId is null)
            {
                throw new ArgumentException("SessionId is required for session-enabled entities.");
            }

            if (owner is null || !queue.ValidateSessionLock(sessionId, owner))
            {
                return SessionLockLost(properties);
            }
        }
        else if (sessionId is not null)
        {
            throw new ArgumentException("SessionId is only valid for session-enabled entities.");
        }

        var messages = new List<AmqpMap>();
        foreach (ReceivedMessage message in queue.PeekForDelivery(count, from, sessionId))
        {
            messages.Add(MessageEntry(message, peek: true, includeLockToken: false));
        }

        if (messages.Count == 0)
        {
            properties["statusCode"] = 204;
        }

        return MapOf(new KeyValuePair<string, object?>("messages", messages));
    }

    private static AmqpMap ReceiveBySequenceNumber(
        MessageQueue queue,
        AmqpMap body,
        Dictionary<string, object?> properties,
        string? owner)
    {
        long[] sequenceNumbers = ReadSequenceNumbers(body);
        if (sequenceNumbers.Length == 0)
        {
            throw new ArgumentException("At least one deferred sequence number is required.");
        }

        if (!TryGet(body, "receiver-settle-mode", out object? settleMode))
        {
            throw new ArgumentException("Missing receiver-settle-mode.");
        }

        ReceiveMode mode = ReadUInt32(settleMode) switch
        {
            0 => ReceiveMode.ReceiveAndDelete,
            1 => ReceiveMode.PeekLock,
            _ => throw new ArgumentException("Invalid receiver-settle-mode."),
        };
        string? sessionId = ReadSessionId(body);
        IReadOnlyList<ReceivedMessage> receivedMessages;
        if (queue.RequiresSession)
        {
            if (sessionId is null)
            {
                throw new ArgumentException("SessionId is required for session-enabled entities.");
            }

            if (owner is null || !queue.ValidateSessionLock(sessionId, owner))
            {
                return SessionLockLost(properties);
            }

            IReadOnlyList<ReceivedMessage>? sessionMessages =
                queue.RetrieveDeferredSessionForDelivery(sessionId, owner, sequenceNumbers, mode);
            if (sessionMessages is null)
            {
                return SessionLockLost(properties);
            }

            receivedMessages = sessionMessages;
        }
        else if (sessionId is not null)
        {
            throw new ArgumentException("SessionId is only valid for session-enabled entities.");
        }
        else
        {
            receivedMessages = queue.RetrieveDeferredForDelivery(sequenceNumbers, mode);
        }

        if (receivedMessages.Count == 0)
        {
            properties["statusCode"] = 404;
            properties["statusDescription"] = "The deferred message was not found.";
            properties["errorCondition"] = new AmqpSymbol(MessageNotFoundCondition);
            return MapOf(new KeyValuePair<string, object?>("messages", new List<AmqpMap>()));
        }

        var messages = new List<AmqpMap>(receivedMessages.Count);
        foreach (ReceivedMessage received in receivedMessages)
        {
            messages.Add(MessageEntry(received, peek: false, includeLockToken: true, stateOverride: MessageState.Deferred));
        }

        return MapOf(new KeyValuePair<string, object?>("messages", messages));
    }

    private static AmqpMap MessageEntry(
        ReceivedMessage received,
        bool peek,
        bool includeLockToken,
        MessageState? stateOverride = null)
    {
        byte[] payload = EncodeDelivery(received, peek, stateOverride, includeLockToken);
        var map = new AmqpMap { [new MapKey("message")] = payload };
        if (includeLockToken && received.LockToken is { } token)
        {
            map[new MapKey("lock-token")] = new Guid(Convert.FromHexString(token));
        }

        return map;
    }

    private static byte[] EncodeDelivery(
        ReceivedMessage received,
        bool peek,
        MessageState? stateOverride = null,
        bool includeLockTokenAnnotation = false)
    {
        using AmqpMessage wireMessage = AmqpMessageCodec.CreateDelivery(
            received,
            peek,
            stateOverride ?? received.State,
            includeLockTokenAnnotation);
        wireMessage.Deserialize(SectionFlag.All);
        return AmqpMessageCodec.Encode(wireMessage);
    }

    private static AmqpMap Schedule(MessageQueue queue, AmqpMap body, bool scheduleOnly)
    {
        if (QueueSendValidation.SchedulingError(queue) is { } schedulingError)
        {
            throw new ArgumentException(schedulingError);
        }

        List<object?> items = ReadCollection(body, "messages");
        var pending = new List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)>(items.Count);
        foreach (object? item in items)
        {
            if (item is not AmqpMap message)
            {
                throw new ArgumentException("Scheduled entries must be maps.");
            }

            if (!TryGet(message, "message", out object? rawPayload))
            {
                throw new ArgumentException("Scheduled entry is missing a message payload.");
            }

            byte[] payload = ReadBytes(rawPayload);
            if (payload.Length is 0 or > AmqpMessageCodec.MaxMessageSize)
            {
                throw new ArgumentException("Invalid scheduled message payload.");
            }

            // ReadBytes returns owned binary data from the decoded management request.
            Broker.Message ensured = AmqpMessageCodec.DecodeOwnedScheduledSend(payload, out var annotations);
            if (PartitionKeyValidation.Exception(ensured.PartitionKey, ensured.SessionId, requireSessionMatch: true) is { } partitionError)
            {
                throw partitionError;
            }

            if (queue.RequiresSession && string.IsNullOrWhiteSpace(ensured.SessionId))
            {
                throw new ArgumentException("SessionId is required when scheduling to a session-enabled entity.");
            }

            DateTimeOffset scheduledFor = ReadScheduledEnqueueTime(annotations) ??
                throw new ArgumentException("Scheduled message is missing x-opt-scheduled-enqueue-time.");
            TimeSpan? ttl = scheduleOnly ? null : ensured.TimeToLive;
            var stored = new Broker.Message
            {
                PayloadMemory = ensured.PayloadMemory,
                TimeToLive = ttl,
                MessageId = ensured.MessageId,
                CorrelationId = ensured.CorrelationId,
                Subject = ensured.Subject,
                ContentType = ensured.ContentType,
                SessionId = ensured.SessionId,
                PartitionKey = ensured.PartitionKey,
                UserProperties = ensured.UserProperties,
                DiagnosticBody = queue.History is { CaptureBodies: true } ? ManagementEnvelope.CapturedBody(ensured) : null,
            };
            pending.Add((queue, stored, scheduledFor));
        }

        long[] sequences = MessageQueue.EnqueueBatch(pending);
        return MapOf(new KeyValuePair<string, object?>("sequence-numbers", TypedArray(LongFormatCode, sequences)));
    }

    private static DateTimeOffset? ReadScheduledEnqueueTime(AmqpAnnotationCollection? annotations)
    {
        if (annotations is null ||
            !annotations.TryGetValue(ScheduledEnqueueTimeKey, out object? value))
        {
            return null;
        }

        return value switch
        {
            null => null,
            DateTime dateTime => new DateTimeOffset(DateTime.SpecifyKind(dateTime, DateTimeKind.Utc)),
            DateTimeOffset dateTimeOffset => dateTimeOffset,
            DescribedType { Descriptor: AmqpSymbol { Value: AmqpConstants.DateTimeOffsetName }, Value: long ticks } =>
                new DateTimeOffset(ticks, TimeSpan.Zero),
            _ => throw new InvalidDataException("Invalid scheduled enqueue time."),
        };
    }

    private static AmqpMap Cancel(
        MessageQueue queue,
        AmqpMap body,
        Dictionary<string, object?> properties)
    {
        long[] sequenceNumbers = ReadSequenceNumbers(body);
        if (!queue.TryCancelScheduledBatch(sequenceNumbers))
        {
            properties["statusCode"] = 404;
            properties["statusDescription"] = "The scheduled message was not found.";
            properties["errorCondition"] = new AmqpSymbol(MessageNotFoundCondition);
        }

        return EmptyMap();
    }

    private static AmqpMap RenewLock(
        MessageQueue queue,
        AmqpMap body,
        Dictionary<string, object?> properties)
    {
        if (queue.RequiresSession)
        {
            throw new ArgumentException(
                "Renewing message locks is not supported for session-enabled entities; renew the session lock instead.");
        }

        Guid[] rawTokens = ReadGuids(body, "lock-tokens");
        var tokens = new string[rawTokens.Length];
        for (int i = 0; i < rawTokens.Length; i++)
        {
            tokens[i] = ToHex(rawTokens[i]);
        }

        if (queue.RenewLocks(tokens) is not { } renewed)
        {
            properties["statusCode"] = 410;
            properties["statusDescription"] = "Message lock was lost.";
            return EmptyMap();
        }

        var expirations = new DateTime[renewed.Length];
        for (int i = 0; i < renewed.Length; i++)
        {
            expirations[i] = renewed[i].UtcDateTime;
        }

        return MapOf(new KeyValuePair<string, object?>(
            "expirations", TypedArray(TimestampFormatCode, expirations)));
    }

    private static AmqpMap UpdateDisposition(
        MessageQueue queue,
        AmqpMap body,
        Dictionary<string, object?> properties,
        string? owner)
    {
        Dictionary<string, object?>? propertiesToModify = ReadPropertiesToModify(body);

        Guid[] lockTokens = ReadGuids(body, "lock-tokens");
        if (lockTokens.Length != 1)
        {
            throw new ArgumentException("Exactly one lock token is supported.");
        }

        string disposition = RequiredString(body, "disposition-status");
        string lockToken = ToHex(lockTokens[0]);
        string? sessionId = ReadSessionId(body);
        if (queue.RequiresSession)
        {
            if (sessionId is null)
            {
                throw new ArgumentException("SessionId is required for session-enabled entities.");
            }

            if (owner is null || !queue.ValidateSessionMessageToken(sessionId, owner, lockToken))
            {
                return SessionLockLost(properties);
            }
        }
        else if (sessionId is not null)
        {
            throw new ArgumentException("SessionId is only valid for session-enabled entities.");
        }

        Broker.Message? updatedMessage = null;
        if (propertiesToModify is { Count: > 0 } &&
            disposition is "abandoned" or "suspended" or "defered" &&
            queue.TryGetLockedMessage(lockToken, out Broker.Message? locked) &&
            locked is not null)
        {
            updatedMessage = AmqpMessageCodec.WithModifiedProperties(locked, propertiesToModify);
        }

        SettlementResult result = disposition switch
        {
            "completed" => queue.Complete(lockToken),
            "abandoned" => queue.Abandon(lockToken, updatedMessage),
            "defered" => queue.Defer(lockToken, updatedMessage),
            "suspended" => queue.DeadLetter(
                lockToken,
                OptionalString(body, "deadletter-reason") ?? "DeadLettered",
                OptionalString(body, "deadletter-description"),
                updatedMessage),
            _ => throw new ArgumentException("Unsupported management disposition-status."),
        };

        if (result == SettlementResult.LockLost)
        {
            if (sessionId is not null)
            {
                return SessionLockLost(properties);
            }

            properties["statusCode"] = 410;
            properties["statusDescription"] = "Message lock was lost.";
        }
        else if (result == SettlementResult.InvalidState)
        {
            throw new ArgumentException("The message cannot be settled in its current state.");
        }

        return EmptyMap();
    }

    private static Dictionary<string, object?>? ReadPropertiesToModify(AmqpMap body)
    {
        if (!TryGet(body, "properties-to-modify", out object? raw) || raw is null)
        {
            return null;
        }

        if (raw is not AmqpMap map)
        {
            throw new ArgumentException("Invalid properties-to-modify map.");
        }

        if (map.Count == 0)
        {
            return null;
        }

        var result = new Dictionary<string, object?>(map.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<MapKey, object> entry in map)
        {
            string? key = entry.Key.Key switch
            {
                string text => text,
                AmqpSymbol symbol => symbol.Value,
                _ => null,
            };

            if (string.IsNullOrEmpty(key) ||
                key.StartsWith("x-opt-", StringComparison.OrdinalIgnoreCase) ||
                key.Equals("DeadLetterReason", StringComparison.OrdinalIgnoreCase) ||
                key.Equals("DeadLetterErrorDescription", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            result[key] = entry.Value;
        }

        return result.Count == 0 ? null : result;
    }

    private static AmqpMap RenewSessionLock(
        MessageQueue queue,
        AmqpMap body,
        Dictionary<string, object?> properties,
        string? owner)
    {
        string sessionId = RequiredString(body, "session-id");
        if (!queue.RequiresSession || owner is null ||
            queue.RenewSessionLock(sessionId, owner) is not { } expiration)
        {
            return SessionLockLost(properties);
        }

        return MapOf(new KeyValuePair<string, object?>("expiration", expiration.UtcDateTime));
    }

    private static AmqpMap GetSessionState(
        MessageQueue queue,
        AmqpMap body,
        Dictionary<string, object?> properties,
        string? owner)
    {
        string sessionId = RequiredString(body, "session-id");
        if (!queue.RequiresSession || owner is null ||
            !queue.TryGetSessionState(sessionId, owner, out byte[]? state))
        {
            return SessionLockLost(properties);
        }

        return MapOf(new KeyValuePair<string, object?>("session-state", state is null ? null : state));
    }

    private static AmqpMap SetSessionState(
        MessageQueue queue,
        AmqpMap body,
        Dictionary<string, object?> properties,
        string? owner)
    {
        string sessionId = RequiredString(body, "session-id");
        object? raw = null;
        if (TryGet(body, "session-state", out object? rawState))
        {
            raw = rawState;
        }

        byte[]? state = raw switch
        {
            null => null,
            byte[] bytes => bytes,
            ArraySegment<byte> segment => [.. segment],
            AmqpArray array => ReadArrayBytes(array),
            _ => throw new ArgumentException("Session state must be binary."),
        };
        if (!queue.RequiresSession || owner is null ||
            !queue.TrySetSessionState(sessionId, owner, state))
        {
            return SessionLockLost(properties);
        }

        return EmptyMap();
    }

    private static AmqpMap GetMessageSessions(MessageQueue queue, AmqpMap body)
    {
        DateTimeOffset lastUpdated = ReadTimestamp(body, "last-updated-time");
        int skip = ReadInt32(body, "skip");
        int top = ReadInt32(body, "top");
        IReadOnlyList<string> ids = queue.GetMessageSessions(lastUpdated, skip, top);
        string[] result = [.. ids];
        return MapOf(new KeyValuePair<string, object?>(
            "sessions-ids", TypedArray(String32FormatCode, result)));
    }

    private static AmqpMap DeleteMessages(
        MessageQueue queue,
        AmqpMap body,
        Dictionary<string, object?> properties,
        string? owner)
    {
        int count = ReadInt32(body, "message-count");
        if (count is <= 0 or > MaxDeleteMessages)
        {
            throw new ArgumentOutOfRangeException(nameof(body), "The delete message count is out of range.");
        }

        DateTimeOffset beforeEnqueueTime = ReadTimestamp(body, "enqueued-time-utc");
        string? sessionId = ReadSessionId(body);
        int deleted;
        if (queue.RequiresSession)
        {
            if (sessionId is null)
            {
                throw new ArgumentException("SessionId is required for session-enabled entities.");
            }

            if (owner is null || !queue.TryDeleteSessionMessages(sessionId, owner, count, beforeEnqueueTime, out deleted))
            {
                return SessionLockLost(properties);
            }
        }
        else if (sessionId is not null)
        {
            throw new ArgumentException("SessionId is only valid for session-enabled entities.");
        }
        else
        {
            deleted = queue.DeleteMessages(count, beforeEnqueueTime);
        }

        if (deleted == 0)
        {
            properties["statusCode"] = 204;
        }

        return MapOf(new KeyValuePair<string, object?>("message-count", deleted));
    }

    private static DateTimeOffset ReadTimestamp(AmqpMap body, string key)
    {
        if (!TryGet(body, key, out object? raw))
        {
            throw new ArgumentException($"Missing {key}.");
        }

        return raw switch
        {
            DateTime time => new DateTimeOffset(DateTime.SpecifyKind(time, DateTimeKind.Utc)),
            DateTimeOffset time => time.ToUniversalTime(),
            DescribedType { Descriptor: AmqpSymbol { Value: AmqpConstants.DateTimeOffsetName }, Value: long ticks } =>
                new DateTimeOffset(ticks, TimeSpan.Zero),
            _ => throw new ArgumentException($"Invalid {key}."),
        };
    }

    private static AmqpMap Disabled(Dictionary<string, object?> properties)
    {
        properties["statusCode"] = 400;
        properties["errorCondition"] = new AmqpSymbol(EntityDisabledCondition);
        properties["statusDescription"] = "The messaging entity is disabled for this operation.";
        return EmptyMap();
    }

    private static AmqpMap SessionLockLost(Dictionary<string, object?> properties)
    {
        properties["statusCode"] = 410;
        properties["errorCondition"] = new AmqpSymbol(SessionLockLostCondition);
        properties["statusDescription"] = "Session lock was lost.";
        return EmptyMap();
    }

    private static Dictionary<string, object?> Status(
        int statusCode,
        string? description = null,
        string? errorCondition = null)
    {
        var properties = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["statusCode"] = statusCode,
        };
        if (description is not null)
        {
            properties["statusDescription"] = description;
        }

        if (errorCondition is not null)
        {
            properties["errorCondition"] = new AmqpSymbol(errorCondition);
        }

        return properties;
    }

    private static byte[] Reply(
        byte[] requestPayload,
        IReadOnlyDictionary<string, object?> properties,
        AmqpMap body)
    {
        return TryEncodeReply(requestPayload, properties, body) ??
            TryEncodeReply(
                requestPayload,
                Status(400, "Invalid or unsupported management request."),
                EmptyMap()) ??
            EncodeReplyWithoutRequest(Status(400, "Invalid or unsupported management request."));
    }

    private static byte[]? TryEncodeReply(
        byte[] requestPayload,
        IReadOnlyDictionary<string, object?> properties,
        AmqpMap body)
    {
        try
        {
            return AmqpMessageCodec.EncodeManagementReply(requestPayload, properties, body);
        }
        catch (Exception exception) when (
            exception is InvalidDataException or ArgumentException or InvalidOperationException or OverflowException)
        {
            return null;
        }
    }

    private static byte[] EncodeReplyWithoutRequest(IReadOnlyDictionary<string, object?> properties) =>
        AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties(),
            ApplicationProperties = properties,
            Body = AmqpBody.FromValue(EmptyMap()),
        });

    private static AmqpMap EmptyMap() => [];

    private static AmqpMap MapOf(params KeyValuePair<string, object?>[] entries)
    {
        var map = new AmqpMap();
        foreach (KeyValuePair<string, object?> entry in entries)
        {
            map[new MapKey(entry.Key)] = entry.Value!;
        }

        return map;
    }

    private static AmqpArray TypedArray<T>(byte formatCode, IReadOnlyList<T> values)
    {
        var items = new object?[values.Count];
        for (int index = 0; index < values.Count; index++)
        {
            items[index] = values[index];
        }

        return new AmqpArray(formatCode, null, items);
    }

    private static bool IsInvalidRequestException(Exception exception) =>
        exception is AmqpException or ArgumentException or InvalidOperationException or FormatException
            or OverflowException or KeyNotFoundException or InvalidCastException or InvalidDataException
            or IndexOutOfRangeException;

    // SQLITE_BUSY (5) and SQLITE_LOCKED (6) map to the managed transient server-busy response.
    private static bool IsBusy(SqliteException exception) => exception.SqliteErrorCode is 5 or 6;

    private static object? GetValue(AmqpMap map, string key) =>
        TryGet(map, key, out object? value)
            ? value
            : null;

    private static bool ContainsKey(AmqpMap map, string key) => TryGet(map, key, out _);

    private static bool TryGet(AmqpMap map, string key, out object? value)
    {
        foreach (KeyValuePair<MapKey, object> pair in map)
        {
            if (pair.Key.Key is string text && string.Equals(text, key, StringComparison.Ordinal))
            {
                value = pair.Value;
                return true;
            }
        }

        value = null;
        return false;
    }

    private static string? ReadString(IReadOnlyDictionary<string, object?>? properties, string key)
    {
        if (properties is null || !properties.TryGetValue(key, out object? value))
        {
            return null;
        }

        return value as string;
    }

    private static string RequiredString(AmqpMap body, string key) =>
        GetValue(body, key) as string ??
        throw new ArgumentException($"Management field '{key}' must be a string.");

    private static string? OptionalString(AmqpMap body, string key)
    {
        if (!TryGet(body, key, out object? value))
        {
            return null;
        }

        return value as string ??
            throw new ArgumentException($"Management field '{key}' must be a string.");
    }

    private static string? ReadSessionId(AmqpMap body)
    {
        if (!TryGet(body, "session-id", out object? value))
        {
            return null;
        }

        return value as string ??
            throw new ArgumentException("Management field 'session-id' must be a string.");
    }

    private static long ReadInt64(AmqpMap body, string key) =>
        Convert.ToInt64(GetValue(body, key), CultureInfo.InvariantCulture);

    private static int ReadInt32(AmqpMap body, string key) =>
        Convert.ToInt32(GetValue(body, key), CultureInfo.InvariantCulture);

    private static uint ReadUInt32(object? value) =>
        Convert.ToUInt32(value, CultureInfo.InvariantCulture);

    private static List<object?> ReadCollection(AmqpMap body, string key)
    {
        if (!TryGet(body, key, out object? raw) ||
            raw is not IEnumerable values ||
            raw is string)
        {
            throw new ArgumentException($"Missing management collection '{key}'.");
        }

        var items = new List<object?>();
        foreach (object? item in values)
        {
            if (items.Count >= MaxCollectionItems)
            {
                throw new ArgumentException($"Management collection '{key}' is too large.");
            }

            items.Add(item);
        }

        return items;
    }

    private static long[] ReadSequenceNumbers(AmqpMap body)
    {
        List<object?> values = ReadCollection(body, "sequence-numbers");
        var result = new long[values.Count];
        for (int index = 0; index < values.Count; index++)
        {
            result[index] = Convert.ToInt64(values[index], CultureInfo.InvariantCulture);
        }

        return result;
    }

    private static Guid[] ReadGuids(AmqpMap body, string key)
    {
        List<object?> values = ReadCollection(body, key);
        var result = new Guid[values.Count];
        for (int index = 0; index < values.Count; index++)
        {
            result[index] = values[index] switch
            {
                Guid guid => guid,
                byte[] bytes when bytes.Length == 16 => new Guid(bytes),
                _ => throw new InvalidCastException($"Management field '{key}' must contain UUID values."),
            };
        }

        return result;
    }

    private static byte[] ReadBytes(object? value) => value switch
    {
        byte[] bytes => bytes,
        ArraySegment<byte> segment => [.. segment],
        AmqpArray array => ReadArrayBytes(array),
        _ => throw new ArgumentException("Message payload must be binary."),
    };

    private static byte[] ReadArrayBytes(AmqpArray array)
    {
        var bytes = new byte[array.Count];
        for (int index = 0; index < array.Count; index++)
        {
            bytes[index] = array[index] switch
            {
                byte value => value,
                sbyte value => unchecked((byte)value),
                ushort value when value <= byte.MaxValue => (byte)value,
                uint value when value <= byte.MaxValue => (byte)value,
                ulong value when value <= byte.MaxValue => (byte)value,
                int value when value is >= byte.MinValue and <= byte.MaxValue => (byte)value,
                _ => throw new ArgumentException("Binary array contains an invalid byte value."),
            };
        }

        return bytes;
    }

    private static string ToHex(Guid value)
    {
        Span<byte> bytes = stackalloc byte[16];
        _ = value.TryWriteBytes(bytes);
        return Convert.ToHexString(bytes);
    }
}

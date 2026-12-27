namespace ServiceBusLite.Management.Local;

internal static class LocalValidation
{
    public const int MaxSendBodyBytes = 256 * 1024;
    public const int MaxCapturedBodyBytes = 1024 * 1024;

    public static void Validate(EntityId? entity)
    {
        if (
            entity is null
            || string.IsNullOrWhiteSpace(entity.Name)
            || entity.InstanceId == Guid.Empty
            || !Enum.IsDefined(entity.Kind)
            || (
                entity.Kind == EntityKind.Subscription
                    ? string.IsNullOrWhiteSpace(entity.Topic)
                    : entity.Topic is not null
            )
        )
        {
            throw Invalid();
        }
    }

    public static void Validate(EntityTarget? target)
    {
        if (
            target is null
            || string.IsNullOrWhiteSpace(target.Name)
            || !Enum.IsDefined(target.Kind)
            || (
                target.Kind == EntityKind.Subscription
                    ? string.IsNullOrWhiteSpace(target.Topic)
                    : target.Topic is not null
            )
        )
        {
            throw Invalid();
        }
    }

    public static void Validate(EntityQuery? query)
    {
        if (
            query is null
            || query.Limit is < 1 or > 100
            || !Enum.IsDefined(query.Kind)
            || (
                query.Kind == EntityKind.Subscription
                    ? query.Parent?.Kind != EntityKind.Topic
                    : query.Parent is not null
            )
            || query.Search is { Length: > 512 }
            || query.Continuation is { Length: > 1024 }
        )
        {
            throw Invalid();
        }

        if (query.Parent is not null)
        {
            Validate(query.Parent);
        }
    }

    public static void Validate(MessageKey? key)
    {
        if (key is null || key.SequenceNumber <= 0 || !Enum.IsDefined(key.Subqueue))
        {
            throw Invalid();
        }

        Validate(key.Entity);
    }

    public static void Validate(MessageQuery? query)
    {
        if (
            query is null
            || query.Limit is < 1 or > 100
            || query.FromSequence < 0
            || !Enum.IsDefined(query.Subqueue)
            || (query.State is { } state && !Enum.IsDefined(state))
        )
        {
            throw Invalid();
        }

        Validate(query.Entity);
    }

    public static void Validate(MessageSearchQuery? query, long fromSequence)
    {
        if (
            query is null
            || fromSequence < 0
            || query.Sequence is <= 0
            || query.DeliveryCount < 0
            || query.EnqueuedFrom >= query.EnqueuedBefore
            || (query.PropertyName is null) != (query.Property is null)
            || query.PropertyName is ""
            || query.BodyContains is { Length: 0 or > 256 }
            || !Enum.IsDefined(query.Subqueue)
        )
        {
            throw Invalid();
        }

        Validate(query.Entity);
    }

    public static void Validate(LocalExportRequest? request)
    {
        if (request?.Selected is not { Count: >= 1 and <= MessageSearchOperations.MaxResults })
        {
            throw Invalid();
        }

        foreach (var summary in request.Selected)
        {
            if (summary is null)
            {
                throw Invalid();
            }

            Validate(summary.Key);
        }
    }

    public static void ValidateWindow(int windowMinutes)
    {
        if (windowMinutes is not (1 or 5 or 15 or 60))
        {
            throw Invalid();
        }
    }

    public static void Validate(ActivityQuery? query)
    {
        if (
            query is null
            || query.Through < 0
            || query.Entity is not { Length: <= 512 }
            || query.Result is not { Length: <= 32 }
            || query.Id is not { Length: <= 128 }
        )
        {
            throw Invalid();
        }
    }

    public static void Validate(LocalCapturedBodyRequest? request)
    {
        if (request is null || request.Position < 0)
        {
            throw Invalid();
        }
    }

    public static void Validate(LocalCompareRequest? request)
    {
        if (request?.File is null || request.File.Length > IConfigurationPreview.MaxBytes)
        {
            throw Invalid();
        }
    }

    public static void Validate(SendRequest? request)
    {
        if (request is null || request.Body.Length > MaxSendBodyBytes)
        {
            throw Invalid();
        }

        Validate(request.Destination);
        if (request.ApplicationProperties is { Count: > 512 })
        {
            throw Invalid();
        }
    }

    public static void Validate(LocalRoutingPreviewRequest? request)
    {
        if (request is null || request.Options is null)
        {
            throw Invalid();
        }

        Validate(request.Request);
        Validate(request.Options);
    }

    public static void Validate(RoutingPreviewOptions options)
    {
        if (
            options.MaxDepth is < 1 or > RoutingPreviewOptions.MaxAllowedDepth
            || options.MaxHops is < 1 or > RoutingPreviewOptions.MaxAllowedHops
            || options.MaxEvaluatedRules is < 1 or > RoutingPreviewOptions.MaxAllowedEvaluatedRules
            || options.MaxCopies is < 1 or > RoutingPreviewOptions.MaxAllowedCopies
        )
        {
            throw Invalid();
        }
    }

    public static void Validate(RedriveRequest? request)
    {
        if (request is null || request.Replacement is null)
        {
            throw Invalid();
        }

        Validate(request.Source);
        Validate(request.Replacement);
    }

    public static void Validate(ReceiveRequest? request)
    {
        if (
            request is null
            || request.MaxMessages is < 1 or > 100
            || request.WaitSeconds is < 0 or > 30
            || !Enum.IsDefined(request.Subqueue)
            || !Enum.IsDefined(request.Mode)
            || request.Entity.Kind is not (EntityKind.Queue or EntityKind.Subscription)
        )
        {
            throw Invalid();
        }

        Validate(request.Entity);
    }

    public static void Validate(DeferredRequest? request)
    {
        if (
            request is null
            || request.SequenceNumbers is not { Count: >= 1 and <= 100 }
            || !Enum.IsDefined(request.Subqueue)
            || !Enum.IsDefined(request.Mode)
            || request.Entity.Kind is not (EntityKind.Queue or EntityKind.Subscription)
        )
        {
            throw Invalid();
        }

        Validate(request.Entity);
        var seen = new HashSet<long>();
        foreach (var sequence in request.SequenceNumbers)
        {
            if (sequence <= 0 || !seen.Add(sequence))
            {
                throw Invalid();
            }
        }
    }

    public static void Validate(SettlementRequest? request)
    {
        if (
            request is null
            || request.Handles is not { Count: >= 1 and <= 100 }
            || !Enum.IsDefined(request.Action)
            || !Enum.IsDefined(request.Subqueue)
            || request.Entity.Kind is not (EntityKind.Queue or EntityKind.Subscription)
        )
        {
            throw Invalid();
        }

        Validate(request.Entity);
        if (
            request.Action == SettlementAction.DeadLetter
                ? request.Subqueue != Subqueue.Main
                    || string.IsNullOrWhiteSpace(request.Reason)
                    || request.Reason.Length > 128
                    || request.Description?.Length > 4096
                : request.Reason is not null || request.Description is not null
        )
        {
            throw Invalid();
        }
    }

    public static void Validate(RemovalSelection? selection)
    {
        if (
            selection is null
            || selection.SequenceNumbers is not { Count: >= 1 and <= 100 }
            || !Enum.IsDefined(selection.Subqueue)
            || selection.Entity.Kind is not (EntityKind.Queue or EntityKind.Subscription)
        )
        {
            throw Invalid();
        }

        Validate(selection.Entity);
        if (selection.SequenceNumbers.Any(sequence => sequence <= 0))
        {
            throw Invalid();
        }
    }

    public static void Validate(ConfirmRemoval? confirmation)
    {
        if (
            confirmation is null
            || confirmation.ReviewId == Guid.Empty
            || string.IsNullOrEmpty(confirmation.Confirmation)
            || !Enum.IsDefined(confirmation.Subqueue)
            || confirmation.Entity.Kind is not (EntityKind.Queue or EntityKind.Subscription)
        )
        {
            throw Invalid();
        }

        Validate(confirmation.Entity);
    }

    public static void Validate(CreateEntity? request)
    {
        if (request is null)
        {
            throw Invalid();
        }

        Validate(request.Target);
        ValidateSettings(request.Settings);
    }

    public static void Validate(UpdateEntity? request)
    {
        if (request is null || string.IsNullOrEmpty(request.Version))
        {
            throw Invalid();
        }

        Validate(request.Target);
        ValidateSettings(request.Settings);
    }

    public static void Validate(DeleteEntity? request)
    {
        if (
            request is null
            || string.IsNullOrEmpty(request.Version)
            || string.IsNullOrEmpty(request.Confirmation)
        )
        {
            throw Invalid();
        }

        Validate(request.Target);
    }

    public static void Validate(SaveRule? request)
    {
        if (
            request is null
            || string.IsNullOrEmpty(request.Version)
            || request.Rule is null
            || string.IsNullOrWhiteSpace(request.Rule.Name)
        )
        {
            throw Invalid();
        }

        Validate(request.Target);
    }

    public static void Validate(DeleteRule? request)
    {
        if (
            request is null
            || string.IsNullOrEmpty(request.Version)
            || string.IsNullOrWhiteSpace(request.Name)
            || string.IsNullOrEmpty(request.Confirmation)
        )
        {
            throw Invalid();
        }

        Validate(request.Target);
    }

    public static void Validate(LocalSimulateRequest? request)
    {
        if (
            request is null
            || request.Rule is null
            || string.IsNullOrWhiteSpace(request.Rule.Name)
            || request.Sample is null
            || request.Sample.Count > 1024
        )
        {
            throw Invalid();
        }
    }

    public static void Validate(LocalCancelScheduledRequest? request)
    {
        if (request is null || !request.Confirm)
        {
            throw Invalid();
        }

        Validate(request.Key);
    }

    public static void Validate(SnapshotRequest? request)
    {
        if (request is null || !SnapshotRules.IsValidName(request.Name))
        {
            throw Invalid();
        }
    }

    public static void Validate(RestoreSnapshotRequest? request)
    {
        if (
            request is null
            || !SnapshotRules.IsValidName(request.Name)
            || request.Confirmation != request.Name
        )
        {
            throw Invalid();
        }
    }

    public static void Validate(DeleteSnapshotRequest? request)
    {
        if (request is null || !SnapshotRules.IsValidName(request.Name))
        {
            throw Invalid();
        }
    }

    public static void Validate(MessageTraceQuery? query)
    {
        if (
            query is null
            || query.MaxEvents is < 0 or > 256
            || query.MaxRelated is < 0 or > 50
            || query.MaxCandidates is < 1 or > 50
            || query.EventsAfter < 0
            || query.RelatedAfter < 0
            || (query.SnapshotPosition is null) != (query.SnapshotMissingThrough is null)
            || (query.SnapshotPosition is not null && query.BrokerInstanceId is null)
            || query.SnapshotPosition < 0
            || query.SnapshotMissingThrough < 0
            || query.SnapshotMissingThrough > query.SnapshotPosition
            || query.EventsAfter > (query.SnapshotPosition ?? long.MaxValue)
            || query.RelatedAfter > (query.SnapshotPosition ?? long.MaxValue)
            || query.EntityPath is { Length: > 512 }
            || query.MessageId is { Length: > 128 }
            || query.CorrelationId is { Length: > 128 }
            || query.TraceId is { Length: > 64 }
        )
        {
            throw Invalid();
        }

        if (query.EntityPath is not null && string.IsNullOrWhiteSpace(query.EntityPath))
        {
            throw Invalid();
        }

        if (query.MessageId is not null && string.IsNullOrWhiteSpace(query.MessageId))
        {
            throw Invalid();
        }

        if (query.CorrelationId is not null && string.IsNullOrWhiteSpace(query.CorrelationId))
        {
            throw Invalid();
        }

        if (query.TraceId is not null && string.IsNullOrWhiteSpace(query.TraceId))
        {
            throw Invalid();
        }

        if (
            query.SequenceNumber is { } sequence
            && (sequence <= 0 || string.IsNullOrWhiteSpace(query.EntityPath))
        )
        {
            throw Invalid();
        }

        if (query.PublicationId == Guid.Empty)
        {
            throw Invalid();
        }

        bool hasSelector =
            query.SequenceNumber.HasValue
            || query.PublicationId.HasValue
            || !string.IsNullOrWhiteSpace(query.MessageId)
            || !string.IsNullOrWhiteSpace(query.CorrelationId)
            || !string.IsNullOrWhiteSpace(query.TraceId);
        if (!hasSelector)
        {
            throw Invalid();
        }
    }

    public static void Validate(DeadLetterDeliveryQuery? query)
    {
        if (
            query is null
            || string.IsNullOrWhiteSpace(query.EntityPath)
            || query.EntityPath.Length > 512
            || query.SequenceNumber <= 0
            || query.MaxAttempts is < 1 or > 100
            || query.MaxEvents is < 1 or > 256
            || query.MaxRelated is < 1 or > 25
        )
        {
            throw Invalid();
        }
    }

    public static void Validate(WaitingEntitiesQuery? query) =>
        WaitingEntitiesOperations.Validate(query);

    private static void ValidateSettings(EntitySettings? settings)
    {
        if (settings is null)
        {
            return;
        }

        if (
            settings.DefaultTimeToLive is { } ttl && ttl <= TimeSpan.Zero
            || settings.MaxDeliveryCount is <= 0
            || settings.LockDuration is { } lockDuration && lockDuration <= TimeSpan.Zero
            || settings.Status is { Length: 0 or > 64 }
        )
        {
            throw Invalid();
        }
    }

    private static ManagementException Invalid() =>
        new(ManagementError.InvalidRequest, "The request is invalid.");
}

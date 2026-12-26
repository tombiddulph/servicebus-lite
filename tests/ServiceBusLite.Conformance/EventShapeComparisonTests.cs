using System.Text.Json;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class EventShapeComparisonTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task HostTopicScenario_DetectsParcelWeighedNumberToStringChangeWithoutConsumingMessages()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        await host.Administration.CreateTopicAsync("parcels");
        await host.Administration.CreateSubscriptionAsync("parcels", "v1-audit");
        await host.Administration.CreateSubscriptionAsync("parcels", "v2-audit");

        await using var client = host.CreateClient();
        await using var topicSender = client.CreateSender("parcels");

        // Publish baseline v1 ParcelWeighed events alongside an unrelated event type on the same topic.
        await topicSender.SendMessageAsync(new ServiceBusMessage("""{"parcelId":"P-1001","weight":12.5,"unit":"kg"}""")
        {
            MessageId = "v1-1",
            Subject = "ParcelWeighed",
            ContentType = "application/json",
        });
        await topicSender.SendMessageAsync(new ServiceBusMessage("""{"parcelId":"P-1002","weight":8,"unit":"kg"}""")
        {
            MessageId = "v1-2",
            Subject = "ParcelWeighed",
            ContentType = "application/json",
        });
        await topicSender.SendMessageAsync(new ServiceBusMessage("""{"parcelId":"P-1003","carrier":"fast-post"}""")
        {
            MessageId = "other-1",
            Subject = "ParcelDispatched",
            ContentType = "application/json",
        });

        var options = new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
        };

        EventShapeSummary baseline = await host.CollectEventShapeAsync("parcels", "v1-audit", options);
        Assert.Equal("parcels", baseline.EntityPath);
        Assert.Equal("ParcelWeighed", baseline.EventType);
        Assert.Equal(2, baseline.ValidSampleCount);
        Assert.Equal(0, baseline.MalformedSampleCount);
        Assert.Equal(1, baseline.IgnoredMessageCount);
        Assert.True(baseline.TryGetField("weight", out EventFieldShape baselineWeight));
        Assert.Equal([EventJsonValueKind.Number], baselineWeight.ObservedKinds);
        Assert.Equal(2, baselineWeight.PresentSampleCount);
        Assert.Equal(0, baselineWeight.MissingSampleCount);
        Assert.Equal(0, baselineWeight.NullSampleCount);

        // Drain v2-audit so it only captures the v2 producer rollout.
        await using var v2Receiver = client.CreateReceiver("parcels", "v2-audit");
        for (int i = 0; i < 3; i++)
        {
            ServiceBusReceivedMessage? old = await v2Receiver.ReceiveMessageAsync(Wait);
            Assert.NotNull(old);
            await v2Receiver.CompleteMessageAsync(old);
        }

        // Producer changes weight from number to string in ParcelWeighed.
        await topicSender.SendMessageAsync(new ServiceBusMessage("""{"parcelId":"P-2001","weight":"12.5","unit":"kg"}""")
        {
            MessageId = "v2-1",
            Subject = "ParcelWeighed",
            ContentType = "application/json",
        });
        await topicSender.SendMessageAsync(new ServiceBusMessage("""{"parcelId":"P-2002","weight":"8.0","unit":"kg"}""")
        {
            MessageId = "v2-2",
            Subject = "ParcelWeighed",
            ContentType = "application/json",
        });

        EventShapeSummary candidate = host.CollectEventShape("parcels", "v2-audit", options);
        EventShapeComparison comparison = baseline.CompareTo(candidate);

        Assert.True(comparison.HasDifferences);
        Assert.Empty(comparison.AddedFields);
        Assert.Empty(comparison.AbsentFields);
        Assert.False(comparison.RootKindsChanged);

        EventFieldTypeChange change = Assert.Single(comparison.TypeChanges);
        Assert.Equal("weight", change.Path);
        Assert.Equal([EventJsonValueKind.Number], change.BaselineKinds);
        Assert.Equal([EventJsonValueKind.String], change.CandidateKinds);
        Assert.Equal([EventJsonValueKind.String], change.AddedKinds);
        Assert.Equal([EventJsonValueKind.Number], change.RemovedKinds);
        Assert.False(change.IsNullabilityOnlyChange);
        Assert.True(change.HasNonNullTypeConflict);
        Assert.Equal(2, change.BaselineField.PresentSampleCount);
        Assert.Equal(2, change.CandidateField.PresentSampleCount);

        // Inspection is non-consuming: messages remain active with DeliveryCount == 0 and are still receivable.
        IReadOnlyList<InspectedMessage> remaining = await host.GetMessagesAsync("parcels", "v2-audit");
        Assert.Equal(2, remaining.Count);
        Assert.All(remaining, static msg =>
        {
            Assert.Equal(TestMessageState.Active, msg.State);
            Assert.Equal(0, msg.DeliveryCount);
        });

        ServiceBusReceivedMessage? delivered = await v2Receiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(delivered);
        Assert.Equal("v2-1", delivered.MessageId);
        await v2Receiver.CompleteMessageAsync(delivered);
    }

    [Fact]
    public async Task HostSelectorsAndScope_SupportApplicationPropertyCustomSelectorAndRejectMismatches()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        await host.Administration.CreateQueueAsync("parcel-events");
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("parcel-events");

        await sender.SendMessageAsync(new ServiceBusMessage("""{"weight":5.25}""")
        {
            MessageId = "prop-1",
            ApplicationProperties = { ["EventType"] = "ParcelWeighed" },
        });
        await sender.SendMessageAsync(new ServiceBusMessage("""{"weight":9.99}""")
        {
            MessageId = "prop-2",
            ApplicationProperties = { ["EventType"] = "OtherEvent" },
        });

        var byProperty = new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcel-events",
            EventType = "ParcelWeighed",
            EventTypeSelector = EventTypeSelector.FromApplicationProperty("EventType"),
        };

        EventShapeSummary propSummary = host.CollectEventShape("parcel-events", byProperty);
        Assert.Equal(1, propSummary.ValidSampleCount);
        Assert.Equal(1, propSummary.IgnoredMessageCount);
        Assert.True(propSummary.TryGetField("weight", out EventFieldShape weightField));
        Assert.Equal([EventJsonValueKind.Number], weightField.ObservedKinds);

        var byCustom = new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcel-events",
            EventType = "ParcelWeighed",
            EventTypeSelector = EventTypeSelector.FromCustom(static msg =>
                msg.MessageId == "prop-1" ? "ParcelWeighed" : null),
        };

        EventShapeSummary customSummary = host.CollectEventShape("parcel-events", byCustom);
        Assert.Equal(1, customSummary.ValidSampleCount);
        Assert.Equal(1, customSummary.IgnoredMessageCount);

        // Entity scope mismatch fails closed.
        var wrongScope = new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "different-topic",
            EventType = "ParcelWeighed",
        };
        Assert.Throws<InvalidOperationException>(() => host.CollectEventShape("parcel-events", wrongScope));
    }

    [Fact]
    public async Task Inspection_IsOffByDefaultAndValidatesOptionsAndComparisonEventTypes()
    {
        var defaultOptions = new EventShapeOptions
        {
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
        };

        Assert.False(defaultOptions.Enabled);
        Assert.Throws<InvalidOperationException>(() => new EventShapeCollector(defaultOptions));

        await using var host = await ServiceBusLiteHost.StartAsync();
        await host.Administration.CreateQueueAsync("parcels");
        Assert.Throws<InvalidOperationException>(() => host.CollectEventShape("parcels", defaultOptions));
        await Assert.ThrowsAsync<InvalidOperationException>(() => host.CollectEventShapeAsync("parcels", defaultOptions));

        // Invalid options fail closed.
        Assert.Throws<ArgumentException>(() => new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "",
            EventType = "ParcelWeighed",
        }));
        Assert.Throws<ArgumentException>(() => new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = " ",
        }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            MaxDepth = 0,
        }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            MaxDepth = EventShapeOptions.MaxSupportedDepth + 1,
        }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            MaxPayloadBytes = 0,
        }));
        Assert.Throws<ArgumentException>(() => new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            AllowedFieldPaths = ["*"],
        }));
        Assert.Throws<ArgumentException>(() => new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            AllowedFieldPaths = [".*"],
        }));

        // Comparing different event types fails closed.
        EventShapeSummary first = CreateCollector("parcels", "ParcelWeighed").BuildSummary();
        EventShapeSummary second = CreateCollector("parcels", "ParcelDispatched").BuildSummary();
        Assert.Throws<ArgumentException>(() => EventShapeComparer.Compare(first, second));
    }

    [Fact]
    public void Comparison_DistinguishesAddedFieldsAbsentFieldsNullAndMissing()
    {
        // Baseline: note is string, explicitNull is null, legacyHub is string.
        EventShapeCollector baselineCollector = CreateCollector();
        baselineCollector.ObserveJson("""{"parcelId":"p-1","note":"fragile","explicitNull":null,"legacyHub":"LON"}""");
        baselineCollector.ObserveJson("""{"parcelId":"p-2","note":"heavy","explicitNull":null,"legacyHub":"MAN"}""");
        EventShapeSummary baseline = baselineCollector.BuildSummary();

        // Candidate:
        // - note becomes explicit null (NOT absent: type change String -> Null)
        // - explicitNull is omitted completely (absent from candidate, distinct from null!)
        // - legacyHub is omitted completely (absent from candidate)
        // - depotCode is newly added (string)
        // - nullableAddition is newly added as null
        EventShapeCollector candidateCollector = CreateCollector();
        candidateCollector.ObserveJson("""{"parcelId":"p-3","note":null,"depotCode":"BHX","nullableAddition":null}""");
        EventShapeSummary candidate = candidateCollector.BuildSummary();

        EventShapeComparison comparison = EventShapeComparer.Compare(baseline, candidate);

        Assert.Equal(["depotCode", "nullableAddition"], comparison.AddedFields.Select(static f => f.Path));
        Assert.Equal(["explicitNull", "legacyHub"], comparison.AbsentFields.Select(static f => f.Path));

        EventFieldTypeChange noteChange = Assert.Single(comparison.TypeChanges);
        Assert.Equal("note", noteChange.Path);
        Assert.Equal([EventJsonValueKind.String], noteChange.BaselineKinds);
        Assert.Equal([EventJsonValueKind.Null], noteChange.CandidateKinds);
        Assert.Equal(1, noteChange.CandidateField.PresentSampleCount);
        Assert.Equal(1, noteChange.CandidateField.NullSampleCount);
        Assert.Equal(0, noteChange.CandidateField.MissingSampleCount);
        Assert.Equal(0, noteChange.CandidateField.NonNullSampleCount);
        Assert.False(noteChange.IsNullabilityOnlyChange);

        // Single summary containing present, explicit null, and missing for the same field.
        EventShapeCollector single = CreateCollector();
        single.ObserveJson("""{"parcelId":"p-1","note":"fragile"}""");
        single.ObserveJson("""{"parcelId":"p-2","note":null}""");
        single.ObserveJson("""{"parcelId":"p-3"}""");
        EventShapeSummary singleSummary = single.BuildSummary();

        Assert.Equal(3, singleSummary.ValidSampleCount);
        Assert.True(singleSummary.TryGetField("note", out EventFieldShape note));
        Assert.Equal(2, note.PresentSampleCount);
        Assert.Equal(1, note.MissingSampleCount);
        Assert.Equal(1, note.NullSampleCount);
        Assert.Equal(1, note.NonNullSampleCount);
        Assert.True(note.HasNull);
        Assert.True(note.HasMissing);
        Assert.True(note.HasMixedTypes);
        Assert.False(note.HasMixedNonNullTypes);
        Assert.Equal([EventJsonValueKind.Null, EventJsonValueKind.String], note.ObservedKinds);
        Assert.Equal(1, note.KindSampleCounts[EventJsonValueKind.Null]);
        Assert.Equal(1, note.KindSampleCounts[EventJsonValueKind.String]);

        // Comparing String baseline against String|Null candidate reports a nullability-only change.
        EventShapeCollector nonNullBase = CreateCollector();
        nonNullBase.ObserveJson("""{"note":"always-text"}""");
        EventShapeComparison nullabilityComparison = EventShapeComparer.Compare(nonNullBase.BuildSummary(), singleSummary);
        EventFieldTypeChange nullabilityChange = Assert.Single(nullabilityComparison.TypeChanges);
        Assert.Equal("note", nullabilityChange.Path);
        Assert.True(nullabilityChange.IsNullabilityOnlyChange);
        Assert.False(nullabilityChange.HasNonNullTypeConflict);
        Assert.Equal([EventJsonValueKind.Null], nullabilityChange.AddedKinds);
        Assert.Empty(nullabilityChange.RemovedKinds);
    }

    [Fact]
    public void MixedVersions_TracksMixedTypesAndPartialAbsenceCounts()
    {
        EventShapeCollector baselineCollector = CreateCollector();
        baselineCollector.ObserveJson("""{"version":1,"weight":10.5,"legacyTag":"a"}""");
        baselineCollector.ObserveJson("""{"version":1,"weight":11.0,"legacyTag":"b"}""");
        baselineCollector.ObserveJson("""{"version":1,"weight":12.0,"legacyTag":"c"}""");
        EventShapeSummary baseline = baselineCollector.BuildSummary();

        // Mixed rollout: 2 v1 messages + 2 v2 messages.
        EventShapeCollector mixedCollector = CreateCollector();
        mixedCollector.ObserveJson("""{"version":1,"weight":10.5,"legacyTag":"a"}""");
        mixedCollector.ObserveJson("""{"version":1,"weight":11.5,"legacyTag":"b"}""");
        mixedCollector.ObserveJson("""{"version":2,"weight":"12.5","modernTag":"x"}""");
        mixedCollector.ObserveJson("""{"version":2,"weight":"13.5","modernTag":"y"}""");
        EventShapeSummary mixed = mixedCollector.BuildSummary();

        Assert.Equal(4, mixed.ValidSampleCount);
        Assert.True(mixed.TryGetField("weight", out EventFieldShape mixedWeight));
        Assert.True(mixedWeight.HasMixedTypes);
        Assert.True(mixedWeight.HasMixedNonNullTypes);
        Assert.Equal([EventJsonValueKind.Number, EventJsonValueKind.String], mixedWeight.ObservedKinds);
        Assert.Equal(2, mixedWeight.KindSampleCounts[EventJsonValueKind.Number]);
        Assert.Equal(2, mixedWeight.KindSampleCounts[EventJsonValueKind.String]);
        Assert.Equal(4, mixedWeight.PresentSampleCount);
        Assert.Equal(0, mixedWeight.MissingSampleCount);

        EventShapeComparison comparison = EventShapeComparer.Compare(baseline, mixed);
        Assert.True(comparison.HasDifferences);

        EventFieldShape added = Assert.Single(comparison.AddedFields);
        Assert.Equal("modernTag", added.Path);
        Assert.Equal(2, added.PresentSampleCount);
        Assert.Equal(2, added.MissingSampleCount);

        Assert.Empty(comparison.AbsentFields);

        EventFieldTypeChange weightChange = Assert.Single(comparison.TypeChanges);
        Assert.Equal("weight", weightChange.Path);
        Assert.Equal([EventJsonValueKind.Number], weightChange.BaselineKinds);
        Assert.Equal([EventJsonValueKind.Number, EventJsonValueKind.String], weightChange.CandidateKinds);
        Assert.Equal([EventJsonValueKind.String], weightChange.AddedKinds);
        Assert.Empty(weightChange.RemovedKinds);

        EventFieldPresenceChange legacyPresence = Assert.Single(comparison.PresenceChanges);
        Assert.Equal("legacyTag", legacyPresence.Path);
        Assert.Equal(0, legacyPresence.BaselineField.MissingSampleCount);
        Assert.Equal(2, legacyPresence.CandidateField.MissingSampleCount);
        Assert.Equal(2, legacyPresence.CandidateField.PresentSampleCount);
    }

    [Fact]
    public void NestedArraysAndComplexPaths_TrackMultiDimensionalArraysPerSampleDeduplicationAndRoots()
    {
        EventShapeCollector baselineCollector = CreateCollector();
        baselineCollector.ObserveJson("""
            {
              "tags": ["express", "fragile"],
              "measurements": [[10.5, 20.0], [30.25]],
              "legs": [
                {
                  "hub": "LON",
                  "scans": [
                    { "code": 101, "ok": true },
                    { "code": 102, "ok": false }
                  ]
                },
                {
                  "hub": "MAN",
                  "scans": [
                    { "code": 103, "ok": true }
                  ]
                }
              ],
              "meta": {
                "a.b": 1
              }
            }
            """);
        EventShapeSummary baseline = baselineCollector.BuildSummary();

        Assert.Equal(1, baseline.ValidSampleCount);
        Assert.True(baseline.TryGetField("measurements", out EventFieldShape measurements));
        Assert.Equal([EventJsonValueKind.Array], measurements.ObservedKinds);
        Assert.True(baseline.TryGetField("measurements[]", out EventFieldShape measurementsInner));
        Assert.Equal([EventJsonValueKind.Array], measurementsInner.ObservedKinds);
        Assert.True(baseline.TryGetField("measurements[][]", out EventFieldShape measurementsCell));
        Assert.Equal([EventJsonValueKind.Number], measurementsCell.ObservedKinds);
        Assert.Equal(1, measurementsCell.PresentSampleCount); // Deduplicated per sample!

        Assert.True(baseline.TryGetField("legs[].scans[].code", out EventFieldShape scanCode));
        Assert.Equal([EventJsonValueKind.Number], scanCode.ObservedKinds);
        Assert.Equal(1, scanCode.PresentSampleCount); // 3 scan items across 2 legs still count as 1 sample.
        Assert.True(baseline.TryGetField("legs[].scans[].ok", out EventFieldShape scanOk));
        Assert.Equal([EventJsonValueKind.Boolean], scanOk.ObservedKinds); // true and false collapse to Boolean.
        Assert.True(baseline.TryGetField("""meta["a.b"]""", out EventFieldShape dotted));
        Assert.Equal([EventJsonValueKind.Number], dotted.ObservedKinds);

        // Candidate changes nested array elements, adds a scan field, and includes an empty nested array sample.
        EventShapeCollector candidateCollector = CreateCollector();
        candidateCollector.ObserveJson("""
            {
              "tags": ["express", null],
              "measurements": [["10.5", "20.0"]],
              "legs": [
                {
                  "hub": "LON",
                  "scans": [
                    { "code": "101", "ok": true, "scanner": "S1" }
                  ]
                }
              ],
              "meta": {
                "a.b": 2
              }
            }
            """);
        candidateCollector.ObserveJson("""
            {
              "tags": [],
              "measurements": [[]],
              "legs": [],
              "meta": {
                "a.b": 3
              }
            }
            """);
        EventShapeSummary candidate = candidateCollector.BuildSummary();

        Assert.Equal(2, candidate.ValidSampleCount);
        Assert.True(candidate.TryGetField("tags[]", out EventFieldShape candTags));
        Assert.Equal(1, candTags.PresentSampleCount);
        Assert.Equal(1, candTags.MissingSampleCount);
        Assert.Equal(1, candTags.NullSampleCount);
        Assert.Equal(1, candTags.NonNullSampleCount);
        Assert.Equal([EventJsonValueKind.Null, EventJsonValueKind.String], candTags.ObservedKinds);

        EventShapeComparison comparison = EventShapeComparer.Compare(baseline, candidate);
        Assert.Contains(comparison.AddedFields, static f => f.Path == "legs[].scans[].scanner");
        Assert.Contains(comparison.TypeChanges, static c =>
            c.Path == "measurements[][]" &&
            c.BaselineKinds.SequenceEqual([EventJsonValueKind.Number]) &&
            c.CandidateKinds.SequenceEqual([EventJsonValueKind.String]));
        Assert.Contains(comparison.TypeChanges, static c =>
            c.Path == "legs[].scans[].code" &&
            c.BaselineKinds.SequenceEqual([EventJsonValueKind.Number]) &&
            c.CandidateKinds.SequenceEqual([EventJsonValueKind.String]));
        Assert.Contains(comparison.TypeChanges, static c =>
            c.Path == "tags[]" &&
            c.IsNullabilityOnlyChange);

        // Root-level array vs root-level object is detected via RootKindsChanged.
        EventShapeCollector rootArrayCollector = CreateCollector();
        rootArrayCollector.ObserveJson("""[{"weight":12.5}]""");
        EventShapeSummary rootArray = rootArrayCollector.BuildSummary();
        Assert.True(rootArray.TryGetField("$[].weight", out EventFieldShape rootArrayWeight));
        Assert.Equal([EventJsonValueKind.Number], rootArrayWeight.ObservedKinds);

        EventShapeComparison rootComparison = EventShapeComparer.Compare(baseline, rootArray);
        Assert.True(rootComparison.RootKindsChanged);
        Assert.Equal([EventJsonValueKind.Object], rootComparison.BaselineRootKinds);
        Assert.Equal([EventJsonValueKind.Array], rootComparison.CandidateRootKinds);
    }

    [Fact]
    public void MalformedInput_IsCountedSafelyWithoutPollutingFieldsOrLeakingBodySnippets()
    {
        EventShapeCollector collector = CreateCollector();

        const string secretBrokenToken = "SUPER_SECRET_BROKEN_PAYLOAD_999111";
        Assert.Equal(EventShapeObservationStatus.Observed, collector.ObserveJson("""{"weight":10.5}"""));
        Assert.Equal(EventShapeObservationStatus.MalformedJson, collector.ObserveJson(string.Empty));
        Assert.Equal(EventShapeObservationStatus.MalformedJson, collector.ObserveJson("   "));
        Assert.Equal(EventShapeObservationStatus.MalformedJson, collector.ObserveJson($"not-json {secretBrokenToken}"));
        Assert.Equal(EventShapeObservationStatus.MalformedJson, collector.ObserveJson($"{{\"weight\":12.5,\"broken\":\"{secretBrokenToken}\""));
        Assert.Equal(EventShapeObservationStatus.MalformedJson, collector.ObserveJson("""{"weight":12.5,}"""));
        Assert.Equal(EventShapeObservationStatus.MalformedJson, collector.ObserveJson("""{/* comment */ "weight":12.5}"""));
        Assert.Equal(EventShapeObservationStatus.MalformedJson, collector.ObserveJson("""{"weight":12.5} trailing"""));
        Assert.Equal(EventShapeObservationStatus.MalformedJson, collector.ObserveJson(new ReadOnlyMemory<byte>([0xFF, 0xFE, 0x00, 0x80])));
        Assert.Equal(EventShapeObservationStatus.Observed, collector.ObserveJson("""{"weight":14.0}"""));

        EventShapeSummary summary = collector.BuildSummary();
        Assert.Equal(10, summary.TotalMatchedMessageCount);
        Assert.Equal(2, summary.ValidSampleCount);
        Assert.Equal(8, summary.MalformedSampleCount);
        Assert.Single(summary.Fields);
        Assert.True(summary.TryGetField("weight", out EventFieldShape weight));
        Assert.Equal(2, weight.PresentSampleCount);
        Assert.Equal(0, weight.MissingSampleCount);

        string exportedJson = summary.ToJson(indented: true);
        string report = summary.FormatReport();
        Assert.DoesNotContain(secretBrokenToken, exportedJson, StringComparison.Ordinal);
        Assert.DoesNotContain(secretBrokenToken, report, StringComparison.Ordinal);
    }

    [Fact]
    public void Limits_EnforcePayloadSizeDepthDistinctFieldsPathLengthArrayElementsAndSampleCaps()
    {
        // 1. MaxPayloadBytes
        var sizeCollector = new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            MaxPayloadBytes = 32,
        });
        Assert.Equal(EventShapeObservationStatus.Observed, sizeCollector.ObserveJson("""{"weight":12}"""));
        Assert.Equal(EventShapeObservationStatus.SkippedOversized, sizeCollector.ObserveJson("""{"weight":12,"padding":"012345678901234567890123456789"}"""));
        EventShapeSummary sizeSummary = sizeCollector.BuildSummary();
        Assert.Equal(1, sizeSummary.ValidSampleCount);
        Assert.Equal(1, sizeSummary.OversizedSampleCount);
        Assert.Equal(0, sizeSummary.MalformedSampleCount);
        Assert.Equal(1, sizeSummary.Truncation.OversizedSamplesSkipped);
        Assert.True(sizeSummary.Truncation.AnyLimitReached);

        // 2. MaxDepth
        var depthCollector = new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            MaxDepth = 2,
        });
        depthCollector.ObserveJson("""{"a":{"b":{"c":1}}}""");
        depthCollector.ObserveJson("""{"m":[[1,2]]}""");
        EventShapeSummary depthSummary = depthCollector.BuildSummary();
        Assert.True(depthSummary.Truncation.DepthLimitReached);
        Assert.Equal(2, depthSummary.DepthTruncatedSampleCount);
        Assert.True(depthSummary.TryGetField("a", out _));
        Assert.True(depthSummary.TryGetField("a.b", out _));
        Assert.False(depthSummary.TryGetField("a.b.c", out _));
        Assert.True(depthSummary.TryGetField("m", out _));
        Assert.True(depthSummary.TryGetField("m[]", out _));
        Assert.False(depthSummary.TryGetField("m[][]", out _));

        // 3. MaxDistinctFields
        var fieldCollector = new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            MaxDistinctFields = 2,
        });
        fieldCollector.ObserveJson("""{"f1":1,"f2":2,"f3":3}""");
        fieldCollector.ObserveJson("""{"f1":4,"f2":5,"f4":6}""");
        EventShapeSummary fieldSummary = fieldCollector.BuildSummary();
        Assert.True(fieldSummary.Truncation.FieldLimitReached);
        Assert.Equal(2, fieldSummary.Fields.Count);
        Assert.Equal(2, fieldSummary.Truncation.OmittedFieldObservationCount);
        Assert.True(fieldSummary.TryGetField("f1", out EventFieldShape f1));
        Assert.Equal(2, f1.PresentSampleCount);
        Assert.False(fieldSummary.TryGetField("f3", out _));
        Assert.False(fieldSummary.TryGetField("f4", out _));

        // 4. MaxFieldPathLength
        var pathLengthCollector = new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            MaxFieldPathLength = 10,
        });
        pathLengthCollector.ObserveJson("""{"ok":1,"thisFieldNameIsDefinitelyTooLong":2}""");
        EventShapeSummary pathLengthSummary = pathLengthCollector.BuildSummary();
        Assert.True(pathLengthSummary.Truncation.FieldPathLengthLimitReached);
        Assert.True(pathLengthSummary.TryGetField("ok", out _));
        Assert.Single(pathLengthSummary.Fields);

        // 5. MaxArrayElementsPerArray
        var arrayCollector = new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            MaxArrayElementsPerArray = 2,
        });
        arrayCollector.ObserveJson("""{"items":[1,2,"third-beyond-cap"]}""");
        EventShapeSummary arraySummary = arrayCollector.BuildSummary();
        Assert.True(arraySummary.Truncation.ArrayElementLimitReached);
        Assert.True(arraySummary.TryGetField("items[]", out EventFieldShape itemsElem));
        Assert.Equal([EventJsonValueKind.Number], itemsElem.ObservedKinds);

        // 6. MaxSamples
        var sampleCollector = new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            MaxSamples = 2,
        });
        Assert.Equal(EventShapeObservationStatus.Observed, sampleCollector.ObserveJson("""{"weight":1}"""));
        Assert.Equal(EventShapeObservationStatus.Observed, sampleCollector.ObserveJson("""{"weight":2}"""));
        Assert.Equal(EventShapeObservationStatus.SkippedSampleLimit, sampleCollector.ObserveJson("""{"weight":"3"}"""));
        EventShapeSummary sampleSummary = sampleCollector.BuildSummary();
        Assert.True(sampleSummary.Truncation.SampleLimitReached);
        Assert.Equal(3, sampleSummary.TotalMatchedMessageCount);
        Assert.Equal(2, sampleSummary.ValidSampleCount);
        Assert.Equal(1, sampleSummary.SkippedBySampleLimitCount);
        Assert.True(sampleSummary.TryGetField("weight", out EventFieldShape cappedWeight));
        Assert.Equal([EventJsonValueKind.Number], cappedWeight.ObservedKinds);
    }

    [Fact]
    public void Allowlist_FiltersSensitiveFieldNamesAndSupportsSubtreeWildcardsAndEmptyAllowlist()
    {
        var collector = new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            AllowedFieldPaths = ["weight", "legs[].scans[].code", "dimensions.*"],
        });

        collector.ObserveJson("""
            {
              "weight": 12.5,
              "customerSecretEmail": "alice@example.invalid",
              "dimensions": {
                "height": 10,
                "width": 20,
                "nested": { "depth": 30 }
              },
              "dimensionsExtra": "should-not-match-prefix",
              "legs": [
                {
                  "driverPrivatePhone": "555-0100",
                  "scans": [
                    { "code": 101, "operatorSecretBadge": "BADGE-999" }
                  ]
                }
              ]
            }
            """);

        EventShapeSummary summary = collector.BuildSummary();
        Assert.True(summary.AllowlistApplied);
        Assert.True(summary.Truncation.FilteredFieldObservationCount > 0);
        Assert.Equal(
            ["dimensions.height", "dimensions.nested", "dimensions.nested.depth", "dimensions.width", "legs[].scans[].code", "weight"],
            summary.Fields.Select(static f => f.Path));

        string json = summary.ToJson(indented: true);
        string report = summary.FormatReport();
        foreach (string forbidden in new[]
        {
            "customerSecretEmail",
            "dimensionsExtra",
            "driverPrivatePhone",
            "operatorSecretBadge",
            "alice@example.invalid",
            "555-0100",
            "BADGE-999",
            "should-not-match-prefix",
        })
        {
            Assert.DoesNotContain(forbidden, json, StringComparison.Ordinal);
            Assert.DoesNotContain(forbidden, report, StringComparison.Ordinal);
        }

        // Empty allowlist retains sample counts while omitting all field paths.
        var emptyAllowlist = new EventShapeCollector(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
            AllowedFieldPaths = [],
        });
        emptyAllowlist.ObserveJson("""{"secretField":"secretValue"}""");
        EventShapeSummary emptySummary = emptyAllowlist.BuildSummary();
        Assert.True(emptySummary.AllowlistApplied);
        Assert.Equal(1, emptySummary.ValidSampleCount);
        Assert.Empty(emptySummary.Fields);
        Assert.DoesNotContain("secretField", emptySummary.ToJson(), StringComparison.Ordinal);
        Assert.DoesNotContain("secretValue", emptySummary.ToJson(), StringComparison.Ordinal);
    }

    [Fact]
    public void ExportedSummariesAndComparisons_ContainNoSampleValuesOrMessageBodies()
    {
        const string bodyCanary1 = """{"parcelId":"CANARY_PARCEL_ALPHA_771","weight":987654321,"note":"CANARY_NOTE_BRAVO_882","tags":["CANARY_TAG_CHARLIE_993"]}""";
        const string bodyCanary2 = """{"parcelId":"CANARY_PARCEL_DELTA_445","weight":"CANARY_WEIGHT_ECHO_556","note":null,"extra":"CANARY_EXTRA_FOXTROT_667"}""";
        const string malformedCanary = """{"parcelId":"CANARY_MALFORMED_GOLF_112", broken""";

        EventShapeCollector baselineCollector = CreateCollector();
        baselineCollector.ObserveJson(bodyCanary1);
        baselineCollector.ObserveJson(malformedCanary);
        EventShapeSummary baseline = baselineCollector.BuildSummary();

        EventShapeCollector candidateCollector = CreateCollector();
        candidateCollector.ObserveJson(bodyCanary2);
        EventShapeSummary candidate = candidateCollector.BuildSummary();

        EventShapeComparison comparison = EventShapeComparer.Compare(baseline, candidate);

        string[] exports =
        [
            baseline.ToJson(indented: false),
            baseline.ToJson(indented: true),
            baseline.FormatReport(),
            baseline.ToString(),
            candidate.ToJson(indented: false),
            candidate.ToJson(indented: true),
            candidate.FormatReport(),
            candidate.ToString(),
            comparison.ToJson(indented: false),
            comparison.ToJson(indented: true),
            comparison.FormatReport(),
            comparison.ToString(),
        ];

        string[] forbiddenCanaries =
        [
            "CANARY_PARCEL_ALPHA_771",
            "987654321",
            "CANARY_NOTE_BRAVO_882",
            "CANARY_TAG_CHARLIE_993",
            "CANARY_PARCEL_DELTA_445",
            "CANARY_WEIGHT_ECHO_556",
            "CANARY_EXTRA_FOXTROT_667",
            "CANARY_MALFORMED_GOLF_112",
            bodyCanary1,
            bodyCanary2,
            malformedCanary,
        ];

        foreach (string export in exports)
        {
            foreach (string canary in forbiddenCanaries)
            {
                Assert.DoesNotContain(canary, export, StringComparison.Ordinal);
            }
        }

        // Exported JSON is well-formed and carries only structural metadata and counts.
        using var summaryDoc = JsonDocument.Parse(baseline.ToJson());
        Assert.Equal("parcels", summaryDoc.RootElement.GetProperty("entityPath").GetString());
        Assert.Equal("ParcelWeighed", summaryDoc.RootElement.GetProperty("eventType").GetString());
        Assert.Equal(1, summaryDoc.RootElement.GetProperty("validSampleCount").GetInt32());
        Assert.Equal(1, summaryDoc.RootElement.GetProperty("malformedSampleCount").GetInt32());

        using var comparisonDoc = JsonDocument.Parse(comparison.ToJson());
        Assert.True(comparisonDoc.RootElement.GetProperty("hasDifferences").GetBoolean());
        JsonElement typeChanges = comparisonDoc.RootElement.GetProperty("typeChanges");
        Assert.Equal(2, typeChanges.GetArrayLength());
        Assert.Equal("note", typeChanges[0].GetProperty("path").GetString());
        Assert.Equal("weight", typeChanges[1].GetProperty("path").GetString());
    }

    [Fact]
    public async Task EdgeCases_HandleDuplicateKeysEmptySummariesAndDeadLetterSubQueue()
    {
        // Duplicate keys in one JSON object record both observed kinds while counting the sample once.
        EventShapeCollector duplicateKeys = CreateCollector();
        duplicateKeys.ObserveJson("""{"weight":12.5,"weight":"12.5"}""");
        EventShapeSummary dupSummary = duplicateKeys.BuildSummary();
        Assert.Equal(1, dupSummary.ValidSampleCount);
        Assert.True(dupSummary.TryGetField("weight", out EventFieldShape dupWeight));
        Assert.Equal(1, dupWeight.PresentSampleCount);
        Assert.Equal(0, dupWeight.MissingSampleCount);
        Assert.Equal([EventJsonValueKind.Number, EventJsonValueKind.String], dupWeight.ObservedKinds);
        Assert.Equal(1, dupWeight.KindSampleCounts[EventJsonValueKind.Number]);
        Assert.Equal(1, dupWeight.KindSampleCounts[EventJsonValueKind.String]);

        // Empty summary vs empty summary reports no differences.
        EventShapeSummary emptyA = CreateCollector().BuildSummary();
        EventShapeSummary emptyB = CreateCollector().BuildSummary();
        EventShapeComparison emptyDiff = EventShapeComparer.Compare(emptyA, emptyB);
        Assert.False(emptyDiff.HasDifferences);
        Assert.Empty(emptyDiff.AddedFields);
        Assert.Empty(emptyDiff.AbsentFields);
        Assert.Empty(emptyDiff.TypeChanges);

        // Dead-letter subqueue inspection works through ServiceBusLiteHost without modifying broker state.
        await using var host = await ServiceBusLiteHost.StartAsync();
        await host.Administration.CreateQueueAsync("parcels");
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("parcels");
        await using var receiver = client.CreateReceiver("parcels");

        await sender.SendMessageAsync(new ServiceBusMessage("""{"weight":"bad-string"}""")
        {
            MessageId = "dlq-1",
            Subject = "ParcelWeighed",
        });
        ServiceBusReceivedMessage? received = await receiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(received);
        await receiver.DeadLetterMessageAsync(received, "DeserializationFailed", "weight was string");

        var options = new EventShapeOptions
        {
            Enabled = true,
            EntityPath = "parcels",
            EventType = "ParcelWeighed",
        };
        EventShapeSummary dlqSummary = host.CollectEventShape("parcels", options, TestSubQueue.DeadLetter);
        Assert.Equal(1, dlqSummary.ValidSampleCount);
        Assert.True(dlqSummary.TryGetField("weight", out EventFieldShape dlqWeight));
        Assert.Equal([EventJsonValueKind.String], dlqWeight.ObservedKinds);
    }

    private static EventShapeCollector CreateCollector(
        string entityPath = "parcels",
        string eventType = "ParcelWeighed") =>
        new(new EventShapeOptions
        {
            Enabled = true,
            EntityPath = entityPath,
            EventType = eventType,
        });
}

# Behavioural compatibility test coverage

This is an inventory of selected **local** SDK-facing tests, not a claim of
Azure Service Bus compatibility. The project pins `Azure.Messaging.ServiceBus`
7.21.0 in `Directory.Packages.props`. The tests below run against Service Bus
Lite; no Azure namespace or tier has been verified by this inventory.

| Area | Selected local conformance test | Azure comparison |
| --- | --- | --- |
| SQL matching | `SqlFilterActionRoutingTests.Sql_filter_routes_matching_integer_but_not_nonmatching_or_missing_property` | Not run |
| Dead-letter forwarding | `AutoForwardingTests.Dead_letter_forwarding_preserves_order_for_explicit_and_automatic_dead_letters` | Not run |
| Settlement | `ServiceBusRoundTripTests.AbandonRedeliversWithANewTokenAndDeadLetterMovesToSubqueue` | Not run |
| Settlement error | `ErrorMappingTests.Settling_after_the_lock_expires_fails_with_MessageLockLost` | Not run |
| Session ownership | `SessionTests.Session_queue_orders_delivery_and_supports_state_renewal_and_exclusivity` | Not run |
| Duplicate detection | `DuplicateDetectionTests.Queue_drops_duplicate_ids_in_single_and_batch_sends_and_accepts_distinct_ids` | Not run |
| Scheduling | `AmqpQueueManagementTests.OfficialSdkPeeksSchedulesAndCancelsMessages` | Not run |

The SQL test covers integer equality, a different integer and a missing
property, not a comprehensive type coercion matrix. The scheduling test does
not establish scheduled-message expiry parity. The tests have local-specific
setup; they are not yet a shared two-service harness. In particular, no
cross-service comparison of destinations, counts, settlement results or
error categories has been performed, and no Azure tier is verified.

Run the local conformance project with `dotnet test
tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release`.
The selected tests use loopback and do not require cloud credentials. Other
tests in that project have their own prerequisites; this inventory does not
certify the behavior of every test in the project.

## Remaining work

Issue #183 requires a shared SDK harness and opt-in Azure runs, including
run-scoped disposable entities, bounded cleanup, isolation from production,
cost documentation, normalized service-generated IDs and timestamps, and
separate reporting of skipped versus verified cloud scenarios. These are not
implemented here. Until those runs exist, unknown differences must not be
reported as matches.

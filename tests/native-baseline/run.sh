#!/usr/bin/env bash
# Reproduce the synthetic protocol/SDK baseline in docs/maintainers/native-protocol-baseline.md.
# Usage: bash tests/native-baseline/run.sh [conformance|targeted|embedded]...
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"

# Never pick up a reference target, long-running opt-in, or ambient credentials.
unset SERVICEBUS_DIFFERENTIAL_TARGET SERVICEBUS_DIFFERENTIAL_LONG_LOCAL \
  SERVICEBUS_DIFFERENTIAL_LONG_REFERENCE SERVICEBUS_DIFFERENTIAL_TIMEOUT_SECONDS \
  SERVICEBUS_REFERENCE_CONNECTION_STRING SERVICEBUS_REFERENCE_QUEUE \
  SERVICEBUS_REFERENCE_ALLOW_DEDICATED_QUEUE \
  SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING SERVICEBUS_AZURE_REFERENCE_ADMIN_CONNECTION_STRING \
  SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET \
  SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING SERVICEBUS_EMULATOR_REFERENCE_ADMIN_CONNECTION_STRING \
  SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET SERVICEBUSLITE_SESSION_LONG_RUNNING

conformance=tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj
targeted_filter="FullyQualifiedName~ErrorMappingTests|FullyQualifiedName~InflightDeliveryLimitTests|FullyQualifiedName~AmqpClientTrackingTests|FullyQualifiedName~LocalSecurityTests|FullyQualifiedName~SyntheticIdentityTests|FullyQualifiedName~SessionOwnershipTests|FullyQualifiedName~ManagementEnvelopeTests|FullyQualifiedName~BatchRoundTripTests|FullyQualifiedName~TransactionLimitsTests|FullyQualifiedName~TransactionConnectionScopeTests|FullyQualifiedName~EmbeddedHostTests"

selectors=("$@")
if (( ${#selectors[@]} == 0 )); then
  selectors=(conformance targeted embedded)
fi

echo "revision $(git rev-parse HEAD)"
dotnet --version

for selection in "${selectors[@]}"; do
  case "$selection" in
    conformance)
      echo "== Release conformance =="
      dotnet test "$conformance" -c Release --logger "console;verbosity=minimal"
      ;;
    targeted)
      echo "== Targeted protocol edges =="
      dotnet test "$conformance" -c Release --filter "$targeted_filter" \
        --logger "console;verbosity=minimal" -- RunConfiguration.TreatNoTestsAsError=true
      ;;
    embedded)
      echo "== Embedded host =="
      bash tests/embedded/run.sh
      ;;
    *)
      echo "Unknown selector: $selection" >&2
      exit 2
      ;;
  esac
done

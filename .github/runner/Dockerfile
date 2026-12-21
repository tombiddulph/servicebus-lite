FROM mcr.microsoft.com/dotnet/sdk:11.0 AS dotnet-sdk
FROM node:22-bookworm-slim AS node-runtime
FROM ghcr.io/actions/actions-runner:2.339.1

LABEL org.opencontainers.image.title="servicebus-lite ARC runner" \
      org.opencontainers.image.description="Pre-baked ARC runner with .NET 11 SDK, Node 22, Python 3, and warmed CI caches for servicebus-lite"

USER root

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates \
      python3 \
      python3-pip \
      python3-venv \
 && rm -rf /var/lib/apt/lists/*

COPY --from=dotnet-sdk /usr/share/dotnet /usr/share/dotnet
COPY --from=node-runtime /usr/local/bin/node /usr/local/bin/node
COPY --from=node-runtime /usr/local/lib/node_modules /usr/local/lib/node_modules

ENV DOTNET_ROOT=/usr/share/dotnet \
    DOTNET_NOLOGO=1 \
    DOTNET_CLI_TELEMETRY_OPTOUT=1 \
    DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1 \
    NUGET_PACKAGES=/opt/ci-cache/nuget \
    NUGET_HTTP_CACHE_PATH=/opt/ci-cache/nuget-http

RUN ln -sf /usr/share/dotnet/dotnet /usr/local/bin/dotnet \
 && ln -sf /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -sf /usr/local/lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
 && install -d -o 1001 -g 1001 /opt/ci-cache /opt/ci-cache/nuget /opt/ci-cache/nuget-http /opt/ci-cache/javascript /tmp/warmup \
 && dotnet --list-sdks \
 && node --version \
 && npm --version \
 && python3 --version

USER 1001:1001

COPY --chown=1001:1001 global.json ServiceBusLite.slnx /tmp/warmup/
COPY --chown=1001:1001 src/ServiceBusLite/ServiceBusLite.csproj /tmp/warmup/src/ServiceBusLite/
COPY --chown=1001:1001 src/ServiceBusLite.Broker/ServiceBusLite.Broker.csproj /tmp/warmup/src/ServiceBusLite.Broker/
COPY --chown=1001:1001 tests/ServiceBusLite.Tests/ServiceBusLite.Tests.csproj /tmp/warmup/tests/ServiceBusLite.Tests/
COPY --chown=1001:1001 tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj /tmp/warmup/tests/ServiceBusLite.Conformance/
COPY --chown=1001:1001 tests/python/requirements.txt /tmp/warmup/tests/python/
COPY --chown=1001:1001 tests/javascript/package.json tests/javascript/package-lock.json /tmp/warmup/tests/javascript/

RUN set -eux; \
    dotnet restore /tmp/warmup/ServiceBusLite.slnx; \
    rm -rf /tmp/warmup/*/obj /tmp/warmup/*/*/obj; \
    dotnet restore --source /opt/ci-cache/nuget /tmp/warmup/ServiceBusLite.slnx; \
    cat /tmp/warmup/global.json \
        /tmp/warmup/src/ServiceBusLite/ServiceBusLite.csproj \
        /tmp/warmup/src/ServiceBusLite.Broker/ServiceBusLite.Broker.csproj \
        /tmp/warmup/tests/ServiceBusLite.Tests/ServiceBusLite.Tests.csproj \
        /tmp/warmup/tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj \
      | tr -d '\r' | sha256sum | awk '{print $1}' > /opt/ci-cache/dotnet-deps.sha256; \
    python3 -m venv /opt/ci-cache/python-venv; \
    /opt/ci-cache/python-venv/bin/pip install --no-cache-dir -r /tmp/warmup/tests/python/requirements.txt; \
    tr -d '\r' < /tmp/warmup/tests/python/requirements.txt | sha256sum | awk '{print $1}' > /opt/ci-cache/requirements.sha256; \
    cp /tmp/warmup/tests/javascript/package.json /tmp/warmup/tests/javascript/package-lock.json /opt/ci-cache/javascript/; \
    npm ci --prefix /opt/ci-cache/javascript --no-audit --no-fund; \
    tr -d '\r' < /tmp/warmup/tests/javascript/package-lock.json | sha256sum | awk '{print $1}' > /opt/ci-cache/package-lock.sha256; \
    rm -rf /tmp/warmup /home/runner/.npm

WORKDIR /home/runner

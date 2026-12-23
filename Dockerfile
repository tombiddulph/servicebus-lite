# Native AOT compiler stage. BuildKit uses the target platform by default, so
# the C toolchain and headers match the produced linux-x64 or linux-arm64 ELF.
FROM mcr.microsoft.com/dotnet/sdk:11.0.101@sha256:d50f6bd1a60bcc7a16eb0ea542e5663a7ddba5308a35f106c53e5c4465873831 AS build
ARG TARGETARCH
WORKDIR /src
RUN mkdir -p /data && \
    apt-get update && \
    apt-get install -y --no-install-recommends clang zlib1g-dev && \
    rm -rf /var/lib/apt/lists/*
COPY . .
# Strict Native AOT publish for the target RID. Debug symbols are disabled and
# removed before the final stage copies only the runtime payload.
RUN case "$TARGETARCH" in \
        amd64) rid=linux-x64 ;; \
        arm64) rid=linux-arm64 ;; \
        *) echo "Unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
    esac && \
    dotnet publish src/ServiceBusLite.Native/ServiceBusLite.Native.csproj \
        -c Release \
        -r "$rid" \
        --self-contained true \
        --output /app/publish \
        --artifacts-path /tmp/native-artifacts \
        -p:PublishAot=true \
        -p:PublishTrimmed=true \
        -p:TreatWarningsAsErrors=true \
        -p:IlcTreatWarningsAsErrors=true \
        -p:TrimmerSingleWarn=false \
        -p:EnableTrimAnalyzer=true \
        -p:EnableAotAnalyzer=true \
        -p:DebugType=None \
        -p:DebugSymbols=false \
        -warnaserror \
        --nologo && \
    find /app/publish -type f \( -name '*.dbg' -o -name '*.pdb' \) -delete && \
    test -x /app/publish/ServiceBusLite.Native && \
    test -f /app/publish/libe_sqlite3.so && \
    test "$(find /app/publish -mindepth 1 -maxdepth 1 | wc -l)" -eq 2

# Chiseled-extra adds CA certificates, OpenSSL, zlib, ICU and time-zone data to
# the minimal non-root .NET runtime-deps image. It contains no shell or package
# manager, and already defaults to UID 1654.
FROM mcr.microsoft.com/dotnet/runtime-deps:11.0.1-resolute-chiseled-extra@sha256:5545562e7279a31b2545bbdd2024dcdd213ad0cd9325c797b84f4e8293f10bda AS runtime
LABEL org.opencontainers.image.title="Service Bus Lite" \
      org.opencontainers.image.description="Local Azure Service Bus emulator for development and testing with synthetic data" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.documentation="https://github.com/tombiddulph/servicebus-lite/blob/main/docs/docker.md" \
      org.opencontainers.image.source="https://github.com/tombiddulph/servicebus-lite" \
      org.opencontainers.image.version="0.1.0-preview.2"
# Create the application directory as root so UID 1654 cannot modify it even
# when the container root filesystem is writable.
USER root
WORKDIR /app
COPY --from=build --chmod=0755 /app/publish/ServiceBusLite.Native /app/publish/libe_sqlite3.so ./
COPY --chmod=0644 LICENSE THIRD-PARTY-NOTICES.md ./
COPY --from=build --chown=1654:1654 /data/ /data/
USER 1654
EXPOSE 5672 5300
ENTRYPOINT ["/app/ServiceBusLite.Native"]

FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:11.0.101@sha256:d50f6bd1a60bcc7a16eb0ea542e5663a7ddba5308a35f106c53e5c4465873831 AS build
WORKDIR /src
RUN mkdir /data
COPY . .
# Framework-dependent output includes the SQLite runtimes for both targets.
RUN dotnet publish src/ServiceBusLite/ServiceBusLite.csproj -c Release -o /app/publish /p:UseAppHost=false /p:DebugType=None

FROM mcr.microsoft.com/dotnet/aspnet:11.0.1@sha256:7307feb1b08419ff3d001b9f0280fbc090f5ec31f8de3caddac5b460e9e284a9 AS runtime
LABEL org.opencontainers.image.title="Service Bus Lite" \
      org.opencontainers.image.description="Local Azure Service Bus emulator for development and testing with synthetic data" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.documentation="https://github.com/tombiddulph/servicebus-lite/blob/main/docs/docker.md" \
      org.opencontainers.image.source="https://github.com/tombiddulph/servicebus-lite" \
      org.opencontainers.image.version="0.1.0-preview.2"
WORKDIR /app
COPY --from=build --chown=$APP_UID:$APP_UID /data/ /data/
COPY --from=build /app/publish .
COPY --chmod=0644 LICENSE THIRD-PARTY-NOTICES.md ./
USER $APP_UID
EXPOSE 5672 5300
ENTRYPOINT ["dotnet", "ServiceBusLite.dll"]

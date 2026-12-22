FROM mcr.microsoft.com/dotnet/sdk:11.0.101@sha256:d50f6bd1a60bcc7a16eb0ea542e5663a7ddba5308a35f106c53e5c4465873831 AS build
WORKDIR /src
COPY FunctionApp/FunctionApp.csproj FunctionApp/
COPY Probe/Probe.csproj Probe/
RUN dotnet restore FunctionApp/FunctionApp.csproj && dotnet restore Probe/Probe.csproj
COPY FunctionApp/ FunctionApp/
COPY Probe/ Probe/
RUN dotnet publish FunctionApp/FunctionApp.csproj -c Release -o /out/function --no-restore /p:UseAppHost=false \
    && dotnet publish Probe/Probe.csproj -c Release -o /out/probe --no-restore /p:UseAppHost=false

FROM mcr.microsoft.com/azure-functions/dotnet-isolated:4.1055.300-4-dotnet-isolated10.0@sha256:32c2204072fd98ddc0f09dc6988efec7e4a00bc5408ea46b8340b6cf92fac00e
LABEL org.opencontainers.image.source="https://github.com/tombiddulph/servicebus-lite" \
      org.opencontainers.image.title="sbl-functions" \
      org.opencontainers.image.description="Azure Functions isolated worker Service Bus trigger test image"
ENV AzureWebJobsScriptRoot=/home/site/wwwroot \
    FUNCTIONS_WORKER_RUNTIME=dotnet-isolated \
    DOTNET_EnableDiagnostics=0 \
    AzureFunctionsJobHost__Logging__Console__IsEnabled=true
COPY --from=build /out/function /home/site/wwwroot
COPY --from=build /out/probe /app/probe
ENTRYPOINT ["/azure-functions-host/Microsoft.Azure.WebJobs.Script.WebHost"]
CMD []

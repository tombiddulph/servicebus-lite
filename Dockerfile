FROM mcr.microsoft.com/dotnet/sdk:11.0 AS build
WORKDIR /src
COPY . .
RUN dotnet publish src/ServiceBusLite/ServiceBusLite.csproj -c Release -o /app/publish /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:11.0 AS runtime
WORKDIR /app
RUN mkdir /data && chown $APP_UID:$APP_UID /data
COPY --from=build /app/publish .
USER $APP_UID
EXPOSE 5672 5300
ENTRYPOINT ["dotnet", "ServiceBusLite.dll"]

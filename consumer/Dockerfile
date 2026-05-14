FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY src/ScdConsumer/ScdConsumer.csproj ./ScdConsumer/
RUN dotnet restore ./ScdConsumer/ScdConsumer.csproj
COPY src/ScdConsumer ./ScdConsumer
RUN dotnet publish ./ScdConsumer/ScdConsumer.csproj -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /app .
ENTRYPOINT ["dotnet", "ScdConsumer.dll"]

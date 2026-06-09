# Stage 1: build.
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS builder

WORKDIR /app

COPY *.csproj .
RUN dotnet restore

COPY . .
RUN dotnet publish -c Release -o /publish

# Stage 2: minimal .NET runtime.
FROM mcr.microsoft.com/dotnet/runtime:8.0

WORKDIR /app

COPY --from=builder /publish .

ENTRYPOINT ["dotnet", "reliability-consumer.dll"]

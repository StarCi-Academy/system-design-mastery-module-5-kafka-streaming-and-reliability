# Stage 1: build.
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS builder

WORKDIR /app

# Cache NuGet restore layer.
COPY *.csproj .
RUN dotnet restore

# Build release binary.
COPY . .
RUN dotnet publish -c Release -o /publish

# Stage 2: minimal ASP.NET Core runtime.
FROM mcr.microsoft.com/dotnet/aspnet:8.0

WORKDIR /app

COPY --from=builder /publish .

EXPOSE 3000

ENTRYPOINT ["dotnet", "ingest-api.dll"]

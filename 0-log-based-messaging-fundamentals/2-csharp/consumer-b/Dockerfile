# Build stage: restore and publish with .NET 8 SDK
FROM mcr.microsoft.com/dotnet/sdk:8.0-alpine AS build
WORKDIR /app
COPY *.csproj .
RUN dotnet restore
COPY . .
RUN dotnet publish -c Release -o /publish

# Run stage: slim runtime image (no web server needed for a worker service)
FROM mcr.microsoft.com/dotnet/runtime:8.0-alpine
WORKDIR /app
COPY --from=build /publish .
ENTRYPOINT ["dotnet", "consumer-b.dll"]

# Build stage — restore packages and compile.
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /app
# Copy project file first for NuGet package layer caching.
COPY *.csproj .
RUN dotnet restore
# Copy all source files and publish a self-contained release binary.
COPY . .
RUN dotnet publish -c Release -o /out

# Runtime stage — only the ASP.NET Core runtime, no SDK.
FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /out .
# Listen on port 3000 to match the TypeScript and Go producers.
ENV ASPNETCORE_URLS=http://+:3000
EXPOSE 3000
ENTRYPOINT ["dotnet", "OrderingKafka.dll"]

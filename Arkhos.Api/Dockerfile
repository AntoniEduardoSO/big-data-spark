
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src


COPY ["Arkhos.Api.csproj", "./"]
RUN dotnet restore "Arkhos.Api.csproj"


COPY . .
RUN dotnet publish "Arkhos.Api.csproj" -c Release -o /app/publish


FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final
WORKDIR /app
COPY --from=build /app/publish .

# Define a porta interna do container
ENV ASPNETCORE_HTTP_PORTS=8080
EXPOSE 8080

ENTRYPOINT ["dotnet", "Arkhos.Api.dll"]
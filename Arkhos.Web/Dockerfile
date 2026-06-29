FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY ["Arkhos.Web.csproj", "./"]
RUN dotnet restore "Arkhos.Web.csproj"

COPY . .
RUN dotnet publish "Arkhos.Web.csproj" -c Release -o /app/publish


FROM nginx:alpine AS final
WORKDIR /usr/share/nginx/html


RUN rm -rf ./*


COPY --from=build /app/publish/wwwroot .


EXPOSE 80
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

RUN echo "server { listen 80; location / { root /usr/share/nginx/html; try_files \$uri \$uri/ /index.html; } }" > /etc/nginx/conf.d/default.conf


EXPOSE 80
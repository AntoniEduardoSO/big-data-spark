# Big-Data-spark

This repository focus in how to web-scraping K-12 education microdata from INEP, and storage these data into Apache Spark.

Using C# with Selenium library to surpass non official API of INEP microdata.


# 1. In the terminal run this command.

``` bash
dotnet restore
dotnet clean
dotnet build
dotnet run
```

# 2. In the same terminal, run this command.


``` bash
docker compose up -d
sudo docker exec -it big-data-spark-spark-master-1 spark-submit /opt/spark/data/etl_spark.py
```

The last terminal is in the beginning form, to do is separate to only need to run dotnet run.


# Big-Data Arkhos: K-12 Educational Data Analytics Platform

![Big Data](https://img.shields.io/badge/Big%20Data-Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![.NET](https://img.shields.io/badge/.NET%2010-ASP.NET%20Core-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)
![Blazor](https://img.shields.io/badge/Blazor-WebAssembly-5C2D91?style=for-the-badge&logo=blazor&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Container-2496ED?style=for-the-badge&logo=docker&logoColor=white)

Arkhos is a distributed Big Data architecture designed to ingest, process, and visualize massive K-12 educational microdata (over 50 million records) provided by the Brazilian National Institute of Educational Studies and Research (INEP). 

This project aims to solve the computational bottleneck of analyzing large-scale government datasets by utilizing distributed processing and columnar storage, ultimately delivering a real-time interactive dashboard for educational indicators and school dropout rates in the state of Alagoas.

## System Architecture

The pipeline is divided into four main layers:
1. **Data Ingestion (Scraping):** A C# module using Selenium automates the extraction of legacy and current microdata, bypassing the lack of official INEP APIs.
2. **Distributed ETL (Apache Spark):** Spark processes, cleans, spatial-bins (for heatmaps), and aggregates years of CSV data (2017-2025).
3. **Serving Layer (Apache Parquet):** Processed data is saved into Parquet format, offering heavy Snappy compression and columnar reading efficiency.
4. **Analytics & Visualization:** An ASP.NET Core API reads the Parquet lake and serves the data to a Blazor WebAssembly dashboard, featuring interactive choropleth maps and time-series charts.

## How to Run the Project

### Prerequisites
Make sure you have [Docker](https://docs.docker.com/get-docker/) and the [.NET SDK](https://dotnet.microsoft.com/download) installed on your machine.

### Step 1: Data Ingestion (Optional / Scraping)
If you need to fetch the raw data from INEP, run the scraper module:
```bash
dotnet restore
dotnet clean
dotnet build
dotnet run

```

### Step 2: Spin up the Infrastructure
Start the entire ecosystem (Spark Master, Spark Workers, Arkhos API, and Arkhos Web) using Docker Compose:
```bash
docker compose up -d
```

### Step 3: Execute the Spark ETL Pipeline
Submit the Big Data processing job to the Spark Master node. This script will transform the raw CSVs into the optimized Parquet Data Lake:

```bash
sudo docker exec -it big-data-spark-spark-master-1 spark-submit /opt/spark/data/etl_spark.py
```

### Step 4: Access the Dashboard
Once the Spark job finishes saving the Parquet files, the API will be ready to serve the data.
Open your browser and navigate to:
1. **Dashboard (UI): http://localhost:5264
2. **API Endpoints: http://localhost:5066/api/dashboard/...

## Key Features
1. **Historical Heatmaps: Geospatial aggregation of school dropouts using Leaflet.js.
2. **Enrollment Evolution: Time-series tracking across different educational stages.
3. **High Performance: Queries that would normally take minutes on raw CSVs are executed in milliseconds due to the Parquet columnar architecture and Spark's spatial-binning strategies.
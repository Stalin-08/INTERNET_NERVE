# INTERNET NERVE
## Network Performance Monitoring and Analytics Platform

### 1. Project Overview

INTERNET NERVE is a network performance monitoring and analytics platform that analyses internet measurement data collected from **RIPE Atlas**.

The project focuses on understanding network reliability and performance through two main business objectives:

1. Packet Loss Analysis
2. Network Latency Analysis

The platform uses PostgreSQL for structured database storage, Silo Object Storage for Parquet files, and a Bronze–Silver–Gold data processing architecture. The processed Gold data is visualised through an interactive Streamlit dashboard.

### 2. Business Objectives

**Objective 1: Packet Loss Analysis**

- Calculate the total number of packets sent and received.
- Identify the number of lost packets.
- Calculate packet-loss percentages.
- Identify destinations with higher packet loss.

**Objective 2: Network Latency Analysis**

- Calculate average network response time.
- Identify maximum observed latency.
- Compare latency across different destinations.
- Identify destinations with higher response times.

### 3. System Architecture

The project follows a Medallion-style data architecture.

**Data Source: RIPE Atlas**

RIPE Atlas provides internet measurement data, including network response times and packet transmission results.

**Database: PostgreSQL**

Stores structured network measurement records.

**Object Storage: Silo**

Stores data in Parquet format using separate storage buckets:

- `internet-nerve-bronze`
- `internet-nerve-silver`
- `internet-nerve-gold`
- `internet-nerve-raw`

**Data Processing Layers**

| Layer | Purpose |
|---|---|
| Bronze | Stores ingested measurement data |
| Silver | Cleans and prepares measurement data |
| Gold | Produces processed data for analytics |

**Dashboard: Streamlit**

Reads processed Gold Parquet data from Silo and presents interactive network performance analytics.

### 4. Technologies Used

- Python
- PostgreSQL
- Apache Spark
- Silo Object Storage
- Parquet
- Docker and Docker Compose
- Streamlit
- Pandas
- Plotly
- RIPE Atlas

### 5. Project Structure

```text
INTERNET-NERVE/
│
├── config/
│   ├── db_config.py
│   └── storage_config.py
│
├── dashboard/
│   ├── app.py
│   └── app_backup.py
│
├── drivers/
│   └── postgresql-42.7.15.jar
│

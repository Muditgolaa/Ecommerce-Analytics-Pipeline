# 🚀 Serverless E-Commerce Analytics Pipeline

An end-to-end serverless data engineering and analytics project built using AWS services to process, transform, and analyze e-commerce transaction data from the UCI Online Retail dataset.

---

## 📌 Project Overview

This project demonstrates how raw transactional data can be transformed into actionable business insights using a modern cloud-based data pipeline.

The pipeline:

- Ingests raw retail transaction data
- Cleans and transforms data using PySpark
- Stores curated datasets in Amazon S3
- Performs analytical queries using SQL
- Visualizes business insights through an interactive Power BI dashboard

Dataset Size: **541,909 Transactions**

---

## 🏗️ Architecture

```text
Raw CSV Data
      │
      ▼
Amazon S3 (Raw Zone)
      │
      ▼
AWS Glue ETL Job (PySpark)
      │
      ▼
Amazon S3 (Curated Zone)
      │
      ▼
SQL Analytics
      │
      ▼
Power BI Dashboard
```

---

## ☁️ AWS Services Used

| Service | Purpose |
|----------|----------|
| Amazon S3 | Data Storage |
| AWS Glue | Serverless ETL Processing |
| PySpark | Data Cleaning & Transformation |
| SQL | Business Analytics |
| Power BI | Dashboard & Visualization |

---

## 📂 Repository Structure

```text
Serverless E-Commerce Analytics Pipeline/
│
├── dashboard/
│   ├── Serverless E-Commerce Analytics Dashboard.pbix
│   └── Dashboard PDF
│
├── data/
│   ├── Online Retail.csv
│   └── sample_100_rows.csv
│
├── etl/
│   └── glue_etl_job.py
│
├── sql/
│   ├── Country_Revenue.sql
│   ├── revenuetrend.sql
│   ├── RFMSegmentation.sql
│   ├── Top_20_Products.sql
│   └── top10CustomersbyRevenue.sql
│
├── .gitignore
└── README.md
```

---

## ⚙️ ETL Pipeline

### Data Extraction

- Raw retail dataset uploaded to Amazon S3
- AWS Glue reads source data directly from S3

### Data Transformation

Implemented using PySpark:

- Removed null values
- Removed cancelled transactions
- Removed negative quantities
- Converted data types
- Generated revenue metrics
- Applied business rules and filters

### Data Loading

- Processed data written back to Amazon S3
- Optimized for analytical querying

---

## 📊 SQL Analytics

The project includes analytical SQL queries for:

### Revenue Trend Analysis

Tracks monthly and yearly sales performance.

### Country Revenue Analysis

Identifies top revenue-generating countries.

### Top Products Analysis

Determines best-selling products based on revenue.

### Customer Revenue Analysis

Finds highest-value customers.

### RFM Segmentation

Segments customers based on:

- Recency
- Frequency
- Monetary Value

Used for customer behavior analysis and marketing strategies.

---

## 📈 Dashboard Features

Interactive Power BI dashboard containing:

### Executive KPIs

- Total Revenue
- Total Orders
- Total Customers
- Average Order Value

### Revenue Analysis

- Monthly Revenue Trend
- Revenue by Country

### Product Insights

- Top 20 Products
- Product Performance

### Customer Analytics

- Top Customers
- RFM Segmentation

---

## 🔍 Key Business Insights

- Revenue shows strong seasonal trends.
- A small percentage of customers contribute a significant share of revenue.
- Certain products consistently drive the majority of sales.
- Customer segmentation helps identify loyal and high-value customers.

---

## 🛠️ How to Run

### Step 1

Upload dataset to Amazon S3.

### Step 2

Configure AWS Glue ETL Job.

### Step 3

Run the PySpark ETL script:

```python
glue_etl_job.py
```

### Step 4

Store transformed data in Amazon S3.

### Step 5

Execute SQL analytical queries.

### Step 6

Open the Power BI dashboard file:

```text
dashboard/Serverless E-Commerce Analytics Dashboard.pbix
```

---

## 🎯 Skills Demonstrated

- Data Engineering
- ETL Pipeline Development
- AWS Cloud Services
- PySpark
- SQL Analytics
- Data Warehousing Concepts
- Business Intelligence
- Power BI Dashboarding

---

## 👨‍💻 Author

**Mudit Gola**

B.Tech Information Technology

---

## ⭐ Future Improvements

- AWS Athena Integration
- AWS Glue Crawlers
- Automated Workflow Scheduling
- Real-Time Streaming Analytics
- Data Quality Monitoring
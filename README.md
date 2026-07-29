# 🚀 Serverless E-Commerce Analytics Pipeline

An end-to-end serverless data engineering and analytics project built on AWS to process, transform, and analyze e-commerce transaction data from the UCI Online Retail dataset — from raw S3 ingestion through PySpark transformation, Athena SQL analytics, and a Power BI dashboard.

---

## 📌 Project Overview

The pipeline:

- Ingests raw retail transaction data into Amazon S3
- Cleans and transforms it with a PySpark job on AWS Glue
- Writes curated, partitioned Parquet datasets back to S3
- Queries the curated data with Amazon Athena (SQL against a Glue Data Catalog database, `ecommerce_db`)
- Visualizes the results in an interactive Power BI dashboard
- This is a batch pipeline — the Glue job runs on-demand/scheduled, not a real-time stream.

Dataset size: **541,909 transactions**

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
Amazon S3 (Curated Zone — partitioned Parquet)
      │
      ▼
Amazon Athena (SQL over Glue Data Catalog)
      │
      ▼
Power BI Dashboard
```

---

## ☁️ AWS Services Used

| Service | Purpose |
|----------|----------|
| Amazon S3 | Raw + curated data storage |
| AWS Glue | Serverless ETL processing (PySpark) & Data Catalog |
| Amazon Athena | Serverless SQL analytics over curated Parquet |
| Power BI | Dashboard & visualization |

---

## 📂 Repository Structure

```text
Serverless E-Commerce Analytics Pipeline/
│
├── dashboard/
│   ├── Serverless E-Commerce Analytics Dashboard mg.pbix
│   └── Serverless E-Commerce Analytics Dashboard mg.pdf
│
├── data/
│   ├── Online Retail.csv        (gitignored — not tracked in repo)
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

## ⚙️ ETL Pipeline (`etl/glue_etl_job.py`)

Runs as an AWS Glue job (PySpark). Reads the raw CSV from `s3://serverless-ecommerce-raw-data-2024/raw/` and writes curated Parquet to `s3://serverless-ecommerce-curated-data-2024/curated/`.

**Cleaning**
- Drops rows with null `CustomerID`
- Removes cancelled orders (`InvoiceNo` starting with "C")
- Removes non-positive `Quantity` / `UnitPrice`
- Casts `CustomerID` to integer, parses `InvoiceDate`

**Feature engineering**
- Computes `Revenue` = `Quantity × UnitPrice`
- Extracts `Year`, `Month`, `Day`, `Hour`, `DayOfWeek`

**Output tables written to the curated zone**
- `transactions/` — cleaned, feature-enriched line items, partitioned by `Year`/`Month`
- `rfm/` — per-customer Recency, Frequency, Monetary scores (quintile-based R/F/M scores) and a `Segment` label (Champions, Loyal Customers, Potential Loyalists, At Risk, Lost)
- `products/` — per-product revenue, quantity sold, transaction count, avg price, unique customers, countries reached
- `monthly/` — monthly revenue, order count, unique customers, avg order value
- `geography/` — per-country revenue, unique customers, order count

---

## 📊 SQL Analytics (`sql/`)

Queries run in Amazon Athena against the Glue Data Catalog database `ecommerce_db`, over the curated tables written by the ETL job (`curated_transactions`, `curated_monthly`).

| File | What it computes |
|------|------|
| `revenuetrend.sql` | Monthly revenue & transaction totals from `curated_monthly` |
| `Country_Revenue.sql` | Revenue and unique customers by country |
| `Top_20_Products.sql` | Top 20 products by revenue and units sold |
| `top10CustomersbyRevenue.sql` | Top 10 customers by revenue and order count |
| `RFMSegmentation.sql` | Recency/frequency/monetary rollup per customer |

---

## 📈 Dashboard (`dashboard/`)

Power BI dashboard (`.pbix`) built on the Athena query outputs above, with an exported `.pdf` snapshot included.

<img width="1423" height="801" alt="Screenshot 2026-07-29 at 10 37 52 PM" src="https://github.com/user-attachments/assets/19c097db-9c27-41e6-bce6-23d6b600ceaf" />


**KPIs**: sum & max revenue, customer count, country count

**Visuals**:
- Monthly Revenue Trend (2010–2011) — dual-axis revenue + transaction count
- Top 20 Products by Revenue — treemap
- Top 10 Customers by Revenue — bar chart
- RFM Customer Segmentation — scatter plot (avg. monetary vs. frequency, sized/colored by customer)
- Revenue by Country — filled map

---

## 🛠️ How to Run

1. Upload `Online Retail.csv` to the raw S3 bucket.
2. Configure and run the AWS Glue job using `etl/glue_etl_job.py`.
3. Confirm curated Parquet output lands in the curated S3 bucket, partitioned by year/month.
4. Create/refresh the Glue Data Catalog database `ecommerce_db` (via crawler or manual DDL) so Athena can query the curated tables.
5. Run the queries in `sql/` via Amazon Athena.
6. Open `dashboard/Serverless E-Commerce Analytics Dashboard mg.pbix` in Power BI and refresh against your query results.

---

## 🔍 Key Business Insights

- Revenue shows strong seasonal trends, peaking in November.
- A small share of customers contributes a disproportionate share of revenue.
- A handful of products consistently drive the majority of sales.
- RFM segmentation separates high-value/loyal customers from at-risk and lapsed ones.

---

## 🎯 Skills Demonstrated

- Data Engineering & ETL Pipeline Development
- AWS Cloud Services (S3, Glue, Athena)
- PySpark
- SQL Analytics
- Power BI Dashboarding

---

## 👨‍💻 Author

**Mudit Gola** — B.Tech Information Technology, DTU

---

## ⭐ Future Improvements

- AWS Glue Crawlers for automatic schema/partition discovery
- Automated workflow scheduling (e.g., Step Functions / EventBridge)
- Real-time streaming analytics (Kinesis)
- Data quality monitoring (Glue Data Quality / Deequ)

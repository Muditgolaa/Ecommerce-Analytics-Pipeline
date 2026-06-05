import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.types import *

# Initialize Glue & Spark contexts
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# ==========================================
# SANITIZED REGIONAL BUCKET STRINGS
# ==========================================
RAW_BUCKET = 's3://serverless-ecommerce-raw-data-2024/raw/'
CURATED_BUCKET = 's3://serverless-ecommerce-curated-data-2024/curated/'

# STEP 1: Read raw CSV from S3
print('Reading raw data from S3...')
df_raw = (spark.read
          .option('header', 'true')
          .option('inferSchema', 'true')
          .csv(RAW_BUCKET + 'Online Retail.csv'))

print(f'Raw records: {df_raw.count()}')

# STEP 2: Data Cleaning
print('Cleaning data...')
df_clean = df_raw.filter(F.col('CustomerID').isNotNull())
df_clean = df_clean.filter(~F.col('InvoiceNo').startswith('C'))
df_clean = df_clean.filter((F.col('Quantity') > 0) & (F.col('UnitPrice') > 0))
df_clean = df_clean.withColumn('CustomerID', F.col('CustomerID').cast(IntegerType()))
df_clean = df_clean.withColumn('InvoiceDate', F.to_timestamp(F.col('InvoiceDate'), 'M/d/yyyy H:mm'))

# STEP 3: Feature Engineering
print('Calculating revenue and time features...')
df_features = df_clean.withColumn('Revenue', F.round(F.col('Quantity') * F.col('UnitPrice'), 2))
df_features = (df_features
               .withColumn('Year', F.year('InvoiceDate'))
               .withColumn('Month', F.month('InvoiceDate'))
               .withColumn('Day', F.dayofmonth('InvoiceDate'))
               .withColumn('Hour', F.hour('InvoiceDate'))
               .withColumn('DayOfWeek', F.dayofweek('InvoiceDate')))

# STEP 4: Aggregated Transactions (main table)
print('Saving transactions table...')
df_transactions = df_features.select(
    'InvoiceNo', 'StockCode', 'Description', 'Quantity',
    'InvoiceDate', 'UnitPrice', 'CustomerID', 'Country',
    'Revenue', 'Year', 'Month', 'Day', 'Hour', 'DayOfWeek'
)

(df_transactions.write
 .mode('overwrite')
 .partitionBy('Year', 'Month')
 .parquet(CURATED_BUCKET + 'transactions/'))

# STEP 5: RFM Customer Segmentation
print('Calculating RFM scores...')
max_date_val = df_features.agg(F.max('InvoiceDate')).collect()[0][0]

rfm = df_features.groupBy('CustomerID').agg(
    F.datediff(F.lit(max_date_val), F.max('InvoiceDate')).alias('Recency'),
    F.countDistinct('InvoiceNo').alias('Frequency'),
    F.round(F.sum('Revenue'), 2).alias('Monetary')
)

r_tile = rfm.approxQuantile('Recency', [0.2, 0.4, 0.6, 0.8], 0.01)
f_tile = rfm.approxQuantile('Frequency', [0.2, 0.4, 0.6, 0.8], 0.01)
m_tile = rfm.approxQuantile('Monetary', [0.2, 0.4, 0.6, 0.8], 0.01)

rfm = rfm.withColumn('R_Score', 
    F.when(F.col('Recency') <= r_tile[0], 5)
    .when(F.col('Recency') <= r_tile[1], 4)
    .when(F.col('Recency') <= r_tile[2], 3)
    .when(F.col('Recency') <= r_tile[3], 2)
    .otherwise(1)
)

rfm = rfm.withColumn('F_Score', 
    F.when(F.col('Frequency') >= f_tile[3], 5)
    .when(F.col('Frequency') >= f_tile[2], 4)
    .when(F.col('Frequency') >= f_tile[1], 3)
    .when(F.col('Frequency') >= f_tile[0], 2)
    .otherwise(1)
)

rfm = rfm.withColumn('M_Score', 
    F.when(F.col('Monetary') >= m_tile[3], 5)
    .when(F.col('Monetary') >= m_tile[2], 4)
    .when(F.col('Monetary') >= m_tile[1], 3)
    .when(F.col('Monetary') >= m_tile[0], 2)
    .otherwise(1)
)

rfm = rfm.withColumn('RFM_Score', (F.col('R_Score') + F.col('F_Score') + F.col('M_Score')))

rfm = rfm.withColumn('Segment',
    F.when(F.col('RFM_Score') >= 13, 'Champions')
    .when(F.col('RFM_Score') >= 10, 'Loyal Customers')
    .when(F.col('RFM_Score') >= 7, 'Potential Loyalists')
    .when(F.col('RFM_Score') >= 5, 'At Risk')
    .otherwise('Lost')
)

rfm.write.mode('overwrite').parquet(CURATED_BUCKET + 'rfm/')

# STEP 6: Product Performance Analytics
print('Calculating product performance...')
products = df_features.groupBy('StockCode', 'Description').agg(
    F.sum('Quantity').alias('TotalQuantitySold'),
    F.round(F.sum('Revenue'), 2).alias('TotalRevenue'),
    F.count('InvoiceNo').alias('TransactionCount'),
    F.round(F.avg('UnitPrice'), 2).alias('AvgPrice'),
    F.countDistinct('CustomerID').alias('UniqueCustomers'),
    F.countDistinct('Country').alias('CountriesReached')
)
products.write.mode('overwrite').parquet(CURATED_BUCKET + 'products/')

# STEP 7: Monthly Revenue Trends
print('Calculating monthly revenue trends...')
monthly = df_features.groupBy('Year', 'Month').agg(
    F.round(F.sum('Revenue'), 2).alias('TotalRevenue'),
    F.countDistinct('InvoiceNo').alias('TotalOrders'),
    F.countDistinct('CustomerID').alias('UniqueCustomers'),
    F.round(F.avg('Revenue'), 2).alias('AvgOrderValue')
).orderBy('Year', 'Month')

monthly.write.mode('overwrite').parquet(CURATED_BUCKET + 'monthly/')

# STEP 8: Country Revenue Rollup
print('Calculating country-level analytics...')
geo = df_features.groupBy('Country').agg(
    F.round(F.sum('Revenue'), 2).alias('TotalRevenue'),
    F.countDistinct('CustomerID').alias('UniqueCustomers'),
    F.countDistinct('InvoiceNo').alias('TotalOrders')
).orderBy(F.desc('TotalRevenue'))

geo.write.mode('overwrite').parquet(CURATED_BUCKET + 'geography/')

print('ETL Job Completed Successfully!')
job.commit()
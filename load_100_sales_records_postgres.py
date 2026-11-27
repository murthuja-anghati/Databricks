# Databricks notebook source
# MAGIC %md
# MAGIC # Load 100 records: CSV -> PostgreSQL `sales_records`
# MAGIC Fill in the **connection settings** in the next cell, then **Run all**.
# MAGIC The table must already exist (run `create_sales_table_postgres.sql` first).

# COMMAND ----------
# ---------- CONFIG: file + table ----------
SOURCE_PATH = "/Downloads/100-Sales-Records.csv"   # path of your uploaded CSV in Databricks
PG_TABLE    = "public.sales_records1"                  # schema.table in PostgreSQL
ROW_LIMIT   = 100
RELOAD      = True                                    # True = empty the table first (re-runs keep exactly 100 rows)

# ---------- CONFIG: PostgreSQL connection details (YOU must fill these in) ----------
PG_HOST     = "your-host.postgres.database.azure.com"  # server name / IP, e.g. mydb.abc123.us-east-1.rds.amazonaws.com
PG_PORT     = "5432"                                    # default PostgreSQL port
PG_DATABASE = "your_database"                           # database name
PG_SSLMODE  = "require"                                 # cloud-hosted Postgres usually needs SSL; use "disable" only for local/test servers

USE_SECRETS = False       # True = read user/password from a Databricks secret scope (recommended)
if USE_SECRETS:
    PG_USER     = dbutils.secrets.get(scope="my_scope", key="pg_user")
    PG_PASSWORD = dbutils.secrets.get(scope="my_scope", key="pg_password")
else:
    # Quick test only: do NOT commit or share a notebook with real passwords in it
    PG_USER     = "your_username"
    PG_PASSWORD = "your_password"

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DATABASE}?sslmode={PG_SSLMODE}"
JDBC_PROPS = {"user": PG_USER, "password": PG_PASSWORD, "driver": "org.postgresql.Driver"}

# COMMAND ----------
# ---------- 1. TEST THE CONNECTION ----------
test = (
    spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("query", "SELECT current_database() AS db, current_user AS usr, version() AS ver")
        .options(**JDBC_PROPS)
        .load()
)
display(test)     # if this fails, fix host/port/credentials/firewall before continuing

# COMMAND ----------
# ---------- 2. READ THE CSV (first 100 rows) ----------
from pyspark.sql import functions as F
from pyspark.sql.types import *

# Schema is applied by column POSITION, so the CSV column order must match this list
schema = StructType([
    StructField("region",         StringType()),
    StructField("country",        StringType()),
    StructField("item_type",      StringType()),
    StructField("sales_channel",  StringType()),
    StructField("order_priority", StringType()),
    StructField("order_date",     DateType()),
    StructField("order_id",       LongType()),
    StructField("ship_date",      DateType()),
    StructField("units_sold",     IntegerType()),
    StructField("unit_price",     DecimalType(12, 2)),
    StructField("unit_cost",      DecimalType(12, 2)),
    StructField("total_revenue",  DecimalType(18, 2)),
    StructField("total_cost",     DecimalType(18, 2)),
    StructField("total_profit",   DecimalType(18, 2)),
])

df = (
    spark.read
        .schema(schema)
        .option("header", True)
        .option("dateFormat", "M/d/yyyy")
        .option("mode", "PERMISSIVE")
        .csv(SOURCE_PATH)
        .limit(ROW_LIMIT)
        .withColumn("source_file", F.lit(SOURCE_PATH))   # load_ts is filled by the table's DEFAULT
)
display(df.limit(5))

# COMMAND ----------
# ---------- 3. WRITE TO POSTGRESQL ----------
writer = (
    df.write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", PG_TABLE)
        .options(**JDBC_PROPS)
        .option("batchsize", 1000)
)

if RELOAD:
    # overwrite + truncate = empties the table but keeps its definition (no DROP)
    writer.option("truncate", "true").mode("overwrite").save()
else:
    writer.mode("append").save()

# COMMAND ----------
# ---------- 4. VALIDATE (reads the count back from PostgreSQL) ----------
cnt = (
    spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("query", f"SELECT COUNT(*) AS cnt FROM {PG_TABLE}")
        .options(**JDBC_PROPS)
        .load()
        .collect()[0]["cnt"]
)
print(f"Rows in {PG_TABLE}: {cnt}")
assert cnt == ROW_LIMIT, f"Expected {ROW_LIMIT} rows but found {cnt}"
print("SUCCESS: 100 records inserted into PostgreSQL")

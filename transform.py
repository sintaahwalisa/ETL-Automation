'''
=================================================
Milestone 3

Nama  : Sinta Ahwalisa Putri
Batch : CODA-013-RMT

Program ini dibuat untuk melakukan automatisasi extract, transform dan load ke database MongoDB menggunakan airflow. 
Dataset berasal dari Kaggle mengenai penjualan produk pertanian pada rentang tahun 2022-2023.
=================================================
'''

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, year, quarter, month, to_date,
    dense_rank, concat_ws, md5
)
from pyspark.sql.types import (
    IntegerType, FloatType, StringType
)
from pyspark.sql.window import Window


def transform(df):
    # ============================
    # 1. Parse & clean date
    # ============================
    df = (
        df.withColumn("Sale_Date", to_date(col("sale_date")))
          .dropna(subset=["product_id", "Sale_Date", "price_per_kg"])
          .dropDuplicates()
    )

    # ============================
    # 2. Time attributes
    # ============================
    df = (
        df.withColumn("Sale_Year", year(col("Sale_Date")))
          .withColumn("Sale_Quarter", quarter(col("Sale_Date")))
          .withColumn("Sale_Month", month(col("Sale_Date")))
          .withColumn(
              "Sale_Quarter_Label",
              col("Sale_Quarter").cast(StringType())
          )
    )

    # ============================
    # 3. Business metrics
    # ============================
    df = (
        df.withColumn("Revenue", col("units_sold_kg") * col("price_per_kg"))
          .withColumn(
              "Remaining_Inventory_Value",
              col("units_on_hand_kg") * col("price_per_kg")
          )
          .withColumn(
              "Inventory_Sales_Diff",
              col("units_shipped_kg") - col("units_sold_kg")
          )
    )

    # ============================
    # 4. Data type casting
    # ============================
    df = (
        df.withColumn("Product_ID", col("product_id").cast(StringType()))
          .withColumn("Product_Name", col("product_name").cast(StringType()))
          .withColumn("Category", col("category").cast(StringType()))
          .withColumn("Supplier", col("supplier").cast(StringType()))
          .withColumn("Farm_Location", col("farm_location").cast(StringType()))
          .withColumn("Units_Shipped", col("units_shipped_kg").cast(IntegerType()))
          .withColumn("Units_Sold", col("units_sold_kg").cast(IntegerType()))
          .withColumn("Units_On_Hand", col("units_on_hand_kg").cast(IntegerType()))
          .withColumn("Price_Per_Kg", col("price_per_kg").cast(FloatType()))
          .withColumn("Revenue", col("revenue").cast(FloatType()))
          .withColumn(
              "Remaining_Inventory_Value",
              col("Remaining_Inventory_Value").cast(FloatType())
          )
          .withColumn(
              "Inventory_Sales_Diff",
              col("Inventory_Sales_Diff").cast(IntegerType())
          )
    )

    # ============================
    # 5. TRANSACTION ID (HASH-BASED)
    # ============================
    df = df.withColumn(
        "Transaction_ID",
        md5(
            concat_ws(
                "|",
                col("Product_ID"),
                col("Sale_Date"),
                col("Supplier"),
                col("Units_Sold"),
                col("Revenue")
            )
        ).substr(1, 12)
    )

    # ============================
    # 6. DIMENSION TABLES
    # ============================

    # ---- Dimension: Product ----
    dim_product = (
        df.select(
            col("Product_ID"),
            col("Product_Name"),
            col("Category"),
            col("Supplier"),
            col("Farm_Location")
        )
        .dropDuplicates()
    )

    # ---- Dimension: Date (SURROGATE KEY) ----
    window_spec = Window.orderBy("Sale_Date")

    dim_date = (
        df.select(
            col("Sale_Date").cast("timestamp"),
            col("Sale_Year"),
            col("Sale_Quarter"),
            col("Sale_Quarter_Label"),
            col("Sale_Month")
        )
        .dropDuplicates()
        .withColumn("Date_ID", dense_rank().over(window_spec))
    )

    # ============================
    # 7. FACT TABLE
    # ============================
    fact_sales_inventory = (
        df.join(
            dim_date.select("Sale_Date", "Date_ID"),
            on="Sale_Date",
            how="left"
        )
        .select(
            col("Transaction_ID"),
            col("Product_ID"),
            col("Date_ID"),
            col("Units_Shipped"),
            col("Units_Sold"),
            col("Units_On_Hand"),
            col("Price_Per_Kg"),
            col("Revenue"),
            col("Remaining_Inventory_Value"),
            col("Inventory_Sales_Diff")
        )
    )

    return dim_product, dim_date, fact_sales_inventory


# ============================
# STANDALONE RUN (FIXED)
# ============================
if __name__ == "__main__":
    spark = SparkSession.builder.appName("TransformETL").getOrCreate()

    df_raw = spark.read.parquet("/opt/airflow/data/extracted")
    dim_product, dim_date, fact_sales_inventory = transform(df_raw)

    dim_product.write.mode("overwrite").parquet("/opt/airflow/data/dim_product")
    dim_date.write.mode("overwrite").parquet("/opt/airflow/data/dim_date")
    fact_sales_inventory.write.mode("overwrite").parquet(
        "/opt/airflow/data/fact_sales_inventory"
    )

    spark.stop()
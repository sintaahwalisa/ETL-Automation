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
from pymongo import MongoClient


# ============================
# MongoDB Configuration
# ============================
mongo_uri="mongodb+srv://cupcakes:losHfNZhYd7auUeh@cluster0.qj1mmdj.mongodb.net/",
database_name="cupcakes",
collection_name="Cluster0",


def load_collection(df, collection_name, database_name, replace=True):
    """
    Load Spark DataFrame into MongoDB collection
    """
    # Convert Spark → Pandas
    pandas_df = df.toPandas()

    # Convert Pandas → dict
    records = pandas_df.to_dict(orient="records")

    if not records:
        print(f"[INFO] No data to load for {collection_name}")
        return

    client = MongoClient(mongo_uri)
    db = client["cupcakes"]
    collection = db[collection_name]

    if replace:
        collection.delete_many({})  # FULL LOAD (overwrite)

    collection.insert_many(records)
    client.close()

    print(f"[SUCCESS] Loaded {len(records)} records into {collection_name}")


def main():
    spark = SparkSession.builder.appName("LoadToMongoDB").getOrCreate()

    # ============================
    # Read Parquet Outputs
    # ============================
    dim_product = spark.read.parquet("/opt/airflow/data/dim_product")
    dim_date = spark.read.parquet("/opt/airflow/data/dim_date")
    fact_sales_inventory = spark.read.parquet(
        "/opt/airflow/data/fact_sales_inventory"
    )

    # ============================
    # Load to MongoDB
    # ============================
    load_collection(dim_product, "dim_product", "cupcakes", replace=True)
    load_collection(dim_date, "dim_date", "cupcakes", replace=True)
    load_collection(fact_sales_inventory, "fact_sales_inventory", "cupcakes", replace=True)

    spark.stop()


if __name__ == "__main__":
    main()
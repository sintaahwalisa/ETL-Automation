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


def load_data(file_path: str):
    """
    Load data from CSV file using PySpark
    :param file_path: path to raw CSV file
    :return: Spark DataFrame
    """
    spark = SparkSession.builder \
        .appName("ETL-Extract") \
        .getOrCreate()

    df = spark.read.csv(
        file_path,
        header=True,
        inferSchema=True
    )

    return df


def main():
    print("===== EXTRACT PROCESS STARTED =====")

    input_path = "/opt/airflow/data/P2M3_sinta-ahwalisa_raw.csv"
    output_path = "/opt/airflow/data/extracted"

    df = load_data(input_path)

    print("Data successfully extracted")
    print(f"Total rows    : {df.count()}")
    print(f"Total columns : {len(df.columns)}")

    # ✅ WRITE extracted data (Spark-native)
    df.write.mode("overwrite").parquet(output_path)

    print(f"Extracted data written to {output_path}")
    print("===== EXTRACT PROCESS FINISHED =====")


if __name__ == "__main__":
    main()
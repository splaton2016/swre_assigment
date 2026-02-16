
import os
import sys
import requests
import json
import urllib.error
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, DateType, DecimalType, IntegerType
from pyspark.sql.functions import col, lit, regexp_extract, date_format, to_date, udf, when
from decimal import Decimal
from pyspark.sql.functions import schema_of_csv

sys.path = [p for p in sys.path if "C:\\Spark\\spark-3.5.5-bin-hadoop3" not in p]

# Make sure Spark uses the Python from your venv
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Prevent system Spark paths from being used
os.environ.pop("SPARK_HOME", None)
os.environ.pop("PYTHONPATH", None)

print("Python used by Spark:", sys.executable)


# output_path: str = "output"
output_path = os.path.abspath("output")
claims_path: str = "data/claims.csv"
contract_path: str = "data/contracts.csv"

spark: SparkSession = SparkSession \
    .builder\
    .appName("SwissRe_Exercise")\
    .getOrCreate()


def get_claims_schema() -> StructType:
    claims_schema: StructType = StructType([
        StructField("source_system", StringType(), False),
        StructField("claim_id", IntegerType(), False),
        StructField("contract_source_system", StringType(), False),
        StructField("contract_id", StringType(), False),
        StructField("claim_type", StringType(), False),
        StructField("date_of_loss", DateType(), False),
        StructField("amount", DecimalType(16, 5), True),
        StructField("creation_date", DateType(), True)])
    return claims_schema


def get_contract_schema() -> StructType:
    contract_schema: StructType = StructType([
        StructField("source_system", StringType(), False),
        StructField("contract_id", IntegerType(), False),
        StructField("contract_type", StringType(), False),
        StructField("insured_period_from", DateType(), False),
        StructField("insured_period_to", DateType(), False),
        StructField("creation_date", DateType(), False)])
    return contract_schema


def read_bronze_claims_data(claims_path) -> DataFrame:
    df = spark.read\
        .option("header", True)\
        .option("inferSchema", False)\
        .option("delimiter", ",")\
        .csv(path=claims_path)

    for colName in ["SOURCE_SYSTEM", "CLAIM_ID", "CONTRACT_SOURCE_SYSTEM", "CONTRAT_ID"]:
        if df.filter(F.col(colName).isNull()).count() > 0:
            raise ValueError(f"Field {colName} in claims cannot be Empty")

    validate_claim_ids(df)
    validate_negative_amounts(df)
    validate_claims_with_empty_claim_ids(df)
    validate_loss_dates(df)

    invalid_creation_date_count = df.filter(
        df.CREATION_DATE.rlike(r"^\d{4}-\d{2}-\d{2}$")).count()  # Efficient
    if invalid_creation_date_count > 0:
        raise ValueError(
            f"Found {invalid_creation_date_count} claims with invalid claim_date format.  Data is invalid.")

    return df


def validate_loss_dates(df):
    invalid_date_of_loss_count = df.filter(
        df.DATE_OF_LOSS.rlike(r"^\d{4}-\d{2}-\d{2}$")).count()  # Efficient
    if invalid_date_of_loss_count > 0:
        raise ValueError(
            f"Found {invalid_date_of_loss_count} claims with invalid claim_date format.  Data is invalid.")


def validate_claims_with_empty_claim_ids(df):
    empty_claim_id_count = df.filter(
        col("CLAIM_ID") == "").count()  # Efficient
    if empty_claim_id_count > 0:
        raise ValueError(
            f"Found {empty_claim_id_count} claims with empty claim_id.  Data is invalid.")


def validate_claim_ids(df):
    # Check if CLAIM_ID contains at least one digit
    df_invalid = df.filter(~col("CLAIM_ID").rlike(r"\d"))
    if df_invalid.count() > 0:
        raise ValueError(f"Found {df_invalid.count()} claims not containing numeric characters. Data is invalid."
                         )


def validate_negative_amounts(df):
    # Check if AMOUNT is a negative number
    df_invalid = df.filter(col("AMOUNT").cast("double") < 0)
    if df_invalid.count() > 0:
        raise ValueError(f"Found {df_invalid.count()} claims with negative amounts. Data is invalid."
                         )


def read_bronze_contract_data(contract_path) -> DataFrame:
    df = spark.read\
        .option("header", True)\
        .option("inferSchema", False)\
        .csv(path=contract_path)

    for colName in ["SOURCE_SYSTEM", "CONTRACT_ID"]:
        if df.filter(F.col(colName).isNull()).count() > 0:
            raise ValueError(f"Field {colName} in contracts cannot be Empty")

    return df


def get_silver_claims_data(df: DataFrame) -> DataFrame:

    # first lower case the column names
    df_columns = df.columns
    lower_case_columns = [col_name.lower() for col_name in df_columns]
    df = df.toDF(*lower_case_columns)

    # take care of naming inconsistencies
    df = df.withColumnRenamed("contrat_id", "contract_id")

    df_final = df.select(
        col("source_system"),
        col("claim_id"),
        col("contract_source_system"),
        col("contract_id").cast(IntegerType()),
        col("claim_type"),
        F.trim(F.to_date(col("date_of_loss").cast("string"),
               "dd.MM.yyyy")).alias("date_of_loss"),
        col("amount").cast(DecimalType(16, 5)).alias("amount"),
        col("creation_date")
    )

    df_final = df_final.withColumn("creation_date", F.to_timestamp(
        F.col("creation_date"), "dd.MM.yyyy HH:mm"))
    return df_final


def get_silver_contract_data(df: DataFrame) -> DataFrame:
    # first lower case the column names
    df_columns = df.columns
    lower_case_columns = [col_name.lower() for col_name in df_columns]
    df = df.toDF(*lower_case_columns)

    # take care of naming inconsistencies
    df = df.withColumnRenamed("insudred_period_to", "insured_period_to")

    df_final = df.select(
        col("source_system"),
        col("contract_id").cast(IntegerType()),
        col("contract_type"),
        F.trim(F.to_date(col("insured_period_from").cast("string"),
               "dd.MM.yyyy")).alias("insured_period_from"),
        F.trim(F.to_date(col("insured_period_to").cast("string"),
               "dd.MM.yyyy")).alias("insured_period_to"),
        F.to_timestamp(col("creation_date"),
                       "dd.MM.yyyy HH:mm").alias("creation_date")
    )
    return df_final


def lookup_hash(claim_id):
    if claim_id is None:
        return None
    try:
        url = f"https://api.hashify.net/hash/md4/hex?value={claim_id}"
        response = requests.get(url, timeout=5)
        if response.status_code == 200:
            return response.json().get("Digest")
        return None
    except Exception:
        return None


# Register as Spark UDF
lookup_hash_udf = udf(lookup_hash, StringType())


df_claims = get_silver_claims_data(
    read_bronze_claims_data(claims_path=claims_path))
df_contracts = get_silver_contract_data(
    read_bronze_contract_data(contract_path=contract_path))


def get_transformations(claims: DataFrame, contracts: DataFrame) -> DataFrame:
    print("Setting Transformations")
    df_claims = claims
    df_contracts = contracts

    df_enriched = df_claims.join(df_contracts, on=["contract_id"], how="inner")\
        .select(
            df_claims.contract_source_system.alias("CONTRACT_SOURCE_SYSTEM"),
            df_contracts.contract_id.alias("contract_id"),
            df_claims.claim_id.alias("claim_id"),
            df_claims.claim_type.alias("claim_type"),
            df_claims.amount.alias("CONFORMED_VALUE"),
            df_claims.date_of_loss.alias("BUSINESS_DATE"),
            df_claims.creation_date.alias("CREATION_DATE")
    )

    df_enriched = df_enriched\
        .withColumn("CONTRACT_SOURCE_SYSTEM", lit("Europe 3"))\
        .withColumn("SOURCE_SYSTEM_ID", F.regexp_replace(F.col("claim_id"), r"[^0-9]", "").cast(IntegerType()))\
        .withColumn("TRANSACTION_TYPE",
                    when(col("claim_type") == 2, "Corporate")
                    .when(col("claim_type") == 1, "Private")
                    .when(col("claim_type").isNull(), "Unknown"))\
        .withColumn("TRANSACTION_DIRECTION",
                    when(col("claim_id").contains("CL"), "COINSURANCE")
                    .when(col("claim_id").contains("RX"), "REINSURANCE")
                    .otherwise("UNKNOWN"))\
        .withColumn("NSE_ID", lookup_hash_udf(col("claim_id")))

    df_enriched = df_enriched\
        .withColumn("claim_id", F.regexp_replace(F.col("claim_id"), r"[^0-9]", "").cast(IntegerType()))

    df_final = df_enriched.select(
        col("CONTRACT_SOURCE_SYSTEM"),
        col("contract_id").alias("CONTRACT_SOURCE_SYSTEM_ID"),
        col("claim_id").alias("SOURCE_SYSTEM_ID"),
        col("TRANSACTION_TYPE"),
        col("TRANSACTION_DIRECTION"),
        col("CONFORMED_VALUE"),
        col("BUSINESS_DATE"),
        col("CREATION_DATE"),
        col("NSE_ID"))

    return df_final


def save_transformations(transform_df: DataFrame):
    os.makedirs("output", exist_ok=True)
    pdf = transform_df.toPandas()
    pdf.to_json("output/transaction.json", orient="records",
                indent=2, date_format="iso")
    # transform_df.coalesce(1).write.mode("overwrite").format(
    #     "json").option("compression", "none").save("output")


def main(claims_path, contract_path, output_path):
    spark: SparkSession = SparkSession\
        .builder\
        .appName("AssigmentPysparkApp")\
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    df_claims = get_silver_claims_data(
        read_bronze_claims_data(claims_path=claims_path))
    df_contracts = get_silver_contract_data(
        read_bronze_contract_data(contract_path=contract_path))
    transforms_df = get_transformations(
        claims=df_claims, contracts=df_contracts)
    save_transformations(transforms_df, output_path)


if __name__ == "__main__":
    main(claims_path, contract_path, output_path)

import json
import os
import shutil
import tempfile
from decimal import Decimal
from io import BytesIO
from unittest.mock import patch, MagicMock
from pyspark.sql.functions import col, lit, regexp_extract, date_format, to_date, udf
import urllib.request
import urllib.parse
import urllib.error
from http import HTTPStatus
import ssl
import requests
import pytest
import pytest_mock
from pyspark.sql import Column
from pyspark.sql.types import StringType, LongType, DateType, TimestampType, DecimalType, StructType, \
    StructField, IntegerType, FloatType
from datetime import timedelta, date, datetime
from swissRe_exercise_main import read_bronze_claims_data, get_silver_claims_data, read_bronze_contract_data, \
    get_silver_contract_data, lookup_hash, get_transformations, main, validate_claim_ids, validate_negative_amounts, \
    validate_claims_with_empty_claim_ids, validate_loss_dates
from pyspark.sql import DataFrame, SparkSession

import sys
print("Running test with Python:", sys.executable)


@pytest.fixture(scope="module")
def spark():
    """
    Pytest fixture to create a SparkSession for the test module.
    """
    spark_sess = SparkSession.builder \
        .appName("Test Spark Session") \
        .getOrCreate()
    yield spark_sess
    spark_sess.stop()


@pytest.fixture(scope="module")
def claims_data():
    data = [
        ("Claim_SR_Eu4", "CL_101", "Contarct_SR_Eu4", "97563756",
         "2", "2022-02-15", Decimal("1500.75"), "2023-01-15"),
        ("Claim_SR_Eu4", "CL_101", "Contarct_SR_Eu4", "97563756",
         "2", "2022-02-15", Decimal("1500.75"), "2023-01-15"),
        ("Claim_SR_Eu4", "CL_101", "Contarct_SR_Eu4", "97563756",
         "2", "2022-02-15", Decimal("1500.75"), "2023-01-15"),
        ("Claim_SR_Eu4", "CL_101", "Contarct_SR_Eu4", "97563756",
         "2", "2022-02-15", Decimal("1500.75"), "2023-01-15"),
        ("Claim_SR_Eu4", "CL_101", "Contarct_SR_Eu4", "97563756",
         "2", "2022-02-15", Decimal("1500.75"), "2023-01-15"),
        ("Claim_SR_Eu4", "CL_101", "Contarct_SR_Eu4", "97563756",
         "2", "2022-02-15", Decimal("1500.75"), "2023-01-15")
    ]
    return data


def test_read_claims_data():
    test_claims_path = "test_data/test_claims_data.csv"

    df = read_bronze_claims_data(test_claims_path)

    assert df.count() == 4

    assert df.schema["CLAIM_ID"].dataType == StringType()
    assert df.schema["CONTRACT_SOURCE_SYSTEM"].dataType == StringType()
    assert df.schema["CLAIM_TYPE"].dataType == StringType()
    assert df.schema["AMOUNT"].dataType == DecimalType(16, 5)
    assert df.schema["DATE_OF_LOSS"].dataType == StringType()

    # SOURCE_SYSTEM,CLAIM_ID,CONTRACT_SOURCE_SYSTEM,CONTRAT_ID,CLAIM_TYPE,DATE_OF_LOSS,AMOUNT,CREATION_DATE

    row = df.collect()[0]
    assert row["CLAIM_ID"] == "CL_68545123"
    assert row["CONTRACT_SOURCE_SYSTEM"] == "Contract_SR_Europa_3"
    assert row["CLAIM_TYPE"] == "2"
    assert row["AMOUNT"] == 523.21
    assert row["DATE_OF_LOSS"] == "14.02.2021"
    assert df.filter(df["CLAIM_ID"] == "CL_68545123").count() == 1


def test_claims_data_with_null_values():
    test_claims_path = "test_data/test_claims_data_with_nulls.csv"
    df = read_bronze_claims_data(test_claims_path)

    assert df.count() == 3
    with pytest.raises(ValueError):
        rows = df.collect()
    assert rows[1].get("AMOUNT") is None
    assert rows[2].get("DATE_OF_LOSS") is None
    assert rows[2].get("CLAIM_TYPE") is None


def test_claims_with_negative_amount(spark):
    test_claims_path = "test_data/test_claims_data_with_amount_violation.csv"
    df = read_bronze_claims_data(test_claims_path)
    assert df.count() == 2
    with pytest.raises(ValueError):
        df.collect()


def test_claims_with_empty_claim_id(spark):
    test_claims_path = "test_data/test_claims_data_invalid_claim_id.csv"
    df = read_bronze_claims_data(test_claims_path)
    assert df.count() == 3
    with pytest.raises(ValueError):
        validate_claims_with_empty_claim_ids(df)


def test_claims_with_invalid_claimId():
    test_claims_path = "test_data/test_claims_data_invalid_claim_id_format.csv"
    df = read_bronze_claims_data(test_claims_path)
    # Check that the DataFrame has 3 rows for this test
    assert df.count() == 3
    # Check that validation raises ValueError
    with pytest.raises(ValueError):
        validate_claim_ids(df)


def test_negative_amount_check():
    test_path = "test_data/test_claims_data_with_amount_violation.csv"
    df = read_bronze_claims_data(test_path)
    # Expect ValueError for negative amounts
    with pytest.raises(ValueError):
        validate_negative_amounts(df)


def test_valid_loss_dates():
    test_path = "test_data/test_claims_data_invalid_dates.csv"
    df = read_bronze_claims_data(test_path)
    # Should not raise an error for valid dates
    with pytest.raises(ValueError):
        validate_loss_dates(df)

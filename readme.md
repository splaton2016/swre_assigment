
Ideally, in a production environment I should have used concrete schemas for my two source dataframes as follows:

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

Having these two schemas I should force/adapt the schemas of the two source data sources into those in the case of 
receiving data on a steady pace for these two dataframes.
But then I thought of applying the bronze-silver for the current test where bronze contain the raw data and silver contain 
the transformation, enriching, renaming and adding new columns..

Regarding testing I covered claims mostly just to show that checking on dates, amounts and Null claimids works fine.
In real-production situation I would have covered every little scenario where I should also add mocking, through pytest-mock plugin, to test code behaviour under different conditions, as well as the function that makes the API call.

The instructions say to save the end result in JSON format. In a Production Azure environment I would save it as Parquet file 
to take advantage of the smaller storage size, read performance, query speed, self-describing metadata and compression capabilities.
Even better as a format is Delta Tables, the default for Databricks where we could take advantage of time travel and transaction log.

Finally I had some issues regarding my local virtual environment \\venv311\\Scripts\\python.exe vs. VS Code PySpark config overriding it 
but on Azure Databricks environment I would not have all these issues regarding manual venv config, Windows/Hadoop issues, Spark Python vs. system, just to menbtion a few.  





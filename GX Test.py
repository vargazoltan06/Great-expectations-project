# Databricks notebook source
# MAGIC %md
# MAGIC ## Install required libraries

# COMMAND ----------

# MAGIC %pip install great-expectations
# MAGIC %pip install great_expectations[spark]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Sample File

# COMMAND ----------

gas_prices_file_path = "dbfs:/FileStore/tables/ttf_gas_price.csv"
gas_prices_df = spark.read.csv(gas_prices_file_path, header = True, inferSchema = True)
display(gas_prices_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Set up GX Data Context

# COMMAND ----------

import great_expectations as gx

## Print Great Expectations Version
print("Great Expectations Version: ", gx.__version__)

## Create a Data Context for testing
context = gx.get_context()
print("Data Context Type: ", type(context).__name__)

## Add Gas Price DataFrame to GX Data Context
gas_price_data_source = "gas_price_data_source"
data_source = context.data_sources.add_spark(name = gas_price_data_source)

## Add Gas Price DataFrame to GX Data Asset
gas_price_data_asset_name = "gas_price_data_asset"
data_asset = data_source.add_dataframe_asset(name=gas_price_data_asset_name)

## Add Gas Price DataFrame to GX Batch Definition
batch_definition_name = "gas_price_batch_definition"
batch_definition = data_asset.add_batch_definition_whole_dataframe(batch_definition_name)

## Set up batch definition
batch_definition = (
    context.data_sources.get(gas_price_data_source)
    .get_asset(gas_price_data_asset_name)
    .get_batch_definition(batch_definition_name)
)

## Set up the dataframe as a batch parameter
batch_parameters = {"dataframe": gas_prices_df}

batch = batch_definition.get_batch(batch_parameters=batch_parameters)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load the expectation suite.

# COMMAND ----------

import json
import great_expectations as gx
from great_expectations import ExpectationSuite

## Load JSON file.
expectations_path = "dbfs:/FileStore/expectationSuiteSample.json"
expectations_data = json.loads(dbutils.fs.head(expectations_path))

## Create expectation suite and add expectations from JSON to it.
new_suite = ExpectationSuite(name="expectation_suite", expectations=expectations_data["expectations"])

## Add expectation suite to the data context.
suite = context.suites.add(new_suite)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the validation

# COMMAND ----------

## Set up the validation definition
definition_name = "validation_name"
validation_definition = gx.ValidationDefinition(
    data=batch_definition, suite=new_suite, name=definition_name
)

## Run the test
validation_results = validation_definition.run(batch_parameters=batch_parameters)
print(validation_results)




# COMMAND ----------

# MAGIC %md
# MAGIC ## Delete file from DBFS

# COMMAND ----------

dbutils.fs.rm("/FileStore/expectationSuiteSample.json")

# ============================================================
# BANKING LAKEHOUSE - BRONZE TO SILVER
# AWS Glue 5.x / PySpark / Apache Iceberg
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F    #This imports Spark's built-in functions and gives them the short name F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DecimalType,
    DateType,
    TimestampType,
    BooleanType
)
from pyspark.sql.window import Window

import boto3
import hashlib
import json
import sys
import traceback
from datetime import datetime, timezone


# ============================================================
# 1. SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("BankingBronzeToSilverTesting")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")  #This keeps your logs clean and makes it much easier to find actual problems when your Iceberg pipeline runs.


# ============================================================
# 2. CONFIGURATION
# ============================================================

BRONZE_ROOT = "s3://bankinglakehousebucket/Bronze/test_banking_data/"
SILVER_ROOT = "s3://bankinglakehousebucket/Silver/test/"
QUARANTINE_ROOT = "s3://bankinglakehousebucket/Quarantine/test/"

# CloudWatch: detailed logs, errors, and debugging
#
# control.pipeline_run: run-level operational summary
# DynamoDB suits these small audit records and supports key-based lookups.
#
# control.processed_batches: file/batch-level processing state


CONTROL_TABLE = "processed_batches_test"   # to identify whether i processed this bronze file?(related to idempotency)
PIPELINE_TABLE = "pipeline_run_test"        # tells the info abt glue job whether glue is success /not

DATABASE = "silver_test"

PIPELINE_RUN_ID = datetime.now(timezone.utc).strftime(
    "%Y%m%d%H%M%S%f"
)

PROCESSED_AT = datetime.now(timezone.utc)


# ============================================================
# 3. AWS CLIENTS
# ============================================================

s3 = boto3.client("s3")                   #client-"Give me an S3 interface so I can ask S3 to perform operations."
dynamodb = boto3.resource("dynamodb")     #resource-"Give me access to DynamoDB resources."

processed_table = dynamodb.Table(CONTROL_TABLE)
pipeline_table = dynamodb.Table(PIPELINE_TABLE)


# ============================================================
# 4. TABLE CONFIGURATION(static metadata)- Instead of writing 10 different pipelines, we write one generic pipeline and give it table-specific configuration.
# ============================================================

TABLE_CONFIG = {

    "account_master": {
        "key": "account_id",
        "cdc": True,
        "allow_new_columns":True,
        "partition": None,

        "schema": StructType([
            StructField("account_id", IntegerType(), True),
            StructField("customer_id", IntegerType(), True),
            StructField("account_number", StringType(), True),
            StructField("account_type", StringType(), True),
            StructField("opened_date", DateType(), True),
            StructField("status", StringType(), True),
            StructField("current_balance", DecimalType(18, 2), True),
            StructField("branch_id", IntegerType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
    },

    "branch_master": {
        "key": "branch_id",
        "cdc": False,
        "partition": None,

        "schema": StructType([
            StructField("branch_id", IntegerType(), True),
            StructField("branch_name", StringType(), True),
            StructField("address", StringType(), True),
            StructField("city", StringType(), True),
            StructField("state", StringType(), True),
            StructField("country", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
    },

    "channel_master": {
        "key": "channel_code",
        "cdc": False,
        "partition": None,

        "schema": StructType([
            StructField("channel_code", IntegerType(), True),
            StructField("channel_name", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
    },

    "customer_master": {
        "key": "customer_id",
        "cdc": True,
        "partition": None,

        "schema": StructType([
            StructField("customer_id", IntegerType(), True),
            StructField("first_name", StringType(), True),
            StructField("last_name", StringType(), True),
            StructField("dob", DateType(), True),
            StructField("email", StringType(), True),
            StructField("phone", StringType(), True),
            StructField("address_line1", StringType(), True),
            StructField("address_line2", StringType(), True),
            StructField("city", StringType(), True),
            StructField("state", StringType(), True),
            StructField("postal_code", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
    },

    "investment_master": {
        "key": "investment_id",
        "cdc": True,
        "partition": None,

        "schema": StructType([
            StructField("investment_id", IntegerType(), True),
            StructField("customer_id", IntegerType(), True),
            StructField("investment_type", StringType(), True),
            StructField("start_date", DateType(), True),
            StructField("amount_invested", DecimalType(18, 2), True),
            StructField("current_value", DecimalType(18, 2), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
    },

    "investment_transaction_log": {
        "key": "inv_txn_id",
        "cdc": False,
        "partition": "txn_timestamp",

        "schema": StructType([
            StructField("inv_txn_id", LongType(), True),
            StructField("investment_id", IntegerType(), True),
            StructField("txn_timestamp", TimestampType(), True),
            StructField("txn_type", StringType(), True),
            StructField("txn_amount", DecimalType(18, 2), True),
            StructField("units", DecimalType(18, 2), True),
            StructField("price_per_unit", DecimalType(18, 2), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
    },

    "loan_master": {
        "key": "loan_id",
        "cdc": True,
        "partition": None,

        "schema": StructType([
            StructField("loan_id", IntegerType(), True),
            StructField("customer_id", IntegerType(), True),
            StructField("loan_type", StringType(), True),
            StructField("principal_amount", DecimalType(18, 2), True),
            StructField("interest_rate", DecimalType(5, 2), True),
            StructField("start_date", DateType(), True),
            StructField("end_date", DateType(), True),
            StructField("status", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
    },

    "loan_payment_log": {
        "key": "payment_id",
        "cdc": False,
        "partition": "payment_timestamp",

        "schema": StructType([
            StructField("payment_id", LongType(), True),
            StructField("loan_id", IntegerType(), True),
            StructField("payment_timestamp", TimestampType(), True),
            StructField("payment_amount", DecimalType(18, 2), True),
            StructField("payment_status", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
    },

    "transaction_log": {
        "key": "txn_id",
        "cdc": True,    # transaction_log = True becoz of Transaction statuses can change after creation.
        "partition": "txn_timestamp",

        "schema": StructType([
            StructField("txn_id", LongType(), True),
            StructField("account_id", IntegerType(), True),
            StructField("txn_timestamp", TimestampType(), True),
            StructField("txn_amount", DecimalType(18, 2), True),
            StructField("txn_type_code", IntegerType(), True),
            StructField("channel_code", IntegerType(), True),
            StructField("currency_code", StringType(), True),
            StructField("status", StringType(), True),
            StructField("reference_number", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
    },

    "txn_type_master": {
        "key": "txn_type_code",
        "cdc": False,
        "partition": None,

        "schema": StructType([
            StructField("txn_type_code", IntegerType(), True),
            StructField("txn_type_description", StringType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("updated_at", TimestampType(), True)
        ])
    }
}

# ============================================================
# TABLE LOAD ORDER
# Parent tables load before dependent tables for FK validation
# ============================================================

TABLE_LOAD_ORDER = {
    "customer_master": 1,
    "branch_master": 2,
    "channel_master": 3,
    "txn_type_master": 4,
    "account_master": 5,
    "investment_master": 6,
    "loan_master": 7,
    "investment_transaction_log": 8,
    "loan_payment_log": 9,
    "transaction_log": 10
}

# ============================================================
# CURRENT ICEBERG BUSINESS SCHEMA
# Exclude technical audit columns from the target schema.
# ============================================================

AUDIT_COLUMNS = {
    "_source_operation",
    "_source_updated_at",
    "_source_table",
    "_source_primary_key",
    "_source_file",
    "_ingestion_timestamp",
    "_processed_timestamp",
    "_pipeline_run_id",
    "_is_deleted",
    "_deleted_at"
}


def get_current_business_schema(
    table_name
):

    full_table_name = (
        f"glue_catalog."
        f"{DATABASE}."
        f"{table_name}"
    )

    # Read the latest persisted schema from Iceberg.
    target_schema = spark.table(
        full_table_name
    ).schema

    # Remove technical audit fields.
    # Keep only the business fields.
    business_fields = [
        field
        for field in target_schema.fields
        if field.name not in AUDIT_COLUMNS
    ]

    return StructType(
        business_fields
    )

# ============================================================
# 5. PIPELINE AUDIT - START--Write pipeline execution status to DynamoDB.
# ============================================================

def record_pipeline_status(status, message=""):

    item = {
        "pipeline_run_id": PIPELINE_RUN_ID,
        "pipeline_name": "banking_bronze_to_silver",
        "status": status,
        "message": message,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

    pipeline_table.put_item(Item=item)


# ============================================================
# 6. FILE CHECKSUM / FILE ID Instead of storing a huge S3 path as the key, we get a deterministic identifier.we will get something like a9f4s3 that become batch id
# ============================================================ 

def generate_file_id(file_path):

    return hashlib.sha256(      # SHA256 generate  64-character hexadecimal 
        file_path.encode("utf-8")
    ).hexdigest()


# ============================================================
# 7. CHECK WHETHER FILE WAS ALREADY PROCESSED
# ============================================================

def is_file_processed(file_id):

    response = processed_table.get_item(
        Key={"batch_id": file_id}
    )

    return "Item" in response


# ============================================================
# 8. MARK FILE AS SUCCESSFULLY PROCESSED(update your DynamoDB control record only after the Silver Iceberg write has completed successfully.)
# ============================================================

def mark_file_success(
    file_id,
    table_name,
    file_path,
    record_count,
    status
):

    processed_table.put_item(
        Item={
            "batch_id": file_id,
            "table_name": table_name,
            "file_path": file_path,
            "status": status,
            "record_count": record_count,
            "pipeline_run_id": PIPELINE_RUN_ID,
            "processed_at": datetime.now(timezone.utc).isoformat()
        }
    )


# ============================================================
# 9. DISCOVER BRONZE FILES
# ============================================================

def discover_files():

    bucket = "bankinglakehousebucket"
    prefix = "Bronze/test_banking_data/"

    files = []

    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix
    ):

        for obj in page.get("Contents", []):

            key = obj["Key"]

            if key.endswith(".csv") or key.endswith(".json"):

                files.append(
                    f"s3://{bucket}/{key}"
                )

    return files


# ============================================================
# 10. EXTRACT TABLE NAME FROM PATH
# ============================================================

def get_table_name(file_path):

    path = file_path.rstrip("/")

    parts = path.split("/")

    # Bronze/banking_data/<table>/<file>
    return parts[-2]


def get_file_sort_order(file_path):

    table_name = get_table_name(file_path)

    # Process snapshot CSV before CDC JSON.
    if file_path.lower().endswith(".csv"):
        file_type_order = 0
    else:
        file_type_order = 1

    # Process parent tables before dependent tables.
    table_order = TABLE_LOAD_ORDER.get(
        table_name,
        999
    )

    return (
        file_type_order,
        table_order,
        file_path
    )

# ============================================================
# 11. QUARANTINE INVALID RECORDS
# ============================================================

def quarantine_records(
    df,
    table_name,
    reason,
    source_file
):

    if df.limit(1).count() == 0:
        return

    quarantine_path = (
        f"{QUARANTINE_ROOT}"
        f"{table_name}/"
        f"pipeline_run_id={PIPELINE_RUN_ID}/"
    )

    output_df = (
        df
        .withColumn("_quarantine_reason", F.lit(reason))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn(
            "_quarantined_at",
            F.current_timestamp()
        )
        .withColumn(
            "_pipeline_run_id",
            F.lit(PIPELINE_RUN_ID)
        )
    )

    output_df.write.mode("append").json(
        quarantine_path
    )


# ============================================================
# 12. ADD AUDIT COLUMNS
# ============================================================

def add_audit_columns(df, source_file):

    return (
        df
        .withColumn(
            "_source_file",
            F.lit(source_file)
        )
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_processed_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_pipeline_run_id",
            F.lit(PIPELINE_RUN_ID)
        )
    )


# ============================================================
# 14. BASIC DATA QUALITY
# ============================================================

def quarantine_bad_rows(
    df,
    table_name,
    source_file,
    reason,
    condition
):

    invalid_df = df.filter(condition)

    if invalid_df.limit(1).count() == 0:
        return df

    quarantine_records(
        invalid_df,
        table_name,
        reason,
        source_file
    )

    return df.filter(~condition)

# common pk_cks dq( Take each file at t time and partition happen for same file then process it and give end df of that file)
# Spark never mixes multiple files unless YOU union them.
#Common null-PK check

#Existing field is supplied but fails target parsing
def remove_datatype_mismatches(
    df,
    schema,
    table_name,
    key_column,
    source_file
):

    for field in schema.fields:

        column_name = field.name

        # Primary key comes from primary_key,
        # not from after.
        if column_name == key_column:
            continue

        raw_value = F.get_json_object(
            F.col("_after_json"),       # to json values
            f"$.{column_name}"
        )

        parsed_value = F.col(
            f"_after.{column_name}"    #json to struct value with schema fix
        )

        invalid_condition = (
            raw_value.isNotNull()
            & parsed_value.isNull()
        )

        df = quarantine_bad_rows(
            df,
            table_name,
            source_file,
            (
                f"DATATYPE_PARSE_ERROR:"
                f"{column_name}:"
                f"{field.dataType.simpleString()}"
            ),
            invalid_condition
        )

    return df

def remove_null_primary_keys(
    df,
    table_name,
    key_column,
    source_file
):

    invalid_df = df.filter(
        F.col(key_column).isNull()
    )

    if invalid_df.limit(1).count() > 0:

        quarantine_records(
            invalid_df,
            table_name,
            f"NULL_PRIMARY_KEY:{key_column}",
            source_file
        )

        df = df.filter(
            F.col(key_column).isNotNull()
        )

    return df

#Snapshot duplicate check

def remove_duplicate_snapshot_keys(
    df,
    table_name,
    key_column,
    source_file
):

    duplicate_keys = (
        df
        .groupBy(key_column)
        .count()
        .filter(F.col("count") > 1)
        .select(key_column)
    )

    if duplicate_keys.limit(1).count() > 0:
# Quarantining both avoids silently choosing incorrect data.(rows with same key column)
        invalid_df = df.join(
            duplicate_keys,
            on=key_column,
            how="inner"
        )

        quarantine_records(
            invalid_df,
            table_name,
            f"DUPLICATE_PRIMARY_KEY:{key_column}",
            source_file
        )

        df = df.join(
            duplicate_keys,
            on=key_column,
            how="left_anti"
        )

    return df

#----------------------------------------------------------
# ^ Final df without null and dup pk is produced (no action triggered)
#------------------------------------------------------------


# Required non-key columns: the ones that must be populated for the table to be usable
REQUIRED_COLUMNS = {
    "account_master": [
        "account_id",
        "customer_id",
        "account_number",
        "account_type",
        "opened_date",
        "status",
        "current_balance",
        "branch_id"
    ],
    "branch_master": [
        "branch_id",
        "branch_name",
        "city",
        "state",
        "country"
    ],
    "channel_master": [
        "channel_code",
        "channel_name"
    ],
    "customer_master": [
        "customer_id",
        "first_name",
        "last_name",
        "dob",
        "email",
        "phone",
        "address_line1",
        "city",
        "state",
        "postal_code"
    ],
    "investment_master": [
        "investment_id",
        "customer_id",
        "investment_type",
        "start_date",
        "amount_invested",
        "current_value"
    ],
    "investment_transaction_log": [
        "inv_txn_id",
        "investment_id",
        "txn_timestamp",
        "txn_type",
        "txn_amount",
        "units",
        "price_per_unit"
    ],
    "loan_master": [
        "loan_id",
        "customer_id",
        "loan_type",
        "principal_amount",
        "interest_rate",
        "start_date",
        "end_date",
        "status"
    ],
    "loan_payment_log": [
        "payment_id",
        "loan_id",
        "payment_timestamp",
        "payment_amount",
        "payment_status"
    ],
    "transaction_log": [
        "txn_id",
        "account_id",
        "txn_timestamp",
        "txn_amount",
        "txn_type_code",
        "channel_code",
        "currency_code",
        "status",
        "reference_number"
    ],
    "txn_type_master": [
        "txn_type_code",
        "txn_type_description"
    ]
}


POSITIVE_COLUMNS = {     # (ensure value should be >0)
    "account_master": [],
    "branch_master": [],
    "channel_master": [],
    "customer_master": [],
    "investment_master": ["amount_invested", "current_value"],
    "investment_transaction_log": ["txn_amount", "units", "price_per_unit"],
    "loan_master": ["principal_amount", "interest_rate"],
    "loan_payment_log": ["payment_amount"],
    "transaction_log": ["txn_amount"],
    "txn_type_master": []
}

NON_NEGATIVE_COLUMNS = {     #(This ensure value can be >=0)
    "account_master": ["current_balance"],
    "branch_master": [],
    "channel_master": [],
    "customer_master": [],
    "investment_master": [],
    "investment_transaction_log": [],
    "loan_master": [],
    "loan_payment_log": [],
    "transaction_log": [],
    "txn_type_master": []
}


STATUS_ALLOWED_VALUES = {
    "account_master": {
        "status": ["ACTIVE", "INACTIVE", "CLOSED", "PENDING", "BLOCKED","DORMANT"]
    },
    "branch_master": {},
    "channel_master": {},
    "customer_master": {},
    "investment_master": {},
    "investment_transaction_log": {},
    "loan_master": {
        "status": ["ACTIVE", "PENDING", "CLOSED", "DEFAULT", "PAID_OFF"]
    },
    "loan_payment_log": {
        "payment_status": ["PAID", "MISSED", "LATE"]
    },
    "transaction_log": {
        "status": ["SUCCESS", "PENDING", "FAILED", "REVERSED", "CANCELLED"]
    },
    "txn_type_master": {}
}


def enforce_required_columns(df, table_name, source_file):

    required = REQUIRED_COLUMNS.get(table_name, [])

    for column in required:
        if column not in df.columns:
            continue

        condition = (
            F.col(column).isNull()
            | (
                F.trim(
                    F.col(column).cast("string")
                ) == ""
            )
        )

        df = quarantine_bad_rows(
            df,
            table_name,
            source_file,
            f"REQUIRED_FIELD:{column}",
            condition
        )

    return df


def enforce_positive_and_non_negative_columns(
    df,
    table_name,
    source_file,
    allow_null=False
):

    for column in POSITIVE_COLUMNS.get(
        table_name,
        []
    ):

        if column not in df.columns:
            continue

        if allow_null:
            condition = (
                F.col(column).isNotNull()
                & (F.col(column) <= 0)          #The column with not null and >0 it allow
            )
        else:                           # it wont allow
            condition = (
                F.col(column).isNull()
                | (F.col(column) <= 0)
            )

        df = quarantine_bad_rows(
            df,
            table_name,
            source_file,
            f"INVALID_POSITIVE_VALUE:{column}",
            condition
        )

    for column in NON_NEGATIVE_COLUMNS.get(
        table_name,
        []
    ):

        if column not in df.columns:
            continue

        if allow_null:
            condition = (
                F.col(column).isNotNull()
                & (F.col(column) < 0)
            )
        else:
            condition = (
                F.col(column).isNull()
                | (F.col(column) < 0)
            )

        df = quarantine_bad_rows(
            df,
            table_name,
            source_file,
            f"INVALID_NON_NEGATIVE_VALUE:{column}",
            condition
        )

    return df

def enforce_status_values(
    df,
    table_name,
    source_file,
    allow_null=False
):

    status_rules = STATUS_ALLOWED_VALUES.get(
        table_name,
        {}
    )

    for column, allowed_values in status_rules.items():

        if column not in df.columns:
            continue

        if allow_null:
            condition = (
                F.col(column).isNotNull()
                & ~F.upper(
                    F.col(column)
                ).isin(allowed_values)
            )
        else:
            condition = (
                F.col(column).isNull()
                | ~F.upper(
                    F.col(column)
                ).isin(allowed_values)
            )

        df = quarantine_bad_rows(
            df,
            table_name,
            source_file,
            f"INVALID_STATUS:{column}",
            condition
        )

    return df


def enforce_date_logic(df, table_name, source_file):

    if table_name == "loan_master":
        if "start_date" in df.columns and "end_date" in df.columns:
            condition = (
                F.col("start_date").isNotNull()
                & F.col("end_date").isNotNull()
                & (F.col("end_date") < F.col("start_date"))
            )
            df = quarantine_bad_rows(                                     
                df,
                table_name,
                source_file,
                "INVALID_DATE_RANGE:loan_dates",
                condition
            )

    if "opened_date" in df.columns:
        condition = (
            F.col("opened_date").isNotNull()
            & (F.col("opened_date") > F.current_date())
        )
        df = quarantine_bad_rows(
            df,
            table_name,
            source_file,
            "INVALID_DATE:opened_date_future",
            condition
        )

    if "dob" in df.columns:
        condition = (
            F.col("dob").isNotNull()
            & (F.col("dob") > F.current_date())
        )
        df = quarantine_bad_rows(
            df,
            table_name,
            source_file,
            "INVALID_DATE:dob_future",
            condition
        )

    if "txn_timestamp" in df.columns:
        condition = (
            F.col("txn_timestamp").isNotNull()
            & (F.col("txn_timestamp") > F.current_timestamp())
        )
        df = quarantine_bad_rows(
            df,
            table_name,
            source_file,
            "INVALID_DATE:txn_timestamp_future",
            condition
        )

    if "payment_timestamp" in df.columns:
        condition = (
            F.col("payment_timestamp").isNotNull()
            & (F.col("payment_timestamp") > F.current_timestamp())
        )
        df = quarantine_bad_rows(
            df,
            table_name,
            source_file,
            "INVALID_DATE:payment_timestamp_future",
            condition
        )

    return df


def enforce_referential_integrity(df, table_name, source_file):

    # Each rule is (source column, referenced table, referenced column).
    # account_master has separate customer and branch foreign keys.
    # This dictionary defines the relationships between child tables and parent tables.
    # Example: account_master.customer_id must exist in customer_master.customer_id.
    referential_rules = {
        "account_master": [
            ("customer_id", "customer_master", "customer_id"),
            ("branch_id", "branch_master", "branch_id")
        ],
        "investment_master": [
            ("customer_id", "customer_master", "customer_id")
        ],
        "loan_master": [
            ("customer_id", "customer_master", "customer_id")
        ],
        "transaction_log": [
            ("account_id", "account_master", "account_id"),
            ("channel_code", "channel_master", "channel_code"),
            ("txn_type_code", "txn_type_master", "txn_type_code")
        ],
        "investment_transaction_log": [
            ("investment_id", "investment_master", "investment_id")
        ],
        "loan_payment_log": [
            ("loan_id", "loan_master", "loan_id")
        ]
    }

    for source_column, ref_table, ref_column in referential_rules.get(table_name, []):
        if source_column not in df.columns:
            continue

        # Build the fully qualified parent-table name.
        full_ref_table = f"glue_catalog.{DATABASE}.{ref_table}"

        # Skip the relationship check if the parent table is not loaded yet.
        # Parent table exists -> Perform FK validation.
        # Parent table missing -> Stop clearly, fix the missing snapshot/file, and rerun.
        if not spark.catalog.tableExists(full_ref_table):
            raise RuntimeError(
                f"Required parent table does not exist: "
                f"{full_ref_table}. "
                f"Cannot validate "
                f"{table_name}.{source_column}"
            )

        # Read the distinct, non-null valid key values from the parent table.
        parent_keys = (
            spark.table(full_ref_table)
            .select(F.col(ref_column).alias("_parent_key"))
            .filter(F.col("_parent_key").isNotNull())
            .distinct()
        )

        # Identify source rows whose non-null foreign key has no parent match.
        non_null_df = df.filter(F.col(source_column).isNotNull())

        invalid_df = (
            non_null_df.alias("source")
            .join(
                parent_keys.alias("parent"),
                F.col(f"source.{source_column}") == F.col("parent._parent_key"),
                "left_anti"
            )
        )

        quarantine_records(
            invalid_df,
            table_name,
            f"FK_MISSING:{ref_table}:{source_column}",
            source_file
        )

        # Keep rows with matching foreign keys and rows with null foreign keys.
        valid_df = (
            non_null_df.alias("source")
            .join(
                parent_keys.alias("parent"),
                F.col(f"source.{source_column}") == F.col("parent._parent_key"),
                "left_semi"
            )
        )

        null_df = df.filter(F.col(source_column).isNull())   #It preserves partial UPDATE rows when an FK column was not supplied.

        df = valid_df.unionByName(null_df)

    return df






def perform_csv_dq(       
    df,
    table_name,
    key_column,
    source_file
):

    print(
        f"===== DATA QUALITY CHECK: {table_name} ====="
    )

    df = remove_null_primary_keys(
        df,
        table_name,
        key_column,
        source_file
    )

    df = remove_duplicate_snapshot_keys(
        df,
        table_name,
        key_column,
        source_file
    )
    
    # --------------------------------------------------------
    # ADDITIONAL DQ RULES
    # --------------------------------------------------------

    df = enforce_required_columns(
        df,
        table_name,
        source_file
    )

    df = enforce_positive_and_non_negative_columns(
        df,
        table_name,
        source_file
    )

    df = enforce_status_values(
        df,
        table_name,
        source_file
    )

    df = enforce_date_logic(
        df,
        table_name,
        source_file
    )

    df = enforce_referential_integrity(
        df,
        table_name,
        source_file
    )

    return df




def perform_cdc_dq(df, table_name, key_column, source_file): #df is the DataFrame for that individual file’s CDC batch. 



    # 2. Split by CDC operation(All of this happens inside one file’s df.)(CDC Split (your perform_cdc_dq))
    insert_df = df.filter(F.col("_source_operation") == "INSERT")  
    update_df = df.filter(F.col("_source_operation") == "UPDATE")
    delete_df = df.filter(F.col("_source_operation") == "DELETE")

    # Row level chks

    # 3. INSERT → full DQ (same as snapshot CSV)
    insert_df = enforce_required_columns(insert_df, table_name, source_file)
    insert_df = enforce_positive_and_non_negative_columns(insert_df, table_name, source_file,allow_null=False)
    insert_df = enforce_status_values(insert_df, table_name, source_file,allow_null=False)
    insert_df = enforce_date_logic(insert_df, table_name, source_file)
    insert_df = enforce_referential_integrity(insert_df, table_name, source_file)

    # 4. UPDATE → only light DQ (NO required_columns)
    update_df = enforce_positive_and_non_negative_columns(update_df, table_name, source_file,allow_null=True)
    update_df = enforce_status_values(update_df, table_name, source_file,allow_null=True)
    update_df = enforce_date_logic(update_df, table_name, source_file)
    update_df = enforce_referential_integrity(update_df,table_name,source_file)
    # skip enforce_required_columns here

    # 5. DELETE → only PK checks already done; no further DQ(delete is simply ignored if no match)
    # delete_df is returned as-is

    # 6. Recombine

    # IMPORTANT: unionByName stacks INSERT, UPDATE, and DELETE rows by column
    # name. allowMissingColumns=True fills columns missing from a DataFrame with
    # nulls. This combines the rows as single data frame; the MERGE applies the CDC operations.

    return (
        insert_df
        .unionByName(update_df, allowMissingColumns=True)
        .unionByName(delete_df, allowMissingColumns=True)
    )


# ============================================================
# 15. CONTROLLED SCHEMA EVOLUTION
# ============================================================

def check_schema_evolution(
    table_name,
    incoming_schema
):

    print(
        f"===== SCHEMA EVOLUTION CHECK: "
        f"{table_name} ====="
    )

    full_table_name = (
        f"glue_catalog.{DATABASE}.{table_name}"
    )

    target_df = spark.table(
        full_table_name
    )

    target_fields = {
        field.name: field.dataType.simpleString()
        for field in target_df.schema.fields
    }

    incoming_fields = {
        field.name: field.dataType.simpleString()
        for field in incoming_schema.fields
    }

   
    # --------------------------------------------------------
    # GATE 1: CHECK FOR BREAKING CHANGES
    # Compare columns that exist in both schemas.
    # If an existing column's Spark data type changed, the
    # incoming batch is quarantined and schema evolution stops.
    # --------------------------------------------------------

    """changed_columns = []

    # Only existing columns can have breaking type changes.
    # Missing incoming columns are not considered breaking here.
    for column in incoming_fields:

        if column in target_fields:

            if (
                incoming_fields[column]
                != target_fields[column]
            ):

                changed_columns.append(
                    (
                        column,
                        target_fields[column],
                        incoming_fields[column]
                    )
                )

    if changed_columns:

        print(
            "BREAKING SCHEMA CHANGE DETECTED:"
        )

        for change in changed_columns:

            print(
                f"Column={change[0]}, "
                f"Target={change[1]}, "
                f"Incoming={change[2]}"
            )

        print(f"Quarantining entire batch due to schema change for {table_name}")

        return "SCHEMA_FAILED"""


    # --------------------------------------------------------
    # NEW COLUMNS(Additive change)(Gate 2)(safe evolve)
    # --------------------------------------------------------

    new_columns = [
        column
        for column in incoming_fields
        if column not in target_fields
    ]
    

    # --------------------------------------------------------
    # ADD SAFE NEW COLUMNS
    # --------------------------------------------------------

    # New approach: governance-controlled schema evolution.
    allow_new_columns = TABLE_CONFIG[table_name].get(
        "allow_new_columns",
        False
    )

    if new_columns and not allow_new_columns:

        print(
            f"Quarantining batch due to "
            f"new columns: {new_columns}"
        )

        return "SCHEMA_FAILED"

    for column in new_columns:
        # as we are going to update the table config we need full struct filed for the new column. So do this. Retrive full struct field for new column from incoming schema
        new_field = next(
            field
            for field in incoming_schema.fields
            if field.name == column
        )

        data_type = new_field.dataType.simpleString()   #Strngtype to sql "string"

        print(
            f"New column detected: "
            f"{column} {data_type}"
        )

        # Add the new business column to Iceberg.
        spark.sql(
            f"""
            ALTER TABLE {full_table_name}
            ADD COLUMNS (
                `{column}` {data_type}
            )
            """
        )

        # Add only the new business column to TABLE_CONFIG.
        # Do not copy Iceberg audit columns into the business schema.
        # current_schema = TABLE_CONFIG[
        #     table_name
        # ]["schema"]
    #n-memory update is no longer required(only valid for same run for next run old source table config only referred.)
        # TABLE_CONFIG[table_name]["schema"] = StructType(
        #     current_schema.fields
        #     + [
        #         StructField(
        #             new_field.name,
        #             new_field.dataType,
        #             True
        #         )
        #     ]
        # )

        print(
            f"Schema evolved successfully: "
            f"{column}"
        )

#If schema evolution passes, the function returns None.
#Returning None means “safe to continue.


# ============================================================
# 16. CREATE INITIAL ICEBERG TABLE
# ============================================================

def create_iceberg_table(
    table_name,
    df,
    partition_column=None
):

    full_table_name = (
        f"glue_catalog.{DATABASE}.{table_name}"
    )

    if spark.catalog.tableExists(
        full_table_name
    ):

        return     # if table already exist continue with processing

    print(
        f"Creating Iceberg table: "      
        f"{full_table_name}"
    )
#WriteTo says format
#Create says table creation and loading data into it acc to format mentioned in writeTo
    writer = (                                 # This is for fresh batch alone
        df.writeTo(full_table_name)
        .using("iceberg")
        .tableProperty(
            "format-version",
            "2"
        )
    )

    if partition_column:

        writer = writer.partitionedBy(
            F.days(
                F.col(partition_column)
            )
        )

    writer.create()

    print(
        f"Iceberg table created: "
        f"{full_table_name}"
    )


# ============================================================
# 17. CDC JSON PROCESSING
# ============================================================

def process_cdc_file(
    file_path,
    table_name,
    config
):

    print(
        f"===== PROCESSING CDC FILE ====="
    )

    print(
        f"Table: {table_name}"
    )

    print(
        f"File: {file_path}"
    )

#--------------------------------------------------
# Checking whether csv table already exist or not. 
#table-existence validation
#-------------------------------------------------

    target = f"glue_catalog.{DATABASE}.{table_name}"              # For cdc, if initial csv table not exist.

    if not spark.catalog.tableExists(target):
        print(
            f"Cannot process CDC because initial CSV "
            f"is not loaded for {table_name}"
        )
        return "INITIAL_LOAD_REQUIRED"

    schema = config["schema"]
    key_column = config["key"]

    # --------------------------------------------------------
    # READ CDC JSON
    # --------------------------------------------------------

    raw_df = spark.read.json(file_path)

    print("CDC schema:")
    raw_df.printSchema()

    # --------------------------------------------------------
    # EXTRACT INCOMING SCHEMA (BEFORE ALIGNMENT)
    #We use .dataType because check_schema_evolution() 
    #needs the after column’s schema structure—column names, types, and nullability—
    # --------------------------------------------------------

    incoming_schema = raw_df.schema["after"].dataType
    
    

    # --------------------------------------------------------
    # SCHEMA EVOLUTION (NEW)(Time to chk the datatype )
    # If no mismatch is found, no new column then data flow (cdc_df continue with audit column step).
    # If found, it is quarantined for mistmatch and non nullable records. If col is nullable it will alter the iceberg schema.
    #For the very first batch, though, there is no existing target schema to compare against. 
    #check_schema_evolution() sees that the table doesn’t exist and returns, allowing processing to continue. 
    #Then the code parses after using config["schema"] and creates the initial table from the resulting DataFrame.
    # --------------------------------------------------------
    if isinstance(incoming_schema, StructType):   #(For delete the after will be null, if we proceed without chk whther after has stuct obj it will go to schem evalution as incoming schema is null it fail there)
    
      result = check_schema_evolution(table_name, incoming_schema )
      if result == "SCHEMA_FAILED":
        quarantine_records(raw_df, table_name, "SCHEMA_EVOLUTION_ERROR", file_path)
        return "SCHEMA_FAILED"
    # Continue when schema evolution succeeds:
    # - No mismatch: result is None.
    # - No new non-nullable column: result is None.
    # - New nullable column: result is None after the schema is updated.
    # - No new column: result is None.

    # old approach Refresh schema after possible evolution
    # schema = TABLE_CONFIG[table_name]["schema"]

    # New approach Read the current persistent business schema
    # from the Iceberg target.
    schema = get_current_business_schema(
        table_name
    )
   
    # --------------------------------------------------------
    # VALIDATE OPERATION
    # --------------------------------------------------------

    valid_operations = [
        "INSERT",
        "UPDATE",
        "DELETE"
    ]

    operation_column = F.upper(
        F.col("operation")
    )

    invalid_condition = (
        F.col("operation").isNull()
        | ~operation_column.isin(valid_operations)
    )

    invalid_operations = raw_df.filter(
        invalid_condition
    )

    quarantine_records(
        invalid_operations,
        table_name,
        "INVALID_CDC_OPERATION",
        file_path
    )

    raw_df = raw_df.filter(
        F.upper(
            F.col("operation")
        ).isin(valid_operations)
    )

    # --------------------------------------------------------
    # VALIDATE AFTER BASED ON CDC OPERATION
    # INSERT and UPDATE require an after payload.
    # DELETE is allowed to have after = null.
    # --------------------------------------------------------

    missing_after_condition = (
        F.upper(
            F.col("operation")
        ).isin(
            "INSERT",
            "UPDATE"
        )
        & F.col("after").isNull()
    )

    invalid_after_df = raw_df.filter(
        missing_after_condition
    )

    quarantine_records(
        invalid_after_df,
        table_name,
        "MISSING_AFTER_FOR_INSERT_OR_UPDATE",
        file_path
    )
   # doing to qurantine corrupted update and insert rows from being merged as success(corrupted cdc rows)
    raw_df = raw_df.filter(
        ~missing_after_condition
    )

    # --------------------------------------------------------
    # GET AFTER RECORD(Schema alignment)(matches the column with target and replace the no value column with null)
    """-RECORD 0-------------------------------------
   table        | account_master
   operation    | INSERT
   primary_key  | {104}
   before       | NULL
   after        | {A104, SAVINGS, 1, ...}
   updated_at   | 2026-09-11 13:00:05
   _after_json  | {"account_number":"A104",
                "account_type":"SAVINGS",
                "branch_id":1,
                "created_at":"2026-09-11 13:00:00",
                "current_balance":2500.0,
                "customer_id":1,
                "opened_date":"2024-01-20",
                "status":"ACTIVE",
                "updated_at":"2026-09-11 13:00:00"}"""
    # --------------------------------------------------------


    if isinstance(incoming_schema, StringType): #chking if after datatype is string then print as it is or else if struct convert to json

        after_json = F.col("after")

    elif isinstance(incoming_schema, StructType):         

        after_json = F.to_json(
            F.col("after")
        )
    else:
    # DELETE can have after = null.
    # Use an empty JSON object for business columns.
        after_json = F.lit("{}")   #This creates an empty JSON object, means There are no business-column values in this event.

    parsed_df = raw_df.withColumn(
        "_after_json",
        after_json
    )     # still contains the raw incoming json.



    # --------------------------------------------------------
    # PARSE AFTER USING TARGET SCHEMA(convert this JSON string into a Spark struct that matches your full Silver schema.)
    # after-→ Raw inferred struct,→ long, double, string
    # _after_json→ JSON string→ text only
    # _after→ Target-aligned typed struct→ integer, decimal, date, timestamp
    # --------------------------------------------------------

  

    
    # Parse the after-record JSON into a typed struct using the table schema.
    # Fields absent from the JSON are null in the resulting struct.
    #from_json() converts a JSON string into a Spark STRUCT using a schema.
   
    parsed_df = parsed_df.withColumn(
        "_after", 
        F.from_json(                             #forces the JSON to match TABLE_CONFIG datatypes
            F.col("_after_json"),
            schema
        )
    )
    # Example _after result (fields missing from the input JSON are null):
    # {
    #     account_id: null,
    #     customer_id: 22,
    #     account_number: "A100",
    #     account_type: null,
    #     opened_date: null,
    #     status: "ACTIVE",
    #     current_balance: null,
    #     branch_id: null,
    #     created_at: null,
    #     updated_at: null
    # }

    # Quarantine rows where a supplied field
    # could not be parsed into its expected datatype.
    parsed_df = remove_datatype_mismatches(
        parsed_df,
        schema,
        table_name,
        key_column,
        file_path
    )

    # --------------------------------------------------------
    ## Build the flattened business columns.
    # EXPLODE AFTER RECORD-The next select() extracts those nested _after fields into regular top-level columns.
    # Build the CDC DataFrame:
    # take the primary key from "primary_key",
    # changed column values from "after",
    # and operation/timestamp from CDC metadata.
    # --------------------------------------------------------

    select_columns = []

    for field in schema.fields:

        # The key is supplied separately in primary_key.
        if field.name == key_column:

            select_columns.append(
                F.col(
                    f"primary_key.{key_column}"
                )
                .cast(field.dataType)
                .alias(field.name)
            )

        # All changed business values come from after.
        else:

            select_columns.append(
                F.col(
                    f"_after.{field.name}"
                ).alias(field.name)
            )

    cdc_df = parsed_df.select(
        *select_columns,

        F.upper(
            F.col("operation")
        ).alias("_source_operation"),

        F.col("updated_at")
        .cast(TimestampType())
        .alias("_source_updated_at")
    )


    # --------------------------------------------------------
    # AUDIT METADATA
    # F.col() reads a value from a DataFrame column.
    # F.lit() creates a constant value (literal) for every row.
    # --------------------------------------------------------
    cdc_df = (
        cdc_df
        .withColumn(
            "_source_table",
            F.lit(table_name)
        )
        .withColumn(
            "_source_primary_key",
            F.col(key_column).cast("string")
        )
        .withColumn(
            "_source_file",
            F.lit(file_path)
        )
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_processed_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_pipeline_run_id",
            F.lit(PIPELINE_RUN_ID)
        )
        .withColumn(
            "_is_deleted",
            F.col("_source_operation") == "DELETE"
        )
        .withColumn(
            "_deleted_at",
            F.when(
                F.col("_source_operation") == "DELETE",
                F.col("_source_updated_at")
            ).otherwise(
                F.lit(None).cast(TimestampType())
            )
        )
    )
    
    #Handling null source_updated timnestamp(becoz very imp for dedup and merge)

    invalid_timestamp_df = cdc_df.filter(
        F.col("_source_updated_at").isNull()
    )

    quarantine_records(
        invalid_timestamp_df,
        table_name,
        "MISSING_OR_INVALID_SOURCE_TIMESTAMP",
        file_path
    )

    cdc_df = cdc_df.filter(
        F.col("_source_updated_at").isNotNull()
    )

    cdc_df = remove_null_primary_keys(
        cdc_df,
        table_name,
        key_column,
        file_path
    )

    # --------------------------------------------------------
    # DEDUPLICATE CDC EVENTS
    # --------------------------------------------------------

    # Dedup keeps the row with the latest source timestamp per key. It does not
    # resolve different operations for the same key at an identical timestamp:
    # there is no tie-breaker, so row_number may follow input/file order and
    # discard the newer event.
    """window_spec = (
        Window
        # Compare CDC events independently for each key.
        .partitionBy(key_column)
        # Put the latest source update first; equal timestamps have no
        # deterministic ordering, so one conflicting operation may be dropped.
        .orderBy(
            F.col(
                "_source_updated_at"
            ).desc_nulls_last()
        )
    )"""
    #Operation‑aware dedup. Assigning priority DELETE > UPDATE > INSERT
    window_spec = (
    Window.partitionBy(key_column)
          .orderBy(
              F.col("_source_updated_at").desc_nulls_last(),           #level 1 ordering null will be last
              F.when(F.col("_source_operation") == "DELETE", 3)     # level 2 (tie breaker)(Spark applies Level 2 only when Level 1 is tied.)
               .when(F.col("_source_operation") == "UPDATE", 2)
               .otherwise(1)
               .desc()
          )
    )

    cdc_df = (
        cdc_df
        .withColumn(
            "_row_number",
            F.row_number().over(
                window_spec
            )
        )
        .filter(
            F.col("_row_number") == 1
        )
        .drop("_row_number")  # after filter it will remove row_number column.
    )

    # so far cdc_df(✔ Converting raw CDC JSON → structured Spark columns) contains the df of each file after dedup as the result of each exe.
    # but does not collect or union all rows across the exe until the action is trigered.
    # so far it ensures one row for one pk
   
    # --------------------------------------------------------
    # DQ
    # --------------------------------------------------------

    cdc_df = perform_cdc_dq(cdc_df, table_name, key_column, file_path)

    # Hypothetical batch-parallel design; this is NOT the current file loop:
    # ### 20 files
    # ### 4 executors
    # ### each executor processes ~5 files
    # ✔ read file
    # ✔ parse JSON
    # ✔ schema alignment
    # ✔ extract “after” struct
    # ✔ add audit columns
    # ### window dedup removes duplicates inside each file
    # ### Spark waits for all executors
    # ### Spark unions all file-level DataFrames
    # ### final cdc_df contains duplicates across files
    # ### perform_cdc_dq removes duplicate PKs across entire batch
    
    
    # --------------------------------------------------------
    # How do I apply these CDC records to the existing Iceberg table?"
    # TEMP VIEW
    # --------------------------------------------------------

    cdc_df.createOrReplaceTempView(     #Creates a temporary SQL table, We register the DataFrame as a temporary SQL view. becoz merge is sql 
        "cdc_source"
    )

    target = (
        f"glue_catalog.{DATABASE}."       #  existing Iceberg table
        f"{table_name}"
    )

    # --------------------------------------------------------
    # UPDATE
    # line 1600 merge is saying though the id merge overwrite target row(either insert or update for same id(though existed previusly for insert))
    # line 1615 Missing key + INSERT → insert complete record,Missing key + UPDATE → no insert
    # line 1604- As Key exists + INSERT/UPDATE--we can use update_columns for insert also becoz COALESCE preserves unchanged target values
    # # coalesce will take first non null value, if s is null it will use t value, if both has values it will take s value
    # --------------------------------------------------------

    update_columns = []

    for field in schema.fields:  # reads the schema metadata
        update_columns.append(   # Now corrected the UPDATE generation in MERGE to ensure Only the supplied non-null field is changed.
            f"""
            t.{field.name} =
            COALESCE(                              
                s.{field.name},
                t.{field.name}
            )
            """
        )

    update_columns.extend([
        "t._is_deleted = false",
        "t._deleted_at = NULL",
        "t._source_operation = s._source_operation",
        "t._source_updated_at = s._source_updated_at",
        "t._source_table = s._source_table",
        "t._source_primary_key = s._source_primary_key",
        "t._source_file = s._source_file",
        "t._processed_timestamp = s._processed_timestamp",
        "t._pipeline_run_id = s._pipeline_run_id"
    ])

    insert_columns = []

    insert_values = []

    for field in schema.fields:

        insert_columns.append(
            field.name
        )

        insert_values.append(
            f"s.{field.name}"
        )

    insert_columns.extend([
        "_source_operation",
        "_source_updated_at",
        "_source_table",
        "_source_primary_key",
        "_source_file",
        "_ingestion_timestamp",
        "_processed_timestamp",
        "_pipeline_run_id",
        "_is_deleted",
        "_deleted_at"
    ])

    insert_values.extend([
        "s._source_operation",
        "s._source_updated_at",
        "s._source_table",
        "s._source_primary_key",
        "s._source_file",
        "s._ingestion_timestamp",
        "s._processed_timestamp",
        "s._pipeline_run_id",
        "s._is_deleted",
        "s._deleted_at"
    ])

    #Merge priority

    event_order_condition = """
   (
    t._source_updated_at IS NULL

    OR s._source_updated_at >
       t._source_updated_at

    OR (
        s._source_updated_at =
        t._source_updated_at

        AND (
            CASE s._source_operation
                WHEN 'DELETE' THEN 3
                WHEN 'UPDATE' THEN 2
                WHEN 'INSERT' THEN 1
                ELSE 0
            END
            >=
            CASE t._source_operation
                WHEN 'DELETE' THEN 3
                WHEN 'UPDATE' THEN 2
                WHEN 'INSERT' THEN 1
                ELSE 0
            END
        )
    )
    )
    """

    spark.sql(
        f"""
        MERGE INTO {target} t

        USING cdc_source s

        ON t.{key_column} = s.{key_column}

        WHEN MATCHED
        AND {event_order_condition}
        AND s._source_operation         
            IN ('INSERT', 'UPDATE')

        THEN UPDATE SET
            {", ".join(update_columns)}

        WHEN MATCHED
        AND {event_order_condition}
        AND s._source_operation = 'DELETE'
        THEN UPDATE SET
            t._is_deleted = true,
            t._deleted_at = s._source_updated_at,
            t._source_operation = s._source_operation,
            t._source_updated_at = s._source_updated_at,
            t._source_file = s._source_file,
            t._ingestion_timestamp=s._ingestion_timestamp,
            t._processed_timestamp = s._processed_timestamp,
            t._pipeline_run_id = s._pipeline_run_id,
            t._source_table = s._source_table,
            t._source_primary_key = s._source_primary_key
        

       
    
        WHEN NOT MATCHED                      
        AND s._source_operation= 'INSERT'
        THEN INSERT (
            {", ".join(insert_columns)}
        )

        VALUES (
            {", ".join(insert_values)}
        )
        """
    )

    return cdc_df.count()    #How many CDC records did this batch process for auditability


# ============================================================
# 18. NORMAL CSV PROCESSING
# ============================================================

def process_csv_file(
    file_path,
    table_name,
    config
):

    print(
        f"===== PROCESSING CSV ====="
    )

    print(
        f"Table: {table_name}"
    )

    print(
        f"File: {file_path}"
    )
    
    full_table_name = (
        f"glue_catalog.{DATABASE}.{table_name}"
    )

    # --------------------------------------------------------
    # 1. INITIAL-LOAD PROTECTION
    # --------------------------------------------------------

    if spark.catalog.tableExists(full_table_name):
        print(
            f"Initial-load table already exists: "
            f"{full_table_name}"
        )

        return "INITIAL_LOAD_ALREADY_COMPLETED"

    schema = config["schema"]
    key_column = config["key"]

   

    # --------------------------------------------------------
    # READ CSV
    # --------------------------------------------------------

    df = (
        spark.read
        .option("header", "true")
        .option("dateFormat", "dd-MM-yyyy")
        .option("timestampFormat", "dd-MM-yyyy HH:mm")  #schema(schema)So the text values from the CSV are parsed according to your approved schema.
        .schema(schema)   #Since csv is only for first load afterwards cdc will happen. We are getting the incoming data with expected schema in config
        .csv(file_path)
    )

    

    print("CSV Incoming schema:")

    df.printSchema()

   
    # --------------------------------------------------------
    # DQ
    # --------------------------------------------------------

    df = perform_csv_dq(
        df,
        table_name,
        config["key"],
        file_path
    )

    # --------------------------------------------------------
    # AUDIT COLUMNS
    # --------------------------------------------------------

    df = add_audit_columns(
        df,
        file_path
    )
#The initial CSV creates the target table schema. Therefore, it must create all metadata columns that future CDC MERGE operations expect.
    df = (

    df.withColumn(
        "_source_operation",
        F.lit("SNAPSHOT")
    )
    .withColumn(
        "_source_updated_at",
        F.lit(None).cast(TimestampType())
    )
    .withColumn(
        "_source_table",
        F.lit(table_name)
    )
    .withColumn(
        "_source_primary_key",
        F.col(key_column).cast("string")
    )
    .withColumn(
        "_is_deleted",
        F.lit(False)
    )
    .withColumn(
        "_deleted_at",
        F.lit(None).cast(TimestampType())
    )
    )

    # --------------------------------------------------------
    # CREATE ICEBERG TABLE
    # --------------------------------------------------------
    record_count = df.count()

    create_iceberg_table(
        table_name,
        df,
        config["partition"]
    )

    print(
        f"Initial load completed for {table_name}. "
        f"Records loaded: {record_count}"
    )

    
    return record_count


# ============================================================
# 19. MAIN PIPELINE
# ============================================================

try:

    print(
        "================================================"
    )

    print(
        "BANKING BRONZE TO SILVER PIPELINE STARTED"
    )

    print(
        f"Pipeline Run ID: {PIPELINE_RUN_ID}"
    )

    print(
        "================================================"
    )

    record_pipeline_status(
        "STARTED",
        "Bronze to Silver pipeline started"
    )

    # --------------------------------------------------------
    # DISCOVER FILES
    # Find all matching CSV/JSON files in S3 under Bronze/banking_data
    # Count how many files were found and print the total
    # Then start processing each file one by one
    # --------------------------------------------------------

    files = discover_files()

    files.sort(key=get_file_sort_order)

    
    print(
        f"Files discovered: {len(files)}"
    )

    total_processed = 0

    # --------------------------------------------------------
    # PROCESS FILES
    # --------------------------------------------------------

    for file_path in files:

        table_name = get_table_name(
            file_path
        )

        # Unknown table protection
        if table_name not in TABLE_CONFIG:

            print(
                f"Skipping unknown table: "
                f"{table_name}"
            )

            continue

        file_id = generate_file_id(
            file_path
        )

        # ----------------------------------------------------
        # IDEMPOTENCY CHECK
        # ----------------------------------------------------

        if is_file_processed(file_id):

            print(
                f"SKIPPING ALREADY PROCESSED FILE:"
                f" {file_path}"
            )

            continue

        config = TABLE_CONFIG[
            table_name
        ]

        # ----------------------------------------------------
        # CDC JSON
        # ----------------------------------------------------
        # NORMAL CSV
        # ----------------------------------------------------
        if file_path.lower().endswith(".csv"):
            result = process_csv_file(
                file_path,
                table_name,
                config
            )
        else:
            if not config.get("cdc", False):
                print(
                    f"Skipping JSON file because CDC "
                    f"is disabled for {table_name}: "
                    f"{file_path}"
                )
                continue

            result = process_cdc_file(
                file_path,
                table_name,
                config
            )

        # ----------------------------------------------------
        # combined check. If any files falls under this category, it skip and move to another file.
        # ----------------------------------------------------

        if result in {
            "INITIAL_LOAD_REQUIRED",
            "INITIAL_LOAD_ALREADY_COMPLETED",
            "SCHEMA_FAILED"
        }:

            print(
                f"Skipping file. "
                f"Status={result}, "
                f"File={file_path}"
            )

            continue

              
                
        # handling quarantine file

        if result == 0:
            file_status = "NO_VALID_ROWS"
            print(
                f"FILE HANDLED WITH NO VALID ROWS: "
                f"{file_path}. "
                f"Rows may have been quarantined or the file may have been empty."
            )
        else:
            file_status = "SUCCESS"
            print(
                f"FILE PROCESSED SUCCESSFULLY: "
                f"{file_path}. "
                f"Valid rows submitted to Silver processing: {result}"
            )


        # ----------------------------------------------------
        # MARK SUCCESS ONLY IF WRITE HAPPENED
        # ----------------------------------------------------
        mark_file_success(file_id, table_name, file_path, result,file_status)

        total_processed += result


 
    # --------------------------------------------------------
    # SUCCESS
    # --------------------------------------------------------

    record_pipeline_status(
        "SUCCESS",
        f"Pipeline completed. "
        f"Total Valid Records processed: {total_processed}"
    )

    print(
        "================================================"
    )

    print(
        "BANKING BRONZE TO SILVER PIPELINE COMPLETED"
    )

    print(
        f"Total records processed: "
        f"{total_processed}"
    )

    print(
        "================================================"
    )


except Exception as e:

    # --------------------------------------------------------
    # FAILURE HANDLING
    # --------------------------------------------------------

    error_message = str(e)

    print(
        "================================================"
    )

    print(
        "PIPELINE FAILED"
    )

    print(
        error_message
    )

    traceback.print_exc()

    print(
        "================================================"
    )

    record_pipeline_status(
        "FAILED",
        error_message
    )

    raise


finally:

    spark.stop()
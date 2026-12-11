# Banking Lakehouse Platform

# Overview

This project implements an end-to-end Banking Lakehouse on AWS using a Medallion Architecture (Bronze, Silver, Gold). The solution supports both snapshot and CDC (Change Data Capture) ingestion patterns, data quality validation, schema governance, quarantine handling, dimensional modeling, and workflow orchestration.

The project demonstrates production-oriented Data Engineering concepts including incremental processing, idempotency, auditability, data governance, SCD Type 1/2 dimensions, point-in-time analytics, and Apache Iceberg-based lakehouse architecture.

# Architecture

Relational Database
        │
        ▼
AWS DMS (Snapshot + CDC)
        │
        ▼
S3 Bronze
        │
        ▼
AWS Glue / PySpark
        │
        ▼
Apache Iceberg Silver
        │
        ▼
Apache Iceberg Gold
        │
        ▼
Athena/Redshift

Apache Airflow
   ├── Orchestrates Bronze → Silver
   └── Orchestrates Silver → Gold

# Tchnology Stack

## Data Ingestion
AWS DMS
Snapshot Processing
CDC Processing
## Storage
Amazon S3
Apache Iceberg
## Processing
AWS Glue 5.x
PySpark
Spark SQL
## Orchestration
Apache Airflow
PostgreSQL (Airflow Metadata Database)
## Governance & Monitoring
DynamoDB
CloudWatch
AWS Lake Formation
AWS Glue Data Catalog
## Analytics
Athena

# Project Objectives

The project was designed to demonstrate:

Snapshot and CDC ingestion
Medallion Architecture
Data Quality Validation
Schema Governance
Quarantine Framework
Incremental Processing
SCD Type 1 and Type 2 Modeling
Fact and Dimension Design
Point-in-Time Analytics
Workflow Orchestration
Operational Auditability


# Bronze Layer

## Purpose

The Bronze layer stores raw source data exactly as received.

Sources:
customer_master
account_master
branch_master
channel_master
txn_type_master
loan_master
investment_master
transaction_log
loan_payment_log
investment_transaction_log

## Characteristics
Raw data preservation
Snapshot files
CDC JSON files
Immutable source storage
Replay capability


# Silver Layer

## Purpose

Transforms raw Bronze data into validated, governed, analytics-ready datasets.

# Key Features

## Snapshot Processing
Initial full-load ingestion
Schema enforcement
Referential integrity validation


## CDC Processing

Supports:

INSERT
UPDATE
DELETE
Data Quality Validation

Implemented checks for:

Null primary keys
Duplicate primary keys
Required fields
Data type validation
Positive/Non-negative values
Status validation
Date validation
Referential integrity
Quarantine Framework

Invalid records are isolated instead of failing the entire pipeline.

Examples:

NULL_PRIMARY_KEY
DATATYPE_PARSE_ERROR
INVALID_STATUS
FK_MISSING
SCHEMA_EVOLUTION_ERROR
Schema Governance

## Supports:

Controlled Schema Evolution
New Nullable Columns
Breaking Change Detection
Idempotent Processing

## Prevents duplicate processing using:

DynamoDB Processed Batch Tracking
File-Based Control Framework
Soft Delete Handling

## Deleted records are retained with:

_is_deleted
_deleted_at

## Late Arriving Event Handling

Older CDC events are ignored when newer state already exists.

## CDC Deduplication

Priority:

DELETE > UPDATE > INSERT


# Gold Layer

## Purpose

Provides business-ready dimensional models for reporting and analytics.

## Dimensions:

## SCD Type 2 Dimensions
dim_customer
dim_account

dim_customer supports:

Historical tracking
Versioning
Effective dates
Current/Expired records
dim_account

## dim_account supports:

Historical account changes
Versioning
Time-aware analytics

## SCD Type 1 Dimensions
dim_branch
dim_channel
dim_transaction_type
dim_loan
dim_investment

## Fact Tables

1.fact_transaction
Supports:

Transaction analytics
Channel analysis
Customer activity analysis

2.fact_loan_payment
Supports:

Loan payment reporting
Customer payment analytics

3.fact_investment_transaction
Supports:

Investment activity analysis
Customer investment tracking
Point-in-Time Analytics

## The Gold layer uses time-aware joins to associate facts with the correct historical dimension version. ##

Example:

Customer City = Chennai (2024)
 
Customer City = Trichy (2026)
 
Transaction Date = 2024
 
Result:
Transaction is linked to Chennai version.

This ensures accurate historical reporting.

# Audit & Control Framework

Implemented using DynamoDB.

1.Pipeline Run Table

Tracks:

Pipeline Run ID
Status
Execution Time
Messages

2.Processed Batch Table

Tracks:

File ID
Processing Status
Record Count
Timestamp

# Benefits:

Auditability
Traceability
Idempotency
Restartability
Workflow Orchestration

# Apache Airflow orchestrates:

Bronze → Silver
Silver → Gold

Features:

DAG-based execution
Retry handling
Monitoring
Logging
Execution tracking
Testing

# The project includes extensive manual testing covering:

Snapshot Tests
Clean snapshot load
Idempotency validation
Quarantine validation
CDC Tests
INSERT
UPDATE
DELETE
Partial Update
Invalid Operation
Missing After Payload
Data Type Validation
Governance Tests
Schema Evolution
New Column Handling
Historical Processing
Late Arriving Events
SCD Type 2 Validation
Point-in-Time Analytics
Airflow Tests
DAG Registration
DAG Execution
AWS Glue Integration
Retry Handling
Task Monitoring
Key Engineering Concepts Demonstrated
AWS DMS
Apache Iceberg
AWS Glue
PySpark
CDC Processing
Schema Governance
Quarantine Processing
Data Quality Validation
SCD Type 1
SCD Type 2
Fact Modeling
Point-in-Time Analytics
Apache Airflow
DynamoDB Audit Framework
CloudWatch Monitoring
Medallion Architecture

# Disclaimer

This project was built as a hands-on learning project to demonstrate modern Data Engineering concepts and best practices.

All data used in this repository is synthetic and created solely for educational and demonstration purposes.
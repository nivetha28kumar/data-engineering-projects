# ============================================================
# BANKING LAKEHOUSE - SILVER TO GOLD
# AWS Glue 5.x / Spark SQL / Apache Iceberg
# ============================================================

from pyspark.sql import SparkSession
import traceback


# ============================================================
# 1. SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("BankingSilverToGold")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# 2. CONFIGURATION
# ============================================================

SILVER_DATABASE = "silver_test"
GOLD_DATABASE = "gold_test"

START_DATE = "2020-01-01"
END_DATE = "2030-12-31"


# ------------------------------------------------------------
# SILVER TABLES
# ------------------------------------------------------------

SILVER_CUSTOMER = (
    f"glue_catalog.{SILVER_DATABASE}.customer_master"
)

SILVER_ACCOUNT = (
    f"glue_catalog.{SILVER_DATABASE}.account_master"
)

SILVER_BRANCH = (
    f"glue_catalog.{SILVER_DATABASE}.branch_master"
)

SILVER_CHANNEL = (
    f"glue_catalog.{SILVER_DATABASE}.channel_master"
)

SILVER_TRANSACTION_TYPE = (
    f"glue_catalog.{SILVER_DATABASE}.txn_type_master"
)

SILVER_TRANSACTION = (
    f"glue_catalog.{SILVER_DATABASE}.transaction_log"
)

SILVER_LOAN = (
    f"glue_catalog.{SILVER_DATABASE}.loan_master"
)

SILVER_LOAN_PAYMENT = (
    f"glue_catalog.{SILVER_DATABASE}.loan_payment_log"
)

SILVER_INVESTMENT = (
    f"glue_catalog.{SILVER_DATABASE}.investment_master"
)

SILVER_INVESTMENT_TRANSACTION = (
    f"glue_catalog."
    f"{SILVER_DATABASE}."
    f"investment_transaction_log"
)


# ------------------------------------------------------------
# GOLD TABLES
# ------------------------------------------------------------

GOLD_DIM_DATE = (
    f"glue_catalog.{GOLD_DATABASE}.dim_date"
)

GOLD_DIM_CUSTOMER = (
    f"glue_catalog.{GOLD_DATABASE}.dim_customer"
)

GOLD_DIM_ACCOUNT = (
    f"glue_catalog.{GOLD_DATABASE}.dim_account"
)

GOLD_DIM_BRANCH = (
    f"glue_catalog.{GOLD_DATABASE}.dim_branch"
)

GOLD_DIM_CHANNEL = (
    f"glue_catalog.{GOLD_DATABASE}.dim_channel"
)

GOLD_DIM_TRANSACTION_TYPE = (
    f"glue_catalog."
    f"{GOLD_DATABASE}."
    f"dim_transaction_type"
)

GOLD_DIM_LOAN = (
    f"glue_catalog.{GOLD_DATABASE}.dim_loan"
)

GOLD_DIM_INVESTMENT = (
    f"glue_catalog.{GOLD_DATABASE}.dim_investment"
)

GOLD_FACT_TRANSACTION = (
    f"glue_catalog.{GOLD_DATABASE}.fact_transaction"
)

GOLD_FACT_LOAN_PAYMENT = (
    f"glue_catalog.{GOLD_DATABASE}.fact_loan_payment"
)

GOLD_FACT_INVESTMENT_TRANSACTION = (
    f"glue_catalog."
    f"{GOLD_DATABASE}."
    f"fact_investment_transaction"
)


# ============================================================
# 3. GOLD DATABASE
# ============================================================

def create_gold_database():

    print(
        "===== CHECKING GOLD DATABASE ====="
    )

    spark.sql(
        f"""
        CREATE DATABASE IF NOT EXISTS
            glue_catalog.{GOLD_DATABASE}
        """
    )

    print(
        f"Gold database available: "
        f"{GOLD_DATABASE}"
    )


# ============================================================
# 4. DIM_DATE
# explode will convert array into rows.
# ============================================================

def build_dim_date():

    print(
        "===== BUILDING DIM_DATE ====="
    )

    if spark.catalog.tableExists(
        GOLD_DIM_DATE
    ):

        print(
            "DIM_DATE already exists. "
            "Skipping creation."
        )

        return

    spark.sql(
        f"""
        CREATE TABLE
            {GOLD_DIM_DATE}

        USING iceberg

        TBLPROPERTIES (
            'format-version' = '2'
        )

        AS

        SELECT
            CAST(
                date_format(
                    full_date,
                    'yyyyMMdd'
                )
                AS INT
            ) AS date_id,

            full_date,

            date_format(
                full_date,
                'EEEE'
            ) AS day_name,

            month(
                full_date
            ) AS month_number,

            date_format(
                full_date,
                'MMMM'
            ) AS month_name,

            quarter(
                full_date
            ) AS quarter_number,

            year(
                full_date
            ) AS year_number,

            day_name IN ('Sunday', 'Saturday') AS is_weekend

        FROM (
            SELECT
                explode(         
                    sequence(
                        to_date('{START_DATE}'),
                        to_date('{END_DATE}'),
                        INTERVAL 1 DAY
                    )
                ) AS full_date
        )
        """
    )

    print(
        "DIM_DATE created successfully."
    )




# ============================================================
# 5. DIM_CUSTOMER - INITIAL LOAD
# ============================================================

def create_dim_customer():

    print(
        "===== CREATING DIM_CUSTOMER ====="
    )

    spark.sql(
        f"""
        CREATE TABLE
            {GOLD_DIM_CUSTOMER}

        USING iceberg

        TBLPROPERTIES (
            'format-version' = '2'
        )

        AS

        SELECT
            sha2(
                concat_ws(
                    '||',

                    CAST(
                        customer_id AS STRING
                    ),

                    CAST(
                        TIMESTAMP
                            '1900-01-01 00:00:00'
                        AS STRING
                    )
                ),
                256
            ) AS customer_sk,

            customer_id,
            first_name,
            last_name,
            dob,
            email,
            phone,
            address_line1,
            address_line2,
            city,
            state,
            postal_code,

            TIMESTAMP
                '1900-01-01 00:00:00'
                AS effective_from,

            CAST(NULL AS TIMESTAMP)
                AS effective_to,

            true
                AS is_current,

            _source_updated_at
                AS source_updated_at,

            current_timestamp()
                AS gold_created_at,

            current_timestamp()
                AS gold_updated_at

        FROM
            {SILVER_CUSTOMER}

        WHERE
            _is_deleted = false
        """
    )

    print(
        "DIM_CUSTOMER created successfully."
    )


# ============================================================
# 6. DIM_CUSTOMER - INCREMENTAL SCD TYPE 2
# ============================================================

def update_dim_customer():

    print(
        "===== UPDATING DIM_CUSTOMER SCD2 ====="
    )

    # Compare active Silver customers with only
    # the current Gold customer versions.
    customer_comparison_df = spark.sql(
        f"""
        SELECT
            s.customer_id,
            s.first_name,
            s.last_name,
            s.dob,
            s.email,
            s.phone,
            s.address_line1,
            s.address_line2,
            s.city,
            s.state,
            s.postal_code,

            COALESCE(
                s._source_updated_at,
                s._ingestion_timestamp
            ) AS change_timestamp,

            s._source_updated_at
                AS source_updated_at,

            CASE
                WHEN g.customer_id IS NULL
                    THEN 'NEW'

                WHEN NOT (
                    s.first_name <=> g.first_name
                    AND s.last_name <=> g.last_name
                    AND s.dob <=> g.dob
                    AND s.email <=> g.email
                    AND s.phone <=> g.phone
                    AND s.address_line1 <=> g.address_line1
                    AND s.address_line2 <=> g.address_line2
                    AND s.city <=> g.city
                    AND s.state <=> g.state
                    AND s.postal_code <=> g.postal_code
                )
                    THEN 'CHANGED'

                ELSE 'UNCHANGED'
            END AS change_type

        FROM
            {SILVER_CUSTOMER} s

        LEFT JOIN
            {GOLD_DIM_CUSTOMER} g

            ON s.customer_id =g.customer_id
            AND g.is_current = true

        WHERE
            s._is_deleted = false
        """
    )

    # Keep comparison results stable while Gold is modified.
    customer_comparison_df.cache()
    customer_comparison_df.count()

    customer_comparison_df.createOrReplaceTempView(
            "customer_comparison"
        )

    print(
        "Customer comparison summary:"
    )

    customer_comparison_df.show(truncate=False)

    spark.sql(
        """
        SELECT
            change_type,
            COUNT(*) AS record_count

        FROM
          customer_comparison

        GROUP BY
            change_type
        """
    ).show(
        truncate=False
    )


    # -------*----------------------------------*-------------
    # EXPIRE CHANGED CUSTOMER VERSIONS
    # ----------*----------------------------------*----------

    spark.sql(
       f"""
        MERGE INTO
           {GOLD_DIM_CUSTOMER} t

        USING
            customer_comparison s

        ON
            t.customer_id =
            s.customer_id

        AND
            t.is_current = true

        WHEN MATCHED
        AND s.change_type = 'CHANGED'

        THEN UPDATE SET
           t.effective_to =
                s.change_timestamp,

            t.is_current =
                false,
            t.gold_updated_at =
              current_timestamp()
       """
    )


    # ----------*----------------------------------*----------
    # EXPIRE SOFT-DELETED CUSTOMERS
    # ----------------*----------------------------------*----

    spark.sql(
        f"""
       MERGE INTO
            {GOLD_DIM_CUSTOMER} t

        USING (
          SELECT
                customer_id,

                COALESCE(
                    _source_updated_at,
                    _ingestion_timestamp
                ) AS deleted_timestamp

            FROM
                {SILVER_CUSTOMER}

            WHERE
              _is_deleted = true
        ) s

       ON
            t.customer_id=
            s.customer_id

       AND
            t.is_current = true

        WHEN MATCHED

        THEN UPDATE SET
            t.effective_to =
                s.deleted_timestamp,

            t.is_current =
                false,

           t.gold_updated_at =
               current_timestamp()
        """
    )


    # -----------------*----------------------------------*---
    # INSERT NEW AND CHANGED CUSTOMER VERSIONS
    # ------------*----------------------------------*--------

    spark.sql(
        f"""
        INSERT INTO
            {GOLD_DIM_CUSTOMER}

        SELECT
            sha2(
                concat_ws(
                    '||',

                    CAST(
                       customer_id AS STRING
                    ),

                   CAST(
                      change_timestamp AS STRING
                    )
              ),
                256
          ) AS customer_sk,

            customer_id,
            first_name,
            last_name,
            dob,
            email,
            phone,
            address_line1,
            address_line2,
            city,
            state,
            postal_code,

            change_timestamp
                AS effective_from,

            CAST(NULL AS TIMESTAMP)
                AS effective_to,

            true
                AS is_current,

            source_updated_at,

            current_timestamp()
                AS gold_created_at,

            current_timestamp()
                AS gold_updated_at

        FROM
            customer_comparison
        WHERE
            change_type IN (
                'NEW',
                'CHANGED'
            )
        """
    )

    customer_comparison_df.unpersist()

    print(
        "DIM_CUSTOMER SCD2 load completed."
    )


def load_dim_customer():

    if not spark.catalog.tableExists(
        GOLD_DIM_CUSTOMER
    ):

        create_dim_customer()

    else:

        update_dim_customer()


# ============================================================
# 7. DIM_ACCOUNT - INITIAL LOAD
# ============================================================

def create_dim_account():

    print(
        "===== CREATING DIM_ACCOUNT ====="
    )

    spark.sql(
        f"""
        CREATE TABLE
            {GOLD_DIM_ACCOUNT}

        USING iceberg

        TBLPROPERTIES (
            'format-version' = '2'
        )

        AS

        SELECT
            sha2(
                concat_ws(
                    '||',

                    CAST(
                        account_id AS STRING
                    ),

                    CAST(
                        TIMESTAMP
                            '1900-01-01 00:00:00'
                        AS STRING
                    )
                ),
                256
            ) AS account_sk,

            account_id,
            customer_id,
            account_number,
            account_type,
            opened_date,
            status,
            branch_id,

            TIMESTAMP
                '1900-01-01 00:00:00'
                AS effective_from,

            CAST(NULL AS TIMESTAMP)
                AS effective_to,

            true
                AS is_current,

            _source_updated_at
                AS source_updated_at,

            current_timestamp()
                AS gold_created_at,

            current_timestamp()
                AS gold_updated_at

        FROM
            {SILVER_ACCOUNT}

        WHERE
            _is_deleted = false
        """
    )

    print(
        "DIM_ACCOUNT created successfully."
    )


# ============================================================
# 8. DIM_ACCOUNT - INCREMENTAL SCD TYPE 2
# ============================================================

def update_dim_account():

    print(
        "===== UPDATING DIM_ACCOUNT SCD2 ====="
    )

    account_comparison_df = spark.sql(
        f"""
        SELECT
            s.account_id,
            s.customer_id,
            s.account_number,
            s.account_type,
            s.opened_date,
            s.status,
            s.branch_id,

            COALESCE(
                s._source_updated_at,
                s._ingestion_timestamp
            ) AS change_timestamp,

            s._source_updated_at
                AS source_updated_at,

            CASE
                WHEN g.account_id IS NULL
                    THEN 'NEW'

                WHEN NOT (
                    s.customer_id
                        <=> g.customer_id

                    AND s.account_number
                        <=> g.account_number

                    AND s.account_type
                        <=> g.account_type

                    AND s.opened_date
                        <=> g.opened_date

                    AND s.status
                        <=> g.status

                    AND s.branch_id
                        <=> g.branch_id
                )
                    THEN 'CHANGED'

                ELSE 'UNCHANGED'
            END AS change_type

        FROM
            {SILVER_ACCOUNT} s

        LEFT JOIN
            {GOLD_DIM_ACCOUNT} g

            ON s.account_id =
               g.account_id

            AND g.is_current = true

        WHERE
            s._is_deleted = false
        """
    )

    account_comparison_df.cache()
    account_comparison_df.count()

    account_comparison_df \
        .createOrReplaceTempView(
            "account_comparison"
        )

    print(
        "Account comparison summary:"
    )

    spark.sql(
        """
        SELECT
            change_type,
            COUNT(*) AS record_count

        FROM
            account_comparison

        GROUP BY
            change_type
        """
    ).show(
        truncate=False
    )


    # --------------------------------------------------------
    # EXPIRE CHANGED ACCOUNT VERSIONS
    # --------------------------------------------------------

    spark.sql(
        f"""
        MERGE INTO
            {GOLD_DIM_ACCOUNT} t

        USING
            account_comparison s

        ON
            t.account_id =
            s.account_id

        AND
            t.is_current = true

        WHEN MATCHED
        AND s.change_type = 'CHANGED'

        THEN UPDATE SET
            t.effective_to =
                s.change_timestamp,

            t.is_current =
                false,

            t.gold_updated_at =
                current_timestamp()
        """
    )


    # --------------------------------------------------------
    # EXPIRE SOFT-DELETED ACCOUNTS
    # --------------------------------------------------------

    spark.sql(
        f"""
        MERGE INTO
            {GOLD_DIM_ACCOUNT} t

        USING (
            SELECT
                account_id,

                COALESCE(
                    _source_updated_at,
                    _ingestion_timestamp
                ) AS deleted_timestamp

            FROM
                {SILVER_ACCOUNT}

            WHERE
                _is_deleted = true
        ) s

        ON
            t.account_id =
            s.account_id

        AND
            t.is_current = true

        WHEN MATCHED

        THEN UPDATE SET
            t.effective_to =
                s.deleted_timestamp,

            t.is_current =
                false,

            t.gold_updated_at =
                current_timestamp()
        """
    )


    # --------------------------------------------------------
    # INSERT NEW AND CHANGED ACCOUNT VERSIONS
    # --------------------------------------------------------

    spark.sql(
        f"""
        INSERT INTO
            {GOLD_DIM_ACCOUNT}

        SELECT
            sha2(
                concat_ws(
                    '||',

                    CAST(
                        account_id AS STRING
                    ),

                    CAST(
                        change_timestamp AS STRING
                    )
                ),
                256
            ) AS account_sk,

            account_id,
            customer_id,
            account_number,
            account_type,
            opened_date,
            status,
            branch_id,

            change_timestamp
                AS effective_from,

            CAST(NULL AS TIMESTAMP)
                AS effective_to,

            true
                AS is_current,

            source_updated_at,

            current_timestamp()
                AS gold_created_at,

            current_timestamp()
                AS gold_updated_at

        FROM
            account_comparison

        WHERE
            change_type IN (
                'NEW',
                'CHANGED'
            )
        """
    )

    account_comparison_df.unpersist()

    print(
        "DIM_ACCOUNT SCD2 load completed."
    )


def load_dim_account():

    if not spark.catalog.tableExists(
        GOLD_DIM_ACCOUNT
    ):

        create_dim_account()

    else:

        update_dim_account()


# ============================================================
# 9. DIM_BRANCH - TYPE 1
# ============================================================

def load_dim_branch():

    print(
        "===== LOADING DIM_BRANCH ====="
    )

    if not spark.catalog.tableExists(
        GOLD_DIM_BRANCH
    ):

        spark.sql(
            f"""
            CREATE TABLE
                {GOLD_DIM_BRANCH}

            USING iceberg

            TBLPROPERTIES (
                'format-version' = '2'
            )

            AS

            SELECT
                branch_id,
                branch_name,
                address,
                city,
                state,
                country,

                current_timestamp()
                    AS gold_created_at,

                current_timestamp()
                    AS gold_updated_at

            FROM
                {SILVER_BRANCH}

            WHERE
                _is_deleted = false
            """
        )

        print(
            "DIM_BRANCH created."
        )

        return

    spark.sql(
        f"""
        MERGE INTO
            {GOLD_DIM_BRANCH} t

        USING (
            SELECT
                branch_id,
                branch_name,
                address,
                city,
                state,
                country

            FROM
                {SILVER_BRANCH}

            WHERE
                _is_deleted = false
        ) s

        ON
            t.branch_id = s.branch_id

        WHEN MATCHED

        THEN UPDATE SET
            t.branch_name =
                s.branch_name,

            t.address =
                s.address,

            t.city =
                s.city,

            t.state =
                s.state,

            t.country =
                s.country,

            t.gold_updated_at =
                current_timestamp()

        WHEN NOT MATCHED

        THEN INSERT (
            branch_id,
            branch_name,
            address,
            city,
            state,
            country,
            gold_created_at,
            gold_updated_at
        )

        VALUES (
            s.branch_id,
            s.branch_name,
            s.address,
            s.city,
            s.state,
            s.country,
            current_timestamp(),
            current_timestamp()
        )
        """
    )

    print(
        "DIM_BRANCH Type 1 load completed."
    )


# ============================================================
# 10. DIM_CHANNEL - TYPE 1
# ============================================================

def load_dim_channel():

    print(
        "===== LOADING DIM_CHANNEL ====="
    )

    if not spark.catalog.tableExists(
        GOLD_DIM_CHANNEL
    ):

        spark.sql(
            f"""
            CREATE TABLE
                {GOLD_DIM_CHANNEL}

            USING iceberg

            TBLPROPERTIES (
                'format-version' = '2'
            )

            AS

            SELECT
                channel_code,
                channel_name,

                current_timestamp()
                    AS gold_created_at,

                current_timestamp()
                    AS gold_updated_at

            FROM
                {SILVER_CHANNEL}

            WHERE
                _is_deleted = false
            """
        )

        print(
            "DIM_CHANNEL created."
        )

        return

    spark.sql(
        f"""
        MERGE INTO
            {GOLD_DIM_CHANNEL} t

        USING (
            SELECT
                channel_code,
                channel_name

            FROM
                {SILVER_CHANNEL}

            WHERE
                _is_deleted = false
        ) s

        ON
            t.channel_code =
            s.channel_code

        WHEN MATCHED

        THEN UPDATE SET
            t.channel_name =
                s.channel_name,

            t.gold_updated_at =
                current_timestamp()

        WHEN NOT MATCHED

        THEN INSERT (
            channel_code,
            channel_name,
            gold_created_at,
            gold_updated_at
        )

        VALUES (
            s.channel_code,
            s.channel_name,
            current_timestamp(),
            current_timestamp()
        )
        """
    )

    print(
        "DIM_CHANNEL Type 1 load completed."
    )


# ============================================================
# 11. DIM_TRANSACTION_TYPE - TYPE 1
# ============================================================

def load_dim_transaction_type():

    print(
        "===== LOADING DIM_TRANSACTION_TYPE ====="
    )

    if not spark.catalog.tableExists(
        GOLD_DIM_TRANSACTION_TYPE
    ):

        spark.sql(
            f"""
            CREATE TABLE
                {GOLD_DIM_TRANSACTION_TYPE}

            USING iceberg

            TBLPROPERTIES (
                'format-version' = '2'
            )

            AS

            SELECT
                txn_type_code,
                txn_type_description,

                current_timestamp()
                    AS gold_created_at,

                current_timestamp()
                    AS gold_updated_at

            FROM
                {SILVER_TRANSACTION_TYPE}

            WHERE
                _is_deleted = false
            """
        )

        print(
            "DIM_TRANSACTION_TYPE created."
        )

        return

    spark.sql(
        f"""
        MERGE INTO
            {GOLD_DIM_TRANSACTION_TYPE} t

        USING (
            SELECT
                txn_type_code,
                txn_type_description

            FROM
                {SILVER_TRANSACTION_TYPE}

            WHERE
                _is_deleted = false
        ) s

        ON
            t.txn_type_code =
            s.txn_type_code

        WHEN MATCHED

        THEN UPDATE SET
            t.txn_type_description =
                s.txn_type_description,

            t.gold_updated_at =
                current_timestamp()

        WHEN NOT MATCHED

        THEN INSERT (
            txn_type_code,
            txn_type_description,
            gold_created_at,
            gold_updated_at
        )

        VALUES (
            s.txn_type_code,
            s.txn_type_description,
            current_timestamp(),
            current_timestamp()
        )
        """
    )

    print(
        "DIM_TRANSACTION_TYPE Type 1 load completed."
    )


# ============================================================
# 12. DIM_LOAN - TYPE 1
# ============================================================

def load_dim_loan():

    print(
        "===== LOADING DIM_LOAN ====="
    )

    if not spark.catalog.tableExists(
        GOLD_DIM_LOAN
    ):

        spark.sql(
            f"""
            CREATE TABLE
                {GOLD_DIM_LOAN}

            USING iceberg

            TBLPROPERTIES (
                'format-version' = '2'
            )

            AS

            SELECT
                sha2(
                    CAST(loan_id AS STRING),
                    256
                ) AS loan_sk,

                loan_id,
                customer_id,
                loan_type,
                principal_amount,
                interest_rate,
                start_date,
                end_date,
                status,

                current_timestamp()
                    AS gold_created_at,

                current_timestamp()
                    AS gold_updated_at

            FROM
                {SILVER_LOAN}

            WHERE
                _is_deleted = false
            """
        )

        print(
            "DIM_LOAN created."
        )

        return

    spark.sql(
        f"""
        MERGE INTO
            {GOLD_DIM_LOAN} t

        USING (
            SELECT
                sha2(
                    CAST(loan_id AS STRING),
                    256
                ) AS loan_sk,

                loan_id,
                customer_id,
                loan_type,
                principal_amount,
                interest_rate,
                start_date,
                end_date,
                status

            FROM
                {SILVER_LOAN}

            WHERE
                _is_deleted = false
        ) s

        ON
            t.loan_id = s.loan_id

        WHEN MATCHED

        THEN UPDATE SET
            t.customer_id =
                s.customer_id,

            t.loan_type =
                s.loan_type,

            t.principal_amount =
                s.principal_amount,

            t.interest_rate =
                s.interest_rate,

            t.start_date =
                s.start_date,

            t.end_date =
                s.end_date,

            t.status =
                s.status,

            t.gold_updated_at =
                current_timestamp()

        WHEN NOT MATCHED

        THEN INSERT (
            loan_sk,
            loan_id,
            customer_id,
            loan_type,
            principal_amount,
            interest_rate,
            start_date,
            end_date,
            status,
            gold_created_at,
            gold_updated_at
        )

        VALUES (
            s.loan_sk,
            s.loan_id,
            s.customer_id,
            s.loan_type,
            s.principal_amount,
            s.interest_rate,
            s.start_date,
            s.end_date,
            s.status,
            current_timestamp(),
            current_timestamp()
        )
        """
    )

    print(
        "DIM_LOAN Type 1 load completed."
    )


# ============================================================
# 13. DIM_INVESTMENT - TYPE 1
# ============================================================

def load_dim_investment():

    print(
        "===== LOADING DIM_INVESTMENT ====="
    )

    if not spark.catalog.tableExists(
        GOLD_DIM_INVESTMENT
    ):

        spark.sql(
            f"""
            CREATE TABLE
                {GOLD_DIM_INVESTMENT}

            USING iceberg

            TBLPROPERTIES (
                'format-version' = '2'
            )

            AS

            SELECT
                sha2(
                    CAST(
                        investment_id AS STRING
                    ),
                    256
                ) AS investment_sk,

                investment_id,
                customer_id,
                investment_type,
                start_date,
                amount_invested,
                current_value,

                current_timestamp()
                    AS gold_created_at,

                current_timestamp()
                    AS gold_updated_at

            FROM
                {SILVER_INVESTMENT}

            WHERE
                _is_deleted = false
            """
        )

        print(
            "DIM_INVESTMENT created."
        )

        return

    spark.sql(
        f"""
        MERGE INTO
            {GOLD_DIM_INVESTMENT} t

        USING (
            SELECT
                sha2(
                    CAST(
                        investment_id AS STRING
                    ),
                    256
                ) AS investment_sk,

                investment_id,
                customer_id,
                investment_type,
                start_date,
                amount_invested,
                current_value

            FROM
                {SILVER_INVESTMENT}

            WHERE
                _is_deleted = false
        ) s

        ON
            t.investment_id =
            s.investment_id

        WHEN MATCHED

        THEN UPDATE SET
            t.customer_id =
                s.customer_id,

            t.investment_type =
                s.investment_type,

            t.start_date =
                s.start_date,

            t.amount_invested =
                s.amount_invested,

            t.current_value =
                s.current_value,

            t.gold_updated_at =
                current_timestamp()

        WHEN NOT MATCHED

        THEN INSERT (
            investment_sk,
            investment_id,
            customer_id,
            investment_type,
            start_date,
            amount_invested,
            current_value,
            gold_created_at,
            gold_updated_at
        )

        VALUES (
            s.investment_sk,
            s.investment_id,
            s.customer_id,
            s.investment_type,
            s.start_date,
            s.amount_invested,
            s.current_value,
            current_timestamp(),
            current_timestamp()
        )
        """
    )

    print(
        "DIM_INVESTMENT Type 1 load completed."
    )


# ============================================================
# 14. FACT_TRANSACTION(#Point-in-time join)
# ============================================================

def load_fact_transaction():

    print(
        "===== LOADING FACT_TRANSACTION ====="
    )

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW
            fact_transaction_source

        AS

        SELECT
            txn.txn_id,

            account.account_sk,

            customer.customer_sk,

            account.branch_id,

            date_dim.date_id,

            txn.channel_code,

            txn.txn_type_code,

            txn.txn_timestamp,

            txn.txn_amount,

            txn.currency_code,

            txn.status
                AS transaction_status,

            txn.reference_number,

            CAST(1 AS BIGINT)
                AS transaction_count

        FROM
            {SILVER_TRANSACTION} txn

        INNER JOIN
            {GOLD_DIM_ACCOUNT} account

            ON txn.account_id =                            
               account.account_id

            AND txn.txn_timestamp >=
                account.effective_from

            AND (
                account.effective_to IS NULL

                OR txn.txn_timestamp <
                   account.effective_to
            )

        INNER JOIN
            {GOLD_DIM_CUSTOMER} customer

            ON account.customer_id =
               customer.customer_id

            AND txn.txn_timestamp >=
                customer.effective_from

            AND (
                customer.effective_to IS NULL

                OR txn.txn_timestamp <
                   customer.effective_to
            )

        INNER JOIN
            {GOLD_DIM_DATE} date_dim

            ON to_date(
                txn.txn_timestamp
            ) = date_dim.full_date

        INNER JOIN
            {GOLD_DIM_CHANNEL} channel

            ON txn.channel_code =
               channel.channel_code

        INNER JOIN
            {GOLD_DIM_TRANSACTION_TYPE} txn_type

            ON txn.txn_type_code =
               txn_type.txn_type_code

        WHERE
            txn._is_deleted = false
        """
    )

    if not spark.catalog.tableExists(
        GOLD_FACT_TRANSACTION
    ):

        spark.sql(
            f"""
            CREATE TABLE
                {GOLD_FACT_TRANSACTION}

            USING iceberg

            TBLPROPERTIES (
                'format-version' = '2'
            )

            AS

            SELECT
                txn_id,
                account_sk,
                customer_sk,
                branch_id,
                date_id,
                channel_code,
                txn_type_code,
                txn_timestamp,
                txn_amount,
                currency_code,
                transaction_status,
                reference_number,
                transaction_count,

                current_timestamp()
                    AS gold_created_at,

                current_timestamp()
                    AS gold_updated_at

            FROM
                fact_transaction_source
            """
        )

        print(
            "FACT_TRANSACTION created."
        )

        return

    spark.sql(
        f"""
        MERGE INTO
            {GOLD_FACT_TRANSACTION} t

        USING
            fact_transaction_source s

        ON
            t.txn_id = s.txn_id

        WHEN MATCHED
        AND s.txn_timestamp >=
            t.txn_timestamp

        THEN UPDATE SET
            t.account_sk =
                s.account_sk,

            t.customer_sk =
                s.customer_sk,

            t.branch_id =
                s.branch_id,

            t.date_id =
                s.date_id,

            t.channel_code =
                s.channel_code,

            t.txn_type_code =
                s.txn_type_code,

            t.txn_timestamp =
                s.txn_timestamp,

            t.txn_amount =
                s.txn_amount,

            t.currency_code =
                s.currency_code,

            t.transaction_status =
                s.transaction_status,

            t.reference_number =
                s.reference_number,

            t.transaction_count =
                s.transaction_count,

            t.gold_updated_at =
                current_timestamp()

        WHEN NOT MATCHED

        THEN INSERT (
            txn_id,
            account_sk,
            customer_sk,
            branch_id,
            date_id,
            channel_code,
            txn_type_code,
            txn_timestamp,
            txn_amount,
            currency_code,
            transaction_status,
            reference_number,
            transaction_count,
            gold_created_at,
            gold_updated_at
        )

        VALUES (
            s.txn_id,
            s.account_sk,
            s.customer_sk,
            s.branch_id,
            s.date_id,
            s.channel_code,
            s.txn_type_code,
            s.txn_timestamp,
            s.txn_amount,
            s.currency_code,
            s.transaction_status,
            s.reference_number,
            s.transaction_count,
            current_timestamp(),
            current_timestamp()
        )
        """
    )

    print(
        "FACT_TRANSACTION load completed."
    )


# ============================================================
# 15. FACT_LOAN_PAYMENT
# ============================================================

def load_fact_loan_payment():

    print(
        "===== LOADING FACT_LOAN_PAYMENT ====="
    )

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW
            fact_loan_payment_source

        AS

        SELECT
            payment.payment_id,

            loan.loan_sk,

            customer.customer_sk,

            date_dim.date_id,

            payment.payment_timestamp,

            payment.payment_amount,

            payment.payment_status,

            CAST(1 AS BIGINT)
                AS payment_count

        FROM
            {SILVER_LOAN_PAYMENT} payment

        INNER JOIN
            {GOLD_DIM_LOAN} loan

            ON payment.loan_id =
               loan.loan_id

        INNER JOIN
            {GOLD_DIM_CUSTOMER} customer

            ON loan.customer_id =
               customer.customer_id

            AND payment.payment_timestamp >=
                customer.effective_from

            AND (
                customer.effective_to IS NULL

                OR payment.payment_timestamp <
                   customer.effective_to
            )

        INNER JOIN
            {GOLD_DIM_DATE} date_dim

            ON to_date(
                payment.payment_timestamp
            ) = date_dim.full_date

        WHERE
            payment._is_deleted = false
        """
    )

    if not spark.catalog.tableExists(
        GOLD_FACT_LOAN_PAYMENT
    ):

        spark.sql(
            f"""
            CREATE TABLE
                {GOLD_FACT_LOAN_PAYMENT}

            USING iceberg

            TBLPROPERTIES (
                'format-version' = '2'
            )

            AS

            SELECT
                payment_id,
                loan_sk,
                customer_sk,
                date_id,
                payment_timestamp,
                payment_amount,
                payment_status,
                payment_count,

                current_timestamp()
                    AS gold_created_at,

                current_timestamp()
                    AS gold_updated_at

            FROM
                fact_loan_payment_source
            """
        )

        print(
            "FACT_LOAN_PAYMENT created."
        )

        return

    spark.sql(
        f"""
        MERGE INTO
            {GOLD_FACT_LOAN_PAYMENT} t

        USING
            fact_loan_payment_source s

        ON
            t.payment_id =
            s.payment_id

        WHEN MATCHED
        AND s.payment_timestamp >=
            t.payment_timestamp

        THEN UPDATE SET
            t.loan_sk =
                s.loan_sk,

            t.customer_sk =
                s.customer_sk,

            t.date_id =
                s.date_id,

            t.payment_timestamp =
                s.payment_timestamp,

            t.payment_amount =
                s.payment_amount,

            t.payment_status =
                s.payment_status,

            t.payment_count =
                s.payment_count,

            t.gold_updated_at =
                current_timestamp()

        WHEN NOT MATCHED

        THEN INSERT (
            payment_id,
            loan_sk,
            customer_sk,
            date_id,
            payment_timestamp,
            payment_amount,
            payment_status,
            payment_count,
            gold_created_at,
            gold_updated_at
        )

        VALUES (
            s.payment_id,
            s.loan_sk,
            s.customer_sk,
            s.date_id,
            s.payment_timestamp,
            s.payment_amount,
            s.payment_status,
            s.payment_count,
            current_timestamp(),
            current_timestamp()
        )
        """
    )

    print(
        "FACT_LOAN_PAYMENT load completed."
    )


# ============================================================
# 16. FACT_INVESTMENT_TRANSACTION
# ============================================================

def load_fact_investment_transaction():

    print(
        "===== LOADING FACT_INVESTMENT_TRANSACTION ====="
    )

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW
            fact_investment_transaction_source

        AS

        SELECT
            txn.inv_txn_id,

            investment.investment_sk,

            customer.customer_sk,

            date_dim.date_id,

            txn.txn_timestamp,

            txn.txn_type,

            txn.txn_amount,

            txn.units,

            txn.price_per_unit,

            CAST(1 AS BIGINT)
                AS investment_transaction_count

        FROM
            {SILVER_INVESTMENT_TRANSACTION} txn

        INNER JOIN
            {GOLD_DIM_INVESTMENT} investment

            ON txn.investment_id =
               investment.investment_id

        INNER JOIN
            {GOLD_DIM_CUSTOMER} customer

            ON investment.customer_id =
               customer.customer_id

            AND txn.txn_timestamp >=
                customer.effective_from

            AND (
                customer.effective_to IS NULL

                OR txn.txn_timestamp <
                   customer.effective_to
            )

        INNER JOIN
            {GOLD_DIM_DATE} date_dim

            ON to_date(
                txn.txn_timestamp
            ) = date_dim.full_date

        WHERE
            txn._is_deleted = false
        """
    )

    if not spark.catalog.tableExists(
        GOLD_FACT_INVESTMENT_TRANSACTION
    ):

        spark.sql(
            f"""
            CREATE TABLE
                {GOLD_FACT_INVESTMENT_TRANSACTION}

            USING iceberg

            TBLPROPERTIES (
                'format-version' = '2'
            )

            AS

            SELECT
                inv_txn_id,
                investment_sk,
                customer_sk,
                date_id,
                txn_timestamp,
                txn_type,
                txn_amount,
                units,
                price_per_unit,
                investment_transaction_count,

                current_timestamp()
                    AS gold_created_at,

                current_timestamp()
                    AS gold_updated_at

            FROM
                fact_investment_transaction_source
            """
        )

        print(
            "FACT_INVESTMENT_TRANSACTION created."
        )

        return

    spark.sql(
        f"""
        MERGE INTO
            {GOLD_FACT_INVESTMENT_TRANSACTION} t

        USING
            fact_investment_transaction_source s

        ON
            t.inv_txn_id =
            s.inv_txn_id

        WHEN MATCHED
        AND s.txn_timestamp >=
            t.txn_timestamp

        THEN UPDATE SET
            t.investment_sk =
                s.investment_sk,

            t.customer_sk =
                s.customer_sk,

            t.date_id =
                s.date_id,

            t.txn_timestamp =
                s.txn_timestamp,

            t.txn_type =
                s.txn_type,

            t.txn_amount =
                s.txn_amount,

            t.units =
                s.units,

            t.price_per_unit =
                s.price_per_unit,

            t.investment_transaction_count =
                s.investment_transaction_count,

            t.gold_updated_at =
                current_timestamp()

        WHEN NOT MATCHED

        THEN INSERT (
            inv_txn_id,
            investment_sk,
            customer_sk,
            date_id,
            txn_timestamp,
            txn_type,
            txn_amount,
            units,
            price_per_unit,
            investment_transaction_count,
            gold_created_at,
            gold_updated_at
        )

        VALUES (
            s.inv_txn_id,
            s.investment_sk,
            s.customer_sk,
            s.date_id,
            s.txn_timestamp,
            s.txn_type,
            s.txn_amount,
            s.units,
            s.price_per_unit,
            s.investment_transaction_count,
            current_timestamp(),
            current_timestamp()
        )
        """
    )

    print(
        "FACT_INVESTMENT_TRANSACTION load completed."
    )


# ============================================================
# 17. GOLD VALIDATION
# ============================================================

def validate_gold():

    print(
        "===== VALIDATING GOLD TABLES ====="
    )


    # --------------------------------------------------------
    # ONE CURRENT CUSTOMER VERSION
    # --------------------------------------------------------

    duplicate_customer_current = (
        spark.sql(
            f"""
            SELECT
                customer_id

            FROM
                {GOLD_DIM_CUSTOMER}

            WHERE
                is_current = true

            GROUP BY
                customer_id

            HAVING
                COUNT(*) > 1
            """
        )
        .count()
    )

    if duplicate_customer_current > 0:

        raise RuntimeError(
            "DIM_CUSTOMER has multiple "
            "current versions for a customer."
        )


    # --------------------------------------------------------
    # ONE CURRENT ACCOUNT VERSION
    # --------------------------------------------------------

    duplicate_account_current = (
        spark.sql(
            f"""
            SELECT
                account_id

            FROM
                {GOLD_DIM_ACCOUNT}

            WHERE
                is_current = true

            GROUP BY
                account_id

            HAVING
                COUNT(*) > 1
            """
        )
        .count()
    )

    if duplicate_account_current > 0:

        raise RuntimeError(
            "DIM_ACCOUNT has multiple "
            "current versions for an account."
        )


    # --------------------------------------------------------
    # UNIQUE TRANSACTION KEYS
    # --------------------------------------------------------

    fact_key_checks = [
        (
            GOLD_FACT_TRANSACTION,
            "txn_id"
        ),
        (
            GOLD_FACT_LOAN_PAYMENT,
            "payment_id"
        ),
        (
            GOLD_FACT_INVESTMENT_TRANSACTION,
            "inv_txn_id"
        )
    ]

    for (
        fact_table,
        fact_key
    ) in fact_key_checks:

        duplicate_count = (
            spark.sql(
                f"""
                SELECT
                    {fact_key}

                FROM
                    {fact_table}

                GROUP BY
                    {fact_key}

                HAVING
                    COUNT(*) > 1
                """
            )
            .count()
        )

        if duplicate_count > 0:

            raise RuntimeError(
                f"{fact_table} contains "
                f"duplicate {fact_key} values."
            )


    # --------------------------------------------------------
    # DISPLAY TABLE COUNTS
    # --------------------------------------------------------

    gold_tables = [
        GOLD_DIM_DATE,
        GOLD_DIM_CUSTOMER,
        GOLD_DIM_ACCOUNT,
        GOLD_DIM_BRANCH,
        GOLD_DIM_CHANNEL,
        GOLD_DIM_TRANSACTION_TYPE,
        GOLD_DIM_LOAN,
        GOLD_DIM_INVESTMENT,
        GOLD_FACT_TRANSACTION,
        GOLD_FACT_LOAN_PAYMENT,
        GOLD_FACT_INVESTMENT_TRANSACTION
    ]

    for table_name in gold_tables:

        record_count = (
            spark.table(
                table_name
            )
            .count()
        )

        print(
            f"{table_name}: "
            f"{record_count} records"
        )

    print(
        "Gold validation passed."
    )


# ============================================================
# 18. MAIN PIPELINE
# ============================================================

try:

    print(
        "================================================"
    )

    print(
        "BANKING SILVER TO GOLD PIPELINE STARTED"
    )

    print(
        "================================================"
    )


    # --------------------------------------------------------
    # DATABASE
    # --------------------------------------------------------

    create_gold_database()


    # --------------------------------------------------------
    # DIMENSIONS FIRST
    # --------------------------------------------------------

    build_dim_date()

    load_dim_customer()

    load_dim_account()

    load_dim_branch()

    load_dim_channel()

    load_dim_transaction_type()

    load_dim_loan()

    load_dim_investment()


    # --------------------------------------------------------
    # FACTS AFTER DIMENSIONS
    # --------------------------------------------------------

    load_fact_transaction()

    load_fact_loan_payment()

    load_fact_investment_transaction()


    # --------------------------------------------------------
    # VALIDATION
    # --------------------------------------------------------

    validate_gold()


    print(
        "================================================"
    )

    print(
        "BANKING SILVER TO GOLD PIPELINE COMPLETED"
    )

    print(
        "================================================"
    )


except Exception as error:

    print(
        "================================================"
    )

    print(
        "SILVER TO GOLD PIPELINE FAILED"
    )

    print(
        str(error)
    )

    traceback.print_exc()

    print(
        "================================================"
    )

    raise


finally:

    spark.stop()
from pyspark.sql import functions as F

METADATA_COLUMNS = [
    "_ingestion_timestamp",
    "_source_file",
    "_source_path",
    "_source_system"
]

BUSINESS_KEY = [
    "beneficiary_id",
    "claim_id",
    "segment_id"
]


def clean_text(column_name):
    value = F.trim(F.col(column_name))

    return F.when(
        F.length(value) > 0, value
    ).otherwise(F.lit(None))


def parse_date(column_name):
    return F.expr(
        f"CAST(TRY_TO_TIMESTAMP("
        f"TRIM({column_name}), 'yyyyMMdd') AS DATE)"
    )


def transform_claims(df):

    metadata = [
        c for c in METADATA_COLUMNS
        if c in df.columns
    ]

    cleaned = df.select(
        clean_text("DESYNPUF_ID").alias("beneficiary_id"),
        clean_text("CLM_ID").alias("claim_id"),

        F.expr(
            "TRY_CAST(SEGMENT AS INT)"
        ).alias("segment_id"),

        clean_text("PRVDR_NUM").alias("provider_id"),

        parse_date("CLM_FROM_DT").alias("claim_start_date"),
        parse_date("CLM_THRU_DT").alias("claim_end_date"),

        F.expr(
            "TRY_CAST(CLM_PMT_AMT AS DECIMAL(18,2))"
        ).alias("claim_payment_amount"),

        parse_date("CLM_ADMSN_DT").alias("admission_date"),
        parse_date("NCH_BENE_DSCHRG_DT").alias("discharge_date"),

        F.expr(
            "TRY_CAST(CLM_UTLZTN_DAY_CNT AS INT)"
        ).alias("utilization_days"),

        clean_text("CLM_DRG_CD").alias("drg_code"),

        (
            (
                clean_text("CLM_FROM_DT").isNotNull()
                & parse_date("CLM_FROM_DT").isNull()
            )
            |
            (
                clean_text("CLM_THRU_DT").isNotNull()
                & parse_date("CLM_THRU_DT").isNull()
            )
        ).alias("has_malformed_claim_dates"),

        *metadata
    )

    return cleaned

def enrich_claims(df):

    missing_dates = (
        F.col("claim_start_date").isNull()
        | F.col("claim_end_date").isNull()
    )

    invalid_date_range = (
        F.col("claim_end_date")
        < F.col("claim_start_date")
    )

    stay_days = F.datediff(
        F.col("discharge_date"),
        F.col("admission_date")
    )

    return (
        df

        .withColumn(
            "length_of_stay_days",
            F.when(stay_days >= 0, stay_days)
        )

        .withColumn(
            "claim_year",
            F.year("claim_start_date")
        )

        .withColumn(
            "claim_month",
            F.month("claim_start_date")
        )

        .withColumn(
            "is_negative_payment",
            F.coalesce(
                F.col("claim_payment_amount") < 0,
                F.lit(False)
            )
        )

        .withColumn(
            "has_missing_claim_dates",
            missing_dates
        )

        .withColumn(
            "dq_status",
            F.when(
                F.col("claim_id").isNull()
                | F.col("beneficiary_id").isNull()
                | F.col("provider_id").isNull()
                | F.col("segment_id").isNull()
                | (~F.col("segment_id").isin(1, 2))
                | F.col("claim_payment_amount").isNull()
                | F.col("has_malformed_claim_dates")
                | invalid_date_range,
                F.lit("REVIEW_REQUIRED")
            )

            .when(
                (F.col("segment_id") == 2)
                & F.col("claim_start_date").isNull()
                & F.col("claim_end_date").isNull(),
                F.lit("SEGMENT_2_MISSING_DATES")
            )

            .when(
                missing_dates,
                F.lit("REVIEW_REQUIRED")
            )

            .otherwise(F.lit("PASS"))
        )
    )  
import pytest

from datetime import date
from decimal import Decimal

from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

from claims_transforms import (
    transform_claims,
    enrich_claims
)


@pytest.fixture(scope="session")
def spark_session():
    return DatabricksSession.builder.getOrCreate()


SOURCE_SCHEMA = """
    DESYNPUF_ID STRING,
    CLM_ID STRING,
    SEGMENT STRING,
    PRVDR_NUM STRING,
    CLM_FROM_DT STRING,
    CLM_THRU_DT STRING,
    CLM_PMT_AMT STRING,
    CLM_ADMSN_DT STRING,
    NCH_BENE_DSCHRG_DT STRING,
    CLM_UTLZTN_DAY_CNT STRING,
    CLM_DRG_CD STRING
"""


def make_claim(spark_session, **overrides):

    record = {
        "DESYNPUF_ID": "000123ABC",
        "CLM_ID": "10001",
        "SEGMENT": "1",
        "PRVDR_NUM": "0100AB",
        "CLM_FROM_DT": "20090101",
        "CLM_THRU_DT": "20090105",
        "CLM_PMT_AMT": "5000.25",
        "CLM_ADMSN_DT": "20090101",
        "NCH_BENE_DSCHRG_DT": "20090105",
        "CLM_UTLZTN_DAY_CNT": "4",
        "CLM_DRG_CD": "001"
    }

    record.update(overrides)

    return spark_session.createDataFrame(
        [record],
        schema=SOURCE_SCHEMA
    )

def test_valid_claim_transformation(spark_session):

    source_df = make_claim(spark_session)

    result = enrich_claims(
        transform_claims(source_df)
    ).first()

    assert result["beneficiary_id"] == "000123ABC"

    assert result["provider_id"] == "0100AB"

    assert result["segment_id"] == 1

    assert result["claim_start_date"] == date(2009, 1, 1)

    assert result["claim_payment_amount"] == Decimal("5000.25")

    assert result["length_of_stay_days"] == 4

    assert result["claim_year"] == 2009

    assert result["claim_month"] == 1

    assert result["dq_status"] == "PASS"

@pytest.mark.parametrize(
    "overrides, expected_status, negative, malformed",
    [
        (
            {
                "CLM_PMT_AMT": "-100.00"
            },
            "PASS",
            True,
            False
        ),
        (
            {
                "SEGMENT": "2",
                "CLM_FROM_DT": None,
                "CLM_THRU_DT": None
            },
            "SEGMENT_2_MISSING_DATES",
            False,
            False
        ),
        (
            {
                "CLM_FROM_DT": "invalid_date"
            },
            "REVIEW_REQUIRED",
            False,
            True
        ),
        (
            {
                "CLM_PMT_AMT": None
            },
            "REVIEW_REQUIRED",
            False,
            False
        ),
        (
            {
                "CLM_THRU_DT": "20081231"
            },
            "REVIEW_REQUIRED",
            False,
            False
        )
    ]
)
def test_claim_edge_cases(
    spark_session,
    overrides,
    expected_status,
    negative,
    malformed
):

    source_df = make_claim(
        spark_session,
        **overrides
    )

    result = enrich_claims(
        transform_claims(source_df)
    ).first()

    assert result["dq_status"] == expected_status

    assert result["is_negative_payment"] == negative

    assert result["has_malformed_claim_dates"] == malformed

def test_medallion_integration(spark_session):

    bronze = spark_session.table(
        "workspace.bronze.claims_raw"
    )

    silver = spark_session.table(
        "workspace.silver.claims_clean"
    )

    bronze_metrics = bronze.agg(
        F.count("*").alias("records"),
        F.sum(
            F.expr(
                "TRY_CAST(CLM_PMT_AMT AS DECIMAL(18,2))"
            )
        ).alias("payment")
    ).first()

    silver_metrics = silver.agg(
        F.count("*").alias("records"),
        F.sum("claim_payment_amount").alias("payment")
    ).first()

    assert bronze_metrics["records"] > 0

    assert (
        bronze_metrics["records"]
        == silver_metrics["records"]
    )

    assert bronze_metrics["payment"] is not None

    assert (
        bronze_metrics["payment"]
        == silver_metrics["payment"]
    )

    gold_tables = [
        "workspace.gold.monthly_claims_summary",
        "workspace.gold.provider_claims_summary"
    ]

    for table_name in gold_tables:

        gold = spark_session.table(table_name)

        gold_metrics = gold.agg(
            F.sum("total_claim_segments").alias("records"),
            F.sum("total_recorded_payment").alias("payment")
        ).first()

        assert (
            gold_metrics["records"]
            == silver_metrics["records"]
        )

        assert (
            gold_metrics["payment"]
            == silver_metrics["payment"]
        )
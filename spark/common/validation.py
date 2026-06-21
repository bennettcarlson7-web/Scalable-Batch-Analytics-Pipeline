from typing import Dict, List
from pyspark.sql import DataFrame, functions as F

def validate_events(df: DataFrame) -> Dict:
    checks: List[Dict] = []

    total = df.count()
    checks.append({"name": "row_count_positive", "passed": total > 0, "value": total})

    duplicate_count = (
        df.groupBy("event_id").count().filter(F.col("count") > 1).count()
    )
    checks.append({
        "name": "event_id_unique",
        "passed": duplicate_count == 0,
        "value": duplicate_count,
    })

    null_key_count = df.filter(F.col("event_id").isNull() | F.col("user_id").isNull()).count()
    checks.append({
        "name": "required_keys_not_null",
        "passed": null_key_count == 0,
        "value": null_key_count,
    })

    invalid_amount_count = df.filter(F.col("amount") < 0).count()
    checks.append({
        "name": "amount_non_negative",
        "passed": invalid_amount_count == 0,
        "value": invalid_amount_count,
    })

    allowed = ["purchase", "view", "signup"]
    invalid_type_count = df.filter(~F.col("event_type").isin(allowed)).count()
    checks.append({
        "name": "event_type_allowed",
        "passed": invalid_type_count == 0,
        "value": invalid_type_count,
    })

    return {
        "passed": all(c["passed"] for c in checks),
        "row_count": total,
        "checks": checks,
    }

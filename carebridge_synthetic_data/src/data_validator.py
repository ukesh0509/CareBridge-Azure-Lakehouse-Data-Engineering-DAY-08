"""Data validation utilities for CareBridge ingestion."""

from datetime import datetime
import math


def validate_records(records, business_key, watermark_column=None):
    """Validate business keys and optional watermark values."""

    valid_records = []
    rejected_records = []
    seen_keys = set()

    for row_number, record in enumerate(records, start=1):
        if not isinstance(record, dict):
            raise ValueError(
                f"Record {row_number} must be a dictionary."
            )

        if business_key not in record:
            raise ValueError(
                f"Business key column '{business_key}' is missing."
            )

        if watermark_column and watermark_column not in record:
            raise ValueError(
                f"Watermark column '{watermark_column}' is missing."
            )

        reasons = []

        key = record.get(business_key)

        if key is None or not str(key).strip():
            reasons.append("Missing business key")
        else:
            normalized_key = str(key).strip()

            if normalized_key in seen_keys:
                reasons.append("Duplicate business key")
            else:
                seen_keys.add(normalized_key)

        if watermark_column:
            watermark = record.get(watermark_column)

            if watermark is None or not str(watermark).strip():
                reasons.append("Missing watermark value")
            else:
                value = str(watermark).strip()

                try:
                    numeric_value = float(value)

                    if not math.isfinite(numeric_value):
                        raise ValueError("Non-finite watermark")

                except ValueError:
                    try:
                        datetime.fromisoformat(
                            value.replace("Z", "+00:00")
                        )
                    except ValueError:
                        reasons.append("Invalid watermark value")

        if reasons:
            rejected_records.append({
                "row_number": row_number,
                "record": record,
                "rejection_reasons": reasons
            })
        else:
            valid_records.append(record)

    return valid_records, rejected_records

from pyspark.sql import functions as F

def init_error_reason(df):
    return df.withColumn(
        "error_reason",
        F.array().cast("array<string>")
    )

def append_error(df, errors):
    empty_array = F.array().cast("array<string>")

    old_errors = F.coalesce(
        F.col("error_reason"),
        empty_array
    )

    new_errors = F.coalesce(
        errors,
        empty_array
    )

    return df.withColumn(
        "error_reason",
        F.array_distinct(
            F.concat(old_errors, new_errors)
        )
    )
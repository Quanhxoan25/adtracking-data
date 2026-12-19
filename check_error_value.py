import os 
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys

spark = (
    SparkSession
    .builder
    .appName("Testing")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

path = "/home/anhnq/projects/ETL pipeline log/raw"
df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .option("recursiveFileLookup", "true")
    .csv(path)
)


def labeling_fullPath(col):
    full_path_value = F.trim(F.col(col))

    label = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
    top_level_domain = r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?"
    host_name = rf"(?:{label}\.)+{top_level_domain}.?"
    method = r"(?:https?://)?"

    port = r"(?::[0-9]{1,5})?"

    domain_pattern_only = rf"^{method}{host_name}{port}/?$"

    path_char = (
            r"(?:[a-zA-Z0-9._~!$&'()*+,;=:@?-]"
            r"|%[0-9a-fA-F]{2})"
    )

    query_char = r"[^\s]"

    full_path_pattern = rf"^{method}{host_name}{port}/{path_char}+(?:/{path_char}+)*/?(?:\?{query_char}*)?$"

    return (
        F.when(
            full_path_value.isNull(),
            "MISSING"
        )
        .when(
            full_path_value.rlike(domain_pattern_only),
            "DOMAIN_ONLY"
        )
        .when(
            full_path_value.rlike(full_path_pattern),
            "DOMAIN_WITH_PATH"
        )
        .otherwise("INVALID")
    )



df_schema_fixed =  (
	df
    .withColumn("dt_raw", F.col("dt"))
    .withColumn("cookie_raw", F.col("cookietime"))
    .withColumn("clickOrView_raw", F.col("clickOrView"))
	
    .withColumn("dt", F.col("dt").cast("timestamp"))
	.withColumn("cookietime", F.col("cookietime").cast("timestamp"))
	.withColumn("clickOrView", F.col("clickOrView").cast("int"))

    .withColumn(
        "fullPath_status",
        labeling_fullPath("fullPath")
    )
)

def checking_valid_full_path(df):
    def has_error(error_code):
        return F.coalesce(
            F.array_contains(
                F.col("error_reason"),
                error_code
            ),
            F.lit(False)
        )
    
    domain_missing = has_error("domain_missing")
    domain_invalid = has_error("domain_invalid_format")

    path_missing = has_error("path_missing")
    path_invalid = has_error("path_invalid_format")

    domain_valid = ~(domain_missing | domain_invalid)

    path_valid = ~(path_missing | path_invalid)

    full_path_type = F.col("fullPath_status")

    domain_value = F.trim(F.col("domain"))

    full_path_domain = F.when(
        F.col("fullPath_status") == "DOMAIN_ONLY",
        F.trim(F.col("fullPath"))
    )

    domain_mismatch = (
        domain_valid &
        (full_path_type == "DOMAIN_ONLY") &
        (domain_value != full_path_domain)
    )

    full_path_value = F.when(
        F.col("fullPath_status") == "DOMAIN_WITH_PATH",
        F.trim(F.col("fullPath"))
    )

    path_value = F.trim(F.col("path"))

    path_mismatch = (
        path_valid &
        (full_path_type == "DOMAIN_WITH_PATH") & 
        (path_value != full_path_value)
    )

    local_file_path = (
        domain_missing &
        path_valid & 
        path_value.rlike(r"(?i)^/?[a-z]:[/\\]") &
        (full_path_type == "MISSING")
    )

    # relationship_status = (
    #     F.when(
    #         domain_missing &
    #         path_missing &
    #         (full_path_type == "MISSING"),
    #         "ALL_FIELDS_MISSING"
    #     )
    #     .when(
    #         domain_missing & path_missing,
    #         "SOURCE_FIELDS_MISSING"
    #     ).when(
    #         local_file_path,
    #         "LOCAL_FILE_PATH"
    #     )
    #     .when(
    #         full_path_type == "MISSING",
    #         "FULL_PATH_MISSING"
    #     )
    #     .when(
    #         full_path_type == "INVALID",
    #         "FULL_PATH_INVALID"
    #     ).when(
    #         domain_mismatch,
    #         "DOMAIN_MISMATCH"
    #     )
    #     .when(
    #         path_mismatch,
    #         "PATH_MISMATCH"
    #     )
    #     .when(
    #         full_path_type == "DOMAIN_ONLY",
    #         F.when(
    #             path_valid,
    #             "DOMAIN_MATCH_PATH_NOT_INCLUDED"
    #         ).otherwise(
    #             "DOMAIN_ONLY_MATCHED"
    #         )   
    #     )
    #     .when(
    #         (full_path_type == "DOMAIN_WITH_PATH") & path_missing,
    #         "FULLPATH_HAS_PATH_BUT_SOURCE_PATH_MISSING"
    #     ).when(
    #         full_path_type == "DOMAIN_WITH_PATH",
    #         "DOMAIN_PATH_MATCHED"
    #     )
    #     .otherwise(
    #         "UNCLASSIFIED"
    #     )
    # )

    relationship_errors = F.filter(
        F.array(
            F.when(
                domain_mismatch,
                F.lit("full_path_domain_mismatch")
            ),
            F.when(
                path_mismatch,
                F.lit("full_path_path_mismatch")
            ),
            F.when(
                local_file_path,
                F.lit("local_file_path")
            )
        ),
        lambda x: x.isNotNull()
    )

    empty_errors = F.from_json(
        F.lit("[]"),
        "array<string>"
    )

    existing_errors = F.coalesce(
        F.col("error_reason"),
        empty_errors
    )
    
    return df.withColumn(
            "error_reason",
            F.array_distinct(
                F.concat(
                    existing_errors,
                    relationship_errors
                )
            )
    )


df_schema_fixed = checking_valid_full_path(df_schema_fixed)
df_schema_fixed.show(10, truncate=False)
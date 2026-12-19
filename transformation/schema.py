from pyspark.sql import functions as F
from quality.rules import checking_sentinel_value

def labeling_fullPath(col):
    full_path_value = F.trim(F.col(col))

    label = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
    top_level_domain = r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?"
    host_name = rf"(?:{label}\.)+{top_level_domain}[/.]??"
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

def schema_fixed(df):
    return (
        df
        .withColumn("dt_raw", F.col("dt"))
        .withColumn("cookie_raw", F.col("cookietime"))
        .withColumn("clickOrView_raw", F.col("clickOrView"))
        
        .withColumn("dt", F.col("dt").cast("timestamp"))
        .withColumn("cookietime", F.col("cookietime").cast("timestamp"))
        .withColumn("clickOrView", F.col("clickOrView").cast("int"))

        .withColumn(
            "extra_status", 
            F.when(
                F.col("extra").isNull(), 
                "NULL"
            ).when(
                F.trim(F.col("extra")) == "",
                "EMPTY"
            ).when(
                checking_sentinel_value("extra") == "-1",
                "SENTINEL"
            )
            .otherwise("ENCODE")
        )
        .withColumn(
                "fullPath_status",
                labeling_fullPath("fullPath")
        )
    )

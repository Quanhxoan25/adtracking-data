import os 
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
from pyspark.sql.types import StringType, StructType, StructField, BooleanType
from error.error_handler import init_error_reason
from transformation.domain import checking_valid_domain
from transformation.path import checking_valid_path
from transformation.fullPath import checking_valid_full_path
from transformation.id import (
    checking_valid_guid,
    checking_valid_domain_guid,
    checking_valid_pageloadId,
)
from transformation.ip import checking_valid_ip
from transformation.extra import decoding, extra_classify
from transformation.schema import schema_fixed

spark = (
    SparkSession
    .builder
    .appName("Testing")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

path = "/home/anhnq/projects/ETL pipeline log/raw"
output_path = "/home/anhnq/projects/ETL pipeline log/errors"
os.makedirs(output_path, exist_ok=True)
df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .option("recursiveFileLookup", "true")
    .csv(path)
)

def run_pipeline(df):
    # error_reason must be initialized once, before any validation function.
    df = init_error_reason(df)
    df = schema_fixed(df)

    # Independent field-level validation.
    df = checking_valid_domain(df)
    df = checking_valid_path(df)
    df = checking_valid_guid(df)
    df = checking_valid_domain_guid(df)
    df = checking_valid_pageloadId(df)
    df = checking_valid_ip(df)

    # Decode/classify extra. These functions add columns, not error codes.
    df = decoding(df)
    df = extra_classify(df)

    # Relationship validation must run after domain/path validation because it
    # reads their error codes from error_reason.
    df = checking_valid_full_path(df)
    return df

df = run_pipeline(df)

full_path_errors = ["full_path_domain_mismatch", "full_path_path_mismatch", 
                "local_file_path", "full_path_missing", "full_path_invalid_format"]

domain_errors = ["domain_missing", "domain_sentinels"  "domain_invalid_format"]
domain_guid_errors = ["domain_guid_missing", "domain_guid_sentinels"  "domain_guid_invalid_format"]
guid_errors = ["guid_missing", "guid_sentinels"  "guid_invalid_format"]
ip_errors = ["ip_missing", "ip_sentinels"  "ip_invalid_format"]
pageloadId_errors = ["pageloadId_missing", "pageloadId_sentinels"  "pageloadId_invalid_format"]
path_errors = ["path_missing", "path_invalid_format"]

error_export_df = (
    df
    .withColumn(
        "error",
        F.explode(F.array_distinct(F.col("error_reason")))
    )
)

(
    error_export_df
    .write
    .mode("overwrite")
    .partitionBy("error")
    .parquet(output_path)
)
# full_path_error_df = df.filter(
#     F.exists(
#         F.col("error_reason"), 
#         lambda x: x.isin(full_path_errors)
#     )
# )
# full_path_error_df.show(20, truncate=False)

spark.stop()

# print(df.count())

# def checking_empty_data(col):
#     return F.col(col).isNull() | (F.trim(F.col(col)) == "")


# def cleanning_data(df):
#     required_cols =  ["dt", "cookietime", "clickOrView"]
#     condition = None
    
#     for col in required_cols:
#         current_condition = (
#             (F.col(col).isNotNull()) & 
#             (F.trim(F.col(col)) != "")
#         )
#         condition = (
#             current_condition if condition is None
#             else condition & current_condition
#         )
#     valid_df = df.filter(condition)
#     invalid_df = df.filter(~condition)

#     return valid_df, invalid_df

# #Decode base64
# def decoding(df):
#     return df.withColumn(
#         "extra_decode",
#         F.when(
#             F.col("extra_status") != "ENCODE",
#             F.lit(None).cast("string")
#         )
#         .otherwise(
#             F.decode(
#                 F.unbase64(F.col("extra")),
#                 "UTF-8"
#             )
#         )
#     )

# def extra_classify(df):
#     object_schema = StructType([
#         StructField("__json_probe_field__", StringType(), True)
#     ])

#     string_pattern = (
#         r'^"(?:[^"\\\x00-\x1F]|\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4}))*"$'
#     )
#     number_pattern = (
#         r'^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$'
#     )

#     return df.withColumn(
#         "extra_category", 
        
#         F.when(
#             F.col("extra_decode").isNull(),
#             None
#         )
#         .when(
#             F.trim(F.col("extra_decode")) == "",
#             "DECODED_EMPTY"
#         ).when(
#             F.trim(F.col("extra_decode")) == '""',
#             "EMPTY_STRING"
#         ).when(
#             F.trim(F.col("extra_decode")) == "null",
#             "JSON_NULL"
#         ).when(
#             F.trim(F.col("extra_decode")).startswith("{") &
#             (
#                 F.from_json(
#                     F.trim(F.col("extra_decode")), 
#                     object_schema
#                 ).isNotNull()
#             ), 
#             "OBJECT"
#         ).when(
#             F.trim(F.col("extra_decode")).startswith("[") &
#             (F.trim(F.col("extra_decode")).endswith("]")),
#             "ARRAY"
#         ).when(
#             F.trim(F.col("extra_decode")).rlike(string_pattern),
#             "STRING"
#         ).when(
#             F.trim(F.col("extra_decode")).rlike(number_pattern),
#             "NUMBER"
#         ).when(
#             F.trim(F.col("extra_decode")).isin("true", "false"),
#             "BOOLEAN"
#         ).otherwise("INVALID_JSON")
#     )
#     '''
#     if value is None:
#             return None
#     value - value.strip()
#     if value == "":
#         return "DECODED_EMPTY"
# 	try: 
# 		obj = json.loads(value)
# 		if obj is None:
# 		    return "JSON_NULL"
# 		elif isinstance(obj, dict):
# 			return  "OBJECT"
#         elif isinstance(obj, list):
#             return "ARRAY"
#         elif isinstance(obj, (int, float)):
#             return "NUMBER"
#         elif isinstance(obj, bool):
#             return "BOOLEAN"
# 		elif isinstance(obj, str): 
# 			if (obj == '""'):
# 				return "EMPTY_STRING"
# 			else: 
# 				return "STRING"
# 		else: 
# 			return "unknown"
# 	except (ValueError, TypeError) as e:
# 		category = "INVALID_JSON"
# 	return category
#     '''
# '''
# def extra_category_decode(df):
# 	category_udf = F.udf(category_partition, StringType())
# 	return  df.withColumn("extra_category", category_udf(F.col("extra_decode")))

# df_partition = extra_category_decode(df_decode)
# df_partition.show(10)
# '''
# def checking_sentinel_value(col, value="-1"):
#     return F.trim(F.col(col)) == value

# def checking_valid_id(col, pattern=None, sentinel_val="-1"):
#     value = F.trim(F.col(col))

#     condition = ~checking_empty_data(col)

#     if sentinel_val:
#         condition = condition & (~checking_sentinel_value(col, sentinel_val))
    
#     elif pattern is not None:
#         condition = condition & value.rlike(pattern)
    
#     return F.coalesce(condition, F.lit(False))

# def validate_udf(value):
#     if value is None:
#         return False

#     value = value.strip()

#     if value == "" or value == "-1":
#         return False

#     try:
#         ipaddress.ip_address(value)
#         return True
#     except ValueError:
#         return False
    
# validate_ip_udf = F.udf(validate_udf, BooleanType())

# def checking_valid_ip(col):
#     return validate_ip_udf(F.col(col))

# def checking_valid_domain(col, sentinel_value="-1"):
#     label = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"

#     top_level_domain = r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?"

#     domain_pattern = rf"^(?:https?://)?(?:{label}\.)+{top_level_domain}[/.]?$"

#     domain_value = F.lower(F.trim(F.col(col)))

#     condition = (
#         ~checking_empty_data(col) &
#         domain_value.rlike(domain_pattern) & 
#         (F.length(domain_value) <= 253) &
#         (F.size(F.split(domain_value, r"\.")) <= 127)
#     )
    

#     if sentinel_value is not None:
#         condition = condition & ~checking_sentinel_value(col, sentinel_value)

#     return F.coalesce(condition, F.lit(False))

# def labeling_fullPath(col):
#     full_path_value = F.trim(F.col(col))

#     label = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
#     top_level_domain = r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?"
#     host_name = rf"(?:{label}\.)+{top_level_domain}[/.]??"
#     method = r"(?:https?://)?"

#     port = r"(?::[0-9]{1,5})?"

#     domain_pattern_only = rf"^{method}{host_name}{port}/?$"

#     path_char = (
#             r"(?:[a-zA-Z0-9._~!$&'()*+,;=:@?-]"
#             r"|%[0-9a-fA-F]{2})"
#     )

#     query_char = r"[^\s]"

#     full_path_pattern = rf"^{method}{host_name}{port}/{path_char}+(?:/{path_char}+)*/?(?:\?{query_char}*)?$"

#     return (
#         F.when(
#             full_path_value.isNull(),
#             "MISSING"
#         )
#         .when(
#             full_path_value.rlike(domain_pattern_only),
#             "DOMAIN_ONLY"
#         )
#         .when(
#             full_path_value.rlike(full_path_pattern),
#             "DOMAIN_WITH_PATH"
#         )
#         .otherwise("INVALID")
#     )
# def checking_valid_full_path(df):
#     def has_error(error_code):
#         return F.coalesce(
#             F.array_contains(
#                 F.col("error_reason"),
#                 error_code
#             ),
#             F.lit(False)
#         )
    
#     domain_missing = has_error("domain_missing")
#     domain_invalid = has_error("domain_invalid_format")

#     path_missing = has_error("path_missing")
#     path_invalid = has_error("path_invalid_format")

#     domain_valid = ~(domain_missing | domain_invalid)

#     path_valid = ~(path_missing | path_invalid)

#     full_path_type = F.col("fullPath_status")

#     full_path_valid = full_path_type.isin("DOMAIN_ONLY", "DOMAIN_WITH_PATH")

#     full_path_normalized = F.regexp_replace(
#         F.trim(F.col("fullPath")),
#         r"(?i)^[a-z][a-z0-9+.-]*://",
#         ""
#     )

#     domain_value = F.lower(F.trim(F.col("domain")))

#     full_path_domain = F.when(
#         full_path_valid,
#         F.regexp_replace(
#             F.lower(
#                 F.regexp_extract(
#                     full_path_normalized,
#                     r"^([^/?#]+)",
#                     1
#                 )
#             ),
#             r"^www\.",
#             ""
#         )
#     )

#     domain_mismatch = (
#         domain_valid &
#         full_path_valid &
#         (domain_value != full_path_domain)
#     )

#     full_path_value = F.when(
#         F.col("fullPath_status") == "DOMAIN_WITH_PATH",
#         F.regexp_extract(
#             full_path_normalized,
#             r"^[^/?#]+([^?#|]*)",
#             1
#         )
#     )

#     path_value = F.regexp_extract(
#         F.trim(F.col("path")),
#         r"^([^?#|]*)",
#         1
#     )

#     path_mismatch = (
#         path_valid &
#         (full_path_type == "DOMAIN_WITH_PATH") & 
#         (path_value != full_path_value)
#     )

#     local_file_path = (
#         domain_missing &
#         path_valid & 
#         path_value.rlike(r"(?i)^/?[a-z]:[/\\]") &
#         ~full_path_valid
#     )

#     # relationship_status = (
#     #     F.when(
#     #         domain_missing &
#     #         path_missing &
#     #         (full_path_type == "MISSING"),
#     #         "ALL_FIELDS_MISSING"
#     #     )
#     #     .when(
#     #         domain_missing & path_missing,
#     #         "SOURCE_FIELDS_MISSING"
#     #     ).when(
#     #         local_file_path,
#     #         "LOCAL_FILE_PATH"
#     #     )
#     #     .when(
#     #         full_path_type == "MISSING",
#     #         "FULL_PATH_MISSING"
#     #     )
#     #     .when(
#     #         full_path_type == "INVALID",
#     #         "FULL_PATH_INVALID"
#     #     ).when(
#     #         domain_mismatch,
#     #         "DOMAIN_MISMATCH"
#     #     )
#     #     .when(
#     #         path_mismatch,
#     #         "PATH_MISMATCH"
#     #     )
#     #     .when(
#     #         full_path_type == "DOMAIN_ONLY",
#     #         F.when(
#     #             path_valid,
#     #             "DOMAIN_MATCH_PATH_NOT_INCLUDED"
#     #         ).otherwise(
#     #             "DOMAIN_ONLY_MATCHED"
#     #         )   
#     #     )
#     #     .when(
#     #         (full_path_type == "DOMAIN_WITH_PATH") & path_missing,
#     #         "FULLPATH_HAS_PATH_BUT_SOURCE_PATH_MISSING"
#     #     ).when(
#     #         full_path_type == "DOMAIN_WITH_PATH",
#     #         "DOMAIN_PATH_MATCHED"
#     #     )
#     #     .otherwise(
#     #         "UNCLASSIFIED"
#     #     )
#     # )

#     relationship_errors = F.filter(
#         F.array(
#             F.when(
#                 domain_mismatch,
#                 F.lit("full_path_domain_mismatch")
#             ),
#             F.when(
#                 path_mismatch,
#                 F.lit("full_path_path_mismatch")
#             ),
#             F.when(
#                 local_file_path,
#                 F.lit("local_file_path")
#             )
#         ),
#         lambda x: x.isNotNull()
#     )
    
#     return df.withColumn(
#             "error_reason",
#             F.array_distinct(
#                 F.concat(
#                     F.col("error_reason"),
#                     relationship_errors
#                 )
#             )
#     )

# df_schema_fixed =  (
# 	df
#     .withColumn("dt_raw", F.col("dt"))
#     .withColumn("cookie_raw", F.col("cookietime"))
#     .withColumn("clickOrView_raw", F.col("clickOrView"))
	
#     .withColumn("dt", F.col("dt").cast("timestamp"))
# 	.withColumn("cookietime", F.col("cookietime").cast("timestamp"))
# 	.withColumn("clickOrView", F.col("clickOrView").cast("int"))

#     .withColumn(
#         "extra_status", 
#         F.when(
#             F.col("extra").isNull(), 
#             "NULL"
#         ).when(
#             F.trim(F.col("extra")) == "",
#             "EMPTY"
#         ).when(
#             checking_sentinel_value("extra", value="-1"),
#             "SENTINEL"
#         )
#         .otherwise("ENCODE")
#     )
#     .withColumn(
#         "fullPath_status",
#         labeling_fullPath("fullPath")
#     )
# )
# def checking_valid_path(col):
#     path_char = (
#         r"(?:[a-zA-Z0-9._~!$&'()*+,;=:@?-]"
#         r"|%[0-9a-fA-F]{2})"
#     )

#     path_pattern = rf"^/(?:{path_char}*(?:/{path_char}*)*)?$"

#     path_value = F.trim(F.col(col))
    
#     condition = (
#         ~checking_empty_data(col) &
#         path_value.rlike(path_pattern) 
#     )

#     return F.coalesce(condition, F.lit(False))

# df_checked = df_schema_fixed.withColumn(
#     "error_reason", 
#     F.filter(
#         F.array(
#             F.when(
#                 checking_empty_data("dt_raw"),
#                 "dt_missing"
#             )
#             .when(
#                 F.col("dt").isNull(),
#                 "dt_parsed_failed" 
#             ),
#             F.when(
#                 checking_empty_data("cookie_raw"),
#                 "cookie_time_missing"
#             )
#             .when(
#                 F.col("cookietime").isNull(),
#                 "cookie_time_parsed_failed"
#             ),
#             F.when(
#                 checking_empty_data("clickOrView_raw"),
#                 "click_view_missing"
#             ).when(
#                 F.col("clickOrView").isNull(),
#                 "click_view_parsed_failed"
#             ).when(
#                 F.col("clickOrView").isNotNull() &
#                 (~F.col("clickOrView").isin(0, 1)), 
#                 "click_view_invalid_value"
#             ),
#             F.when(
#                 checking_empty_data("guid"),
#                 "guid_missing"
#             ).when(
#                 checking_sentinel_value("guid"),
#                 "guid_sentinel"
#             ).when(
#                 ~checking_valid_id("guid", pattern=r"^[a-zA-Z0-9-_]*$"),
#                 "guid_invalid_format"
#             ), 
#             F.when(
#                 checking_empty_data("domain_guid"),
#                 "domain_guid_missing"
#             ).when(
#                 checking_sentinel_value("domain_guid"),
#                 "domain_guid_sentinel"
#             ).when(
#                 ~checking_valid_id("domain_guid", pattern=r"^[a-zA-Z0-9]*$"),
#                 "domain_guid_invalid_format"
#             ),
#             F.when(
#                 checking_empty_data("pageloadId"),
#                 "pageloadId_missing"
#             ).when(
#                 checking_sentinel_value("pageloadId"),
#                 "pageloadId_sentinel"
#             ).when(
#                 ~checking_valid_id("pageloadId", pattern=r"^[0-9]*$"),
#                 "pageloadId_invalid_format"
#             ),
#             F.when(
#                 checking_empty_data("ip"),
#                 "ip_missing"
#             ).when(
#                 checking_sentinel_value("ip", value="-1"),
#                 "ip_sentinel"
#             ).when(
#                 ~checking_valid_ip("ip"),
#                 "ip_invalid_format"
#             ),
#             F.when(
#                 checking_empty_data("domain"),
#                 "domain_missing"
#             ).when(
#                 checking_sentinel_value("domain", value="-1"),
#                 "domain_sentinel"
#             ).when(
#                 ~checking_valid_domain("domain"),
#                 "domain_invalid_format"
#             ),
#             F.when(
#                 checking_empty_data("path"),
#                 "path_missing"
#             ).when(
#                 checking_sentinel_value("path", value="-1"),
#                 "path_sentinel"
#             ).when(
#                 ~checking_valid_path("path"),
#                 "path_invalid_format"
#             ), 
#         ),
#         lambda x: x.isNotNull()
#     )
# )
# df_checked = decoding(df_checked)
# df_classify = extra_classify(df_checked)
# df_classify = checking_valid_full_path(df_classify)
# df_classify.show(20)
# # df_classify.filter(
# #     (F.array_contains(F.col("error_reason"), "full_path_domain_mismatch")) | 
# #     (F.array_contains(F.col("error_reason"), "full_path_path_mismatch")) | 
# #     (F.array_contains(F.col("error_reason"), "local_file_path"))
# # ).show(20, truncate=False)
# '''
# df_classify.groupBy(
#     "extra_category"
# ).count().orderBy(
#     F.desc("count")
# ).show(truncate=False)
# '''
# '''
# df_invalid_type = (
#     df_schema_fixed.filter(
#         (F.col("dt").isNull()) |
#         (F.col("cookietime").isNull()) |
#         (F.col("clickOrView").isNull())
#     )
#     .withColumn(
#         "error", 
#         F.when(
#             F.col("dt").isNull(), 
#             "dt_invalid"
#         )
#         .when(
#             F.col("cookietime").isNull(), 
#             "cookie_invalid"
#         )
#         .when(
#             F.col("clickOrView").isNull(), 
#             "click_view_invalid"
#         )
#     )
# )
# df_valid_type = (
#     df_schema_fixed.filter(
#         (F.col("dt").isNotNull()) &
#         (F.col("cookietime").isNotNull()) &
#         (F.col("clickOrView").isNotNull())
#     )
# )

# df_invalid_type.show(10)
# df_valid_type.show(10)
# '''
# spark.stop()

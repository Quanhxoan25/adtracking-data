from pyspark.sql import functions as F
from error.error_handler import append_error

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
    domain_sentinels = has_error("domain_sentinels")
    domain_invalid = has_error("domain_invalid_format")

    path_missing = has_error("path_missing")
    path_invalid = has_error("path_invalid_format")

    domain_valid = ~(domain_missing | domain_invalid | domain_sentinels)

    path_valid = ~(path_missing | path_invalid)

    full_path_type = F.col("fullPath_status")

    full_path_valid = full_path_type.isin("DOMAIN_ONLY", "DOMAIN_WITH_PATH")

    full_path_normalized = F.regexp_replace(
        F.trim(F.col("fullPath")),
        r"(?i)^[a-z][a-z0-9+.-]*://",
        ""
    )

    domain_value = F.regexp_extract(
        F.lower(F.trim(F.col("domain"))),
        r"^(?:https?://)?(?:www\.)?([^/:?#]+)",
        1
    )

    full_path_domain = F.when(
        full_path_valid,
        F.regexp_extract(
            F.lower(F.trim(full_path_normalized)),
            r"^(?:www\.)?([^/:?#]+)",
            1
        )
    )

    domain_mismatch = (
        domain_valid &
        full_path_valid &
        (domain_value != full_path_domain)
    )

    full_path_value = F.when(
        F.col("fullPath_status") == "DOMAIN_WITH_PATH",
        F.regexp_extract(
            full_path_normalized,
            r"^[^/?#]+([^?#|]*)",
            1
        )
    )

    path_value = F.regexp_extract(
        F.trim(F.col("path")),
        r"^([^?#|]*)",
        1
    )

    path_mismatch = (
        path_valid &
        full_path_valid &
        (full_path_type == "DOMAIN_WITH_PATH") & 
        (path_value != full_path_value)
    )

    local_file_path = (
        domain_missing &
        path_valid & 
        path_value.rlike(r"(?i)^/?[a-z]:[/\\]") &
        ~full_path_valid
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
            ),
            F.when(
                full_path_type == "MISSING",
                F.lit("full_path_missing")
            ),
            F.when(
                full_path_type == "INVALID",
                F.lit("full_path_invalid_format")
            )
        ),
        lambda x: x.isNotNull()
    )
    
    return append_error(df, relationship_errors)
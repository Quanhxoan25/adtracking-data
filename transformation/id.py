from quality.rules import checking_empty_data, checking_sentinel_value
from pyspark.sql import functions as F
from error.error_handler import append_error

def checking_valid_guid(df, pattern=r"^[a-zA-Z0-9-_]+$", sentinel_val="-1"):
    value = F.trim(F.col("guid"))
    guid_missing = checking_empty_data("guid")

    guiid_sentinel = checking_sentinel_value("guid", sentinel_val)
    
    valid_guid = value.rlike(pattern)

    condition_errors = F.filter(
        F.array(
            F.when(
                guid_missing, 
                "guid_missing"
            )
            .when(
                guiid_sentinel,
                "guid_sentinel"
            )
            .when(
                ~valid_guid,
                "guid_invalid_format"
            )
        ),
        lambda x: x.isNotNull()
    )
    
    return append_error(df, condition_errors)

def checking_valid_domain_guid(df, pattern=r"^[a-zA-Z0-9]+$", sentinel_val="-1"):
    value = F.trim(F.col("domain_guid"))
    domain_guid_missing = checking_empty_data("domain_guid")

    domain_guid_sentinel = checking_sentinel_value("domain_guid", sentinel_val)
    
    valid_domain_guid = value.rlike(pattern)

    condition_errors = F.filter(
        F.array(
            F.when(
                domain_guid_missing, 
                "domain_guid_missing"
            )
            .when(
                domain_guid_sentinel,
                "domain_guid_sentinel"
            )
            .when(
                ~valid_domain_guid,
                "domain_guid_invalid_format"
            )
        ),
        lambda x: x.isNotNull()
    )
    
    return append_error(df, condition_errors)

def checking_valid_pageloadId(df, pattern=r"^[a-zA-Z0-9]+$", sentinel_val="-1"):
    value = F.trim(F.col("pageloadId"))
    pageloadId_missing = checking_empty_data("pageloadId")

    pageloadId_sentinel = checking_sentinel_value("pageloadId", sentinel_val)
    
    valid_pageloadId = value.rlike(pattern)

    condition_errors = F.filter(
        F.array(
            F.when(
                pageloadId_missing, 
                "pageloadId_missing"
            )
            .when(
                pageloadId_sentinel,
                "pageloadId_sentinel"
            )
            .when(
                ~valid_pageloadId,
                "pageloadId_invalid_format"
            )
        ),
        lambda x: x.isNotNull()
    )
    
    return append_error(df, condition_errors)

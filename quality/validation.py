from pyspark.sql import functions as F
from rules import checking_empty_data, checking_sentinel_value
from transformation.domain import checking_valid_domain
from transformation.id import checking_valid_guid, checking_valid_domain_guid, checking_valid_pageloadId
from transformation.ip import checking_valid_ip


def validate_core_fields(df):
    guid_pattern = r"^[a-zA-Z0-9]+$"

    domain_guid_pattern = r"^[a-zA-Z0-9=]+$"

    pageloadId_pattern = r"^[0-9]+$"

    return  df.withColumn(
        "error_reason", 
            F.filter(
                F.array(
                    F.when(
                        checking_empty_data("dt_raw"),
                        "dt_missing"
                    )
                    .when(
                        F.col("dt").isNull(),
                        "dt_parsed_failed" 
                    ),
                    F.when(
                        checking_empty_data("cookie_raw"),
                        "cookie_time_missing"
                    )
                    .when(
                        F.col("cookietime").isNull(),
                        "cookie_time_parsed_failed"
                    ),
                    F.when(
                        checking_empty_data("clickOrView_raw"),
                        "click_view_missing"
                    ).when(
                        F.col("clickOrView").isNull(),
                        "click_view_parsed_failed"
                    ).when(
                        F.col("clickOrView").isNotNull() &
                        (~F.col("clickOrView").isin(0, 1)), 
                        "click_view_invalid_value"
                    ),
                    F.when(
                        checking_empty_data("guid"),
                        "guid_missing"
                    ).when(
                        checking_sentinel_value("guid"),
                        "guid_sentinel"
                    ).when(
                        ~checking_valid_guid("guid", pattern=guid_pattern),
                        "guid_invalid_format"
                    ), 
                    F.when(
                        checking_empty_data("domain_guid"),
                        "domain_guid_missing"
                    ).when(
                        checking_sentinel_value("domain_guid"),
                        "domain_guid_sentinel"
                    ).when(
                        ~checking_valid_domain_guid("domain_guid", pattern=domain_guid_pattern),
                        "domain_guid_invalid_format"
                    ),
                    F.when(
                        checking_empty_data("pageloadId"),
                        "pageloadId_missing"
                    ).when(
                        checking_sentinel_value("pageloadId"),
                        "pageloadId_sentinel"
                    ).when(
                        ~checking_valid_pageloadId("pageloadId", pattern=pageloadId_pattern),
                        "pageloadId_invalid_format"
                    ),
                    F.when(
                        checking_empty_data("ip"),
                        "ip_missing"
                    ).when(
                        checking_sentinel_value("ip", value="-1"),
                        "ip_sentinel"
                    ).when(
                        ~checking_valid_ip("ip"),
                        "ip_invalid_format"
                    ),
                    F.when(
                        checking_empty_data("domain"),
                        "domain_missing"
                    ).when(
                        checking_sentinel_value("domain", value="-1"),
                        "domain_sentinel"
                    ).when(
                        ~checking_valid_domain("domain"),
                        "domain_invalid_format"
                    )
                ),
                lambda x: x.isNotNull()
            )
        )
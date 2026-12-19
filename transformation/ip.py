import ipaddress
from pyspark.sql.types import BooleanType
from pyspark.sql import functions as F
from quality.rules import checking_empty_data, checking_sentinel_value
from error.error_handler import append_error

def validate_udf(value):
    try:
        ipaddress.ip_address(value)
        return True
    except (ValueError, TypeError):
        return False
    
validate_ip_udf = F.udf(validate_udf, BooleanType())

def checking_valid_ip(df):
    value = F.trim(F.col("ip"))
    
    ip_missing = checking_empty_data("ip")
    ip_sentinels = checking_sentinel_value("ip")

    valid_ip = validate_ip_udf(value)

    condition_errors = F.filter(
        F.array(
            F.when(
                ip_missing,
                "ip_missing"
            )
            .when(
                ip_sentinels,
                "ip_sentinel"
            )
            .when(
                ~valid_ip,
                "ip_invalid_format"
            )
        ), 
        lambda x: x.isNotNull()
    )
    return append_error(df, condition_errors)
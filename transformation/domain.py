from pyspark.sql import functions as F
from quality.rules import checking_empty_data, checking_sentinel_value
from error.error_handler import append_error

def checking_valid_domain(df, sentinel_value="-1"):
    label = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"

    top_level_domain = r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?"

    domain_pattern = rf"^((?:https?://)?(?:www\.)?)?(?:{label}\.)+{top_level_domain}[/.]?$"

    ipv4_octet = r"(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)"
    ipv4_pattern = rf"^(?:{ipv4_octet}\.){{3}}{ipv4_octet}$"

    domain_value = F.lower(F.trim(F.col("domain")))

    domain_missing = checking_empty_data("domain")

    domain_sentinels = checking_sentinel_value("domain", sentinel_value)

    valid_domain = (
        ~domain_missing & ~domain_sentinels & (
            (domain_value.rlike(domain_pattern)) |
            (domain_value.rlike(ipv4_pattern))| 
            (domain_value == "localhost"))& 
        (F.length(domain_value) <= 253) &
        (F.size(F.split(domain_value, r"\.")) <= 127)
    )
    condition_errors = F.filter(
        F.array(
            F.when(
                domain_missing,
                F.lit("domain_missing")
            )
            .when(
                domain_sentinels, 
                F.lit("domain_sentinels")
            ) 
            .when(
                ~valid_domain,
                F.lit("domain_invalid_format")
            )
        ),
        lambda x: x.isNotNull()
    )

    return append_error(df, condition_errors)
import os
from typing import Dict, Tuple


class ConfigurationError(ValueError):
    """Raised when required pipeline database configuration is missing."""


def load_jdbc_config() -> Tuple[str, Dict[str, str]]:
    """Load PostgreSQL JDBC connection settings from environment variables.

    Required environment variables:
        POSTGRES_JDBC_URL: JDBC connection string (e.g. jdbc:postgresql://host:5432/db).
        POSTGRES_USER: Database username.
        POSTGRES_PASSWORD: Database password.

    Optional environment variables:
        POSTGRES_DRIVER: JDBC driver class (defaults to org.postgresql.Driver).
    """
    required_vars = ("POSTGRES_JDBC_URL", "POSTGRES_USER", "POSTGRES_PASSWORD")
    missing = [name for name in required_vars if not os.environ.get(name, "").strip()]
    if missing:
        missing_list = ", ".join(missing)
        raise ConfigurationError(
            f"Missing required database configuration environment variable(s): {missing_list}."
        )

    jdbc_url = os.environ["POSTGRES_JDBC_URL"].strip()
    jdbc_properties = {
        "user": os.environ["POSTGRES_USER"].strip(),
        "password": os.environ["POSTGRES_PASSWORD"],
        "driver": os.environ.get("POSTGRES_DRIVER", "").strip() or "org.postgresql.Driver",
    }
    return jdbc_url, jdbc_properties

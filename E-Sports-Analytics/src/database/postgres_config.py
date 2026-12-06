from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_FILE = PROJECT_ROOT / "config" / "database.properties"


def load_database_config():
    if not CONFIG_FILE.exists():
        raise FileNotFoundError(
            f"Database configuration not found: {CONFIG_FILE}"
        )

    config = {}

    with open(CONFIG_FILE, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()

            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                config[key.strip()] = value.strip()

    required_keys = [
        "DB_HOST",
        "DB_PORT",
        "DB_NAME",
        "DB_USER",
        "DB_PASSWORD"
    ]

    missing = [key for key in required_keys if not config.get(key)]

    if missing:
        raise ValueError(
            f"Missing database settings: {', '.join(missing)}"
        )

    return config


def get_jdbc_config():
    config = load_database_config()

    jdbc_url = (
        f"jdbc:postgresql://{config['DB_HOST']}:"
        f"{config['DB_PORT']}/{config['DB_NAME']}"
    )

    jdbc_properties = {
        "user": config["DB_USER"],
        "password": config["DB_PASSWORD"],
        "driver": "org.postgresql.Driver"
    }

    return jdbc_url, jdbc_properties

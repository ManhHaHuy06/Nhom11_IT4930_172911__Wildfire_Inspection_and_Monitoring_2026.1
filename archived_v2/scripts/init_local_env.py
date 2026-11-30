"""Create a private V2 .env from .env.example without displaying secrets."""

from __future__ import annotations

import base64
import secrets
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / ".env.example"
TARGET = ROOT / ".env"


def parse_env(path: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            result[key.strip()] = value.strip()
    return result


def secret(nbytes: int = 48) -> str:
    return secrets.token_urlsafe(nbytes)


def main() -> int:
    values = parse_env(EXAMPLE)
    if TARGET.exists():
        values.update(parse_env(TARGET))

    values.update(
        {
            "V2_MINIO_DATA_DIR": "D:/wildfire_lakehouse_v2_data/minio",
            "V2_MINIO_ROOT_USER": "wildfirev2",
            "V2_MINIO_BOOTSTRAP_ACCESS_KEY": "v2bootstrap",
            "V2_MINIO_RUNTIME_ACCESS_KEY": "v2runtime",
            "V2_AIRFLOW_DB_USER": "airflowv2",
            "V2_AIRFLOW_DB_NAME": "airflowv2",
        }
    )
    for key in (
        "V2_MINIO_ROOT_PASSWORD",
        "V2_MINIO_BOOTSTRAP_SECRET_KEY",
        "V2_MINIO_RUNTIME_SECRET_KEY",
        "V2_AIRFLOW_DB_PASSWORD",
        "V2_AIRFLOW_WEBSERVER_SECRET_KEY",
    ):
        if not values.get(key) or values[key].lower() in {"change_me", "changeme"}:
            values[key] = secret()
    if (
        not values.get("V2_AIRFLOW_FERNET_KEY")
        or len(values["V2_AIRFLOW_FERNET_KEY"]) != 44
        or values["V2_AIRFLOW_FERNET_KEY"].lower() in {"change_me", "changeme"}
    ):
        values["V2_AIRFLOW_FERNET_KEY"] = base64.urlsafe_b64encode(
            secrets.token_bytes(32)
        ).decode("ascii")

    TARGET.write_text(
        "".join(f"{key}={value}\n" for key, value in values.items()),
        encoding="utf-8",
    )
    try:
        TARGET.chmod(0o600)
    except OSError:
        pass
    print(f"Created {TARGET.name}; {len(values)} keys, no secret values displayed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Generate a V2-only local .env without printing generated credentials."""
from __future__ import annotations

import argparse
import base64
import secrets
from pathlib import Path


def render_environment(template: str) -> str:
    values = {
        "V2_MINIO_ROOT_USER": "wildfireadmin",
        "V2_MINIO_ROOT_PASSWORD": secrets.token_hex(32),
        "V2_MINIO_BOOTSTRAP_ACCESS_KEY": "wildfirebootstrap",
        "V2_MINIO_BOOTSTRAP_SECRET_KEY": secrets.token_hex(32),
        "V2_MINIO_RUNTIME_ACCESS_KEY": "wildfireruntime",
        "V2_MINIO_RUNTIME_SECRET_KEY": secrets.token_hex(32),
        "V2_AIRFLOW_DB_USER": "wildfire_airflow",
        "V2_AIRFLOW_DB_PASSWORD": secrets.token_hex(32),
        "V2_AIRFLOW_DB_NAME": "airflow_v2",
        "V2_AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii"),
        "V2_AIRFLOW_WEBSERVER_SECRET_KEY": secrets.token_hex(32),
    }
    output: list[str] = []
    seen: set[str] = set()
    for line in template.splitlines():
        if not line or line.lstrip().startswith("#") or "=" not in line:
            output.append(line)
            continue
        key, value = line.split("=", 1)
        if key in values:
            output.append(f"{key}={values[key]}")
            seen.add(key)
        elif "CHANGE_ME" in value:
            output.append(f"{key}={secrets.token_hex(32)}")
        else:
            output.append(line)
    missing = set(values) - seen
    if missing:
        raise ValueError(f"V2 env template is missing required keys: {sorted(missing)}")
    rendered = "\n".join(output) + "\n"
    if any(
        "CHANGE_ME" in line.split("=", 1)[1]
        for line in rendered.splitlines()
        if line and not line.lstrip().startswith("#") and "=" in line
    ):
        raise ValueError("V2 env template still contains CHANGE_ME placeholders")
    return rendered


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replace-existing", action="store_true", help="replace only wildfire_lakehouse_v2/.env")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    target = root / ".env"
    if target.exists() and not args.replace_existing:
        raise FileExistsError("V2 .env already exists; pass --replace-existing only after confirming replacement is intended")
    text = render_environment((root / ".env.example").read_text(encoding="utf-8"))
    target.write_text(text, encoding="ascii")
    print("Created V2 .env; generated credentials were not displayed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

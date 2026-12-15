"""Snowflake client settings shared by the installer and analyst CLI."""

import getpass
import os
import re
import sys
from contextlib import closing, contextmanager
from pathlib import Path


def load_env(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def env(name: str, default: str | None = None, required: bool = True) -> str:
    value = os.environ.get(name, default)
    if required and not value:
        sys.exit(f"Missing {name}: set it in your environment or client settings file")
    return value or ""


def identifier(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", name):
        raise ValueError("Expected an unquoted Snowflake identifier")
    return name.upper()


def sql_str(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"


@contextmanager
def session(*, analyst=False, allow_interactive_auth=True):
    role = env("SNOWFLAKE_ROLE").strip()
    if not role:
        sys.exit("Set SNOWFLAKE_ROLE explicitly")
    if analyst and role.strip('"').upper() in {
        "ACCOUNTADMIN",
        "SECURITYADMIN",
        "USERADMIN",
        "SYSADMIN",
        "ORGADMIN",
        "GLOBALORGADMIN",
    }:
        sys.exit("Use a non-admin analyst role for this client")
    env("SF_TEST_DATABASE")
    kwargs = {
        "account": env("SNOWFLAKE_ACCOUNT"),
        "user": env("SNOWFLAKE_USER"),
        "role": role,
        "warehouse": env("SNOWFLAKE_WAREHOUSE"),
    }
    authenticator = env("SNOWFLAKE_AUTHENTICATOR", required=False)
    if authenticator:
        kwargs["authenticator"] = authenticator
    if authenticator.lower() == "externalbrowser" and not allow_interactive_auth:
        sys.exit(
            "Browser sign-in needs an interactive terminal. Use the wizard or supply unattended Snowflake credentials."
        )
    if authenticator != "externalbrowser":
        kwargs["password"] = env("SNOWFLAKE_PASSWORD")
        passcode = env("SNOWFLAKE_PASSCODE", required=False)
        if not passcode and env("SNOWFLAKE_MFA", required=False).lower() in (
            "1",
            "true",
            "yes",
        ):
            if not allow_interactive_auth:
                sys.exit(
                    "Supply SNOWFLAKE_PASSCODE for unattended MFA or run the guided installer."
                )
            passcode = getpass.getpass(
                "Snowflake MFA code (from your authenticator app): "
            ).strip()
        if passcode:
            kwargs["passcode"] = passcode
    with connection(kwargs) as cur:
        if analyst:
            cur.execute("USE SECONDARY ROLES NONE")
        yield cur


@contextmanager
def connection(options):
    import snowflake.connector

    with (
        closing(
            snowflake.connector.connect(
                paramstyle="qmark", validate_default_parameters=True, **options
            )
        ) as conn,
        conn.cursor() as cur,
    ):
        yield cur


def run(cur, statement: str):
    cur.execute(statement)
    return cur.fetchall()

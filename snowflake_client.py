"""Snowflake client settings shared by the installer and analyst CLI."""

import getpass
import os
import re
import sys
import warnings
from contextlib import closing, contextmanager
from pathlib import Path

DEFAULT_DATABASE = "LANGSMITH_TEST"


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


def hidden_input(prompt: str) -> str:
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        try:
            return getpass.getpass(prompt)
        except getpass.GetPassWarning:
            sys.exit("Secret input requires a terminal that can hide what you type.")


def analyst_role(role: str) -> str:
    role = role.strip()
    if not role or role.strip('"').upper() in {
        "ACCOUNTADMIN",
        "SECURITYADMIN",
        "USERADMIN",
        "SYSADMIN",
        "ORGADMIN",
        "GLOBALORGADMIN",
    }:
        raise ValueError("Use a non-admin analyst role for this client")
    return role


@contextmanager
def session(*, analyst=False, allow_interactive_auth=True):
    role = env("SNOWFLAKE_ROLE").strip()
    if not role:
        sys.exit("Set SNOWFLAKE_ROLE explicitly")
    if analyst:
        try:
            analyst_role(role)
        except ValueError as exc:
            sys.exit(str(exc))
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
    if authenticator.lower() != "externalbrowser":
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
            passcode = hidden_input(
                "Snowflake MFA code (from your authenticator app): "
            ).strip()
        if passcode:
            kwargs["passcode"] = passcode
    with connection(kwargs, analyst=analyst) as cur:
        yield cur


@contextmanager
def connection(options, *, analyst=False):
    import snowflake.connector

    with (
        closing(
            snowflake.connector.connect(
                paramstyle="qmark", validate_default_parameters=True, **options
            )
        ) as conn,
        conn.cursor() as cur,
    ):
        if analyst:
            cur.execute("USE SECONDARY ROLES NONE")
        yield cur


def run(cur, statement: str):
    cur.execute(statement)
    return cur.fetchall()

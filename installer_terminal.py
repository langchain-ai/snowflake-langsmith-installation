"""Terminal input and progress for the guided Snowflake installation."""

import getpass
import os
import re
import sys
import warnings

from snowflake_client import connection


def style(text, code):
    if (
        sys.stdout.isatty()
        and "NO_COLOR" not in os.environ
        and os.environ.get("TERM") != "dumb"
    ):
        return f"\033[{code}m{text}\033[0m"
    return text


def section(number, title):
    print("\n" + style(f"[{number}/4]  {title}", "1;36"))


def done(message):
    print("  " + style("✓", "32") + "  " + message, flush=True)


def problem(message):
    print("  " + style("!", "31") + "  " + message, flush=True)


def ask(
    label,
    default=None,
    *,
    choices=(),
    validate=None,
    secret=False,
    verbatim=False,
    hint=None,
):
    if hint is None:
        hint = f" [{default}]" if default else ""
    prompt = f"  {label:<22}{hint} › "
    while True:
        if secret:
            with warnings.catch_warnings():
                warnings.simplefilter("error", getpass.GetPassWarning)
                try:
                    value = getpass.getpass(prompt)
                except getpass.GetPassWarning:
                    sys.exit(
                        "Secret input requires a terminal that can hide what you type."
                    )
        else:
            value = input(prompt)
            if not verbatim:
                value = value.strip()
        if value == "" and default is not None:
            value = default
        elif not value:
            problem(f"Enter a value for {label.lower()}.")
            continue
        if choices and value.lower() not in choices:
            problem("Choose " + ", ".join(choices) + ".")
            continue
        if choices:
            return value.lower()
        if validate and value:
            try:
                return validate(value)
            except ValueError as exc:
                problem(str(exc))
                continue
        return value


def confirm(label, default):
    hint = " [Y/n]" if default == "y" else " [y/N]"
    answer = ask(label, default, choices=("y", "yes", "n", "no"), hint=hint)
    return answer in ("y", "yes")


def snowflake_error(exc):
    # Connector messages can contain SQL fragments. Only show diagnostic IDs.
    details = []
    if exc.errno is not None:
        details.append(f"error {exc.errno}")
    if exc.sfqid:
        details.append(f"query ID {exc.sfqid}")
    return f" ({', '.join(details)})" if details else ""


def verified_session(stack):
    from snowflake.connector import Error

    previous = {}
    while True:
        print("  Use the account identifier from Snowflake and your installation role.")
        options = {
            "account": ask(
                "Account identifier",
                previous.get("account"),
                validate=account_identifier,
            ),
            "user": ask("Username", previous.get("user")),
            "role": ask("Installer role", previous.get("role")),
            "warehouse": ask("Warehouse", previous.get("warehouse", "COMPUTE_WH")),
        }
        previous = options.copy()
        print(
            "  sso = browser SSO · mfa = password + code · password · pat = access token"
        )
        method = ask("Sign-in method", "sso", choices=("sso", "mfa", "password", "pat"))
        if method == "sso":
            options["authenticator"] = "externalbrowser"
        else:
            options["password"] = ask(
                "Access token" if method == "pat" else "Password", secret=True
            )
            if method == "mfa":
                options["passcode"] = ask("MFA code", secret=True)
        try:
            cur = stack.enter_context(connection(options))
            cur.execute(
                "SELECT CURRENT_ACCOUNT(), CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE()"
            )
            identity = cur.fetchone()
        except Error as exc:
            stack.close()
            problem(
                "Could not verify the connection"
                + snowflake_error(exc)
                + ". Check your account, sign-in method, role and warehouse."
            )
            if not confirm("Retry connection?", "y"):
                sys.exit("Installation cancelled before creating objects.")
        else:
            done(f"Connected to {identity[0]} as {identity[1]} ({identity[2]}).")
            return cur, identity


def account_identifier(value):
    if not re.fullmatch(r"[\w-]+(?:\.[\w-]+)*", value, flags=re.ASCII):
        raise ValueError(
            "Enter the account identifier, e.g. myorg-myaccount. Omit the URL scheme and path."
        )
    return value

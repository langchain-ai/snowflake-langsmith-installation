"""Terminal input and progress for the guided Snowflake installation."""

import os
import re
import sys

from snowflake_client import analyst_role, connection, hidden_input


def style(text, code):
    if (
        sys.stdout.isatty()
        and "NO_COLOR" not in os.environ
        and os.environ.get("TERM") != "dumb"
    ):
        return f"\033[{code}m{text}\033[0m"
    return text


def section(number, title, total=4):
    print("\n" + style(f"[{number}/{total}]  {title}", "1;36"))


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
            value = hidden_input(prompt)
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


def verified_session(stack, *, analyst=False, required_role=None):
    from snowflake.connector import Error

    previous = (
        {
            key: os.environ.get("SNOWFLAKE_" + key.upper())
            for key in ("account", "user", "role", "warehouse")
        }
        if analyst
        else {}
    )
    while True:
        if analyst:
            print(
                "  Sign in as yourself with the analyst role your administrator granted."
            )
        elif required_role:
            print(f"  Sign in to Snowflake as {required_role} to grant analyst access.")
        else:
            print(
                "  Use the account identifier from Snowflake and your installation role."
            )
        options = {
            "account": ask(
                "Account identifier",
                previous.get("account"),
                validate=account_identifier,
            ),
            "user": ask("Username", previous.get("user")),
            "role": required_role
            or ask(
                "Analyst role" if analyst else "Installer role",
                previous.get("role"),
                validate=analyst_role if analyst else None,
            ),
        }
        warehouse = ask(
            "Warehouse",
            previous.get("warehouse") or "",
            hint=None if previous.get("warehouse") else " [Snowflake user default]",
        )
        if warehouse:
            options["warehouse"] = warehouse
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
            cur = stack.enter_context(connection(options, analyst=analyst))
            cur.execute(
                "SELECT CURRENT_ACCOUNT(), CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE()"
            )
            account, user, role, warehouse = cur.fetchone()
            if required_role and role != required_role:
                sys.exit(f"This command requires the active role {required_role}.")
            if analyst:
                try:
                    analyst_role(role)
                except ValueError as exc:
                    sys.exit(str(exc))
            while not warehouse:
                print(
                    "  This session has no active warehouse. Enter one your role can use."
                )
                selected = ask("Warehouse")
                try:
                    cur.execute("USE WAREHOUSE IDENTIFIER(?)", (selected,))
                except Error as exc:
                    problem(
                        "Cannot select that warehouse"
                        + snowflake_error(exc)
                        + ". Check its name and your role’s USAGE grant."
                    )
                    continue
                cur.execute("SELECT CURRENT_WAREHOUSE()")
                warehouse = cur.fetchone()[0]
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
            done(f"Connected to {account} as {user} ({role}) using {warehouse}.")
            return cur, (account, user, role, warehouse)


def account_identifier(value):
    if not re.fullmatch(r"[\w-]+(?:\.[\w-]+)*", value, flags=re.ASCII):
        raise ValueError(
            "Enter the account identifier, e.g. myorg-myaccount. Omit the URL scheme and path."
        )
    return value

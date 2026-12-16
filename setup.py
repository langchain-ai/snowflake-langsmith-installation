"""Administer a LangSmith Snowflake federation installation."""

import argparse
import json
import re
import shlex
import sys
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from pathlib import Path
from urllib.parse import urlparse
from uuid import NAMESPACE_OID, UUID, uuid5

import installer_terminal as ui
from snowflake_client import (
    DEFAULT_DATABASE,
    analyst_role,
    env,
    identifier,
    load_env,
    run,
    session,
    sql_str,
)

DEFAULT_HOST = "https://api.smith.langchain.com"
DEFAULT_INTEGRATION = "LANGSMITH_ACCESS"
QUERY_FUNCTION = "LANGSMITH_QUERY(STRING, ARRAY)"
OAUTH_FUNCTIONS = (
    "LANGSMITH_CONNECT()",
    "LANGSMITH_CONFIRM(STRING)",
    "LANGSMITH_DISCONNECT()",
)


def origin(value: str) -> str:
    parsed = urlparse(value.rstrip("/"))
    if (
        parsed.scheme != "https"
        or not re.fullmatch(r"[a-zA-Z0-9.-]+(?::[0-9]+)?", parsed.netloc)
        or not parsed.hostname
        or parsed.port == 0
        or parsed.path
        or parsed.params
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(
            "Expected an admin-configured HTTPS origin (no path, credentials, query or fragment)"
        )
    return "https://" + parsed.netloc


def user_name(value: str) -> str:
    if (
        not isinstance(value, str)
        or not 0 < len(value) <= 255
        or not value.isprintable()
    ):
        raise ValueError(
            "Enter the exact Snowflake user object name (1–255 printable characters)."
        )
    return value


def federation_users(value: str) -> tuple[str, ...]:
    message = 'Enter a JSON list of exact Snowflake user names, e.g. ["ANALYST_ONE","Analyst.Two"].'
    try:
        users = json.loads(value)
    except json.JSONDecodeError:
        raise ValueError(message) from None
    if not isinstance(users, list) or not users:
        raise ValueError(message)
    return tuple(dict.fromkeys(user_name(user) for user in users))


@dataclass(frozen=True)
class Installation:
    database: str = DEFAULT_DATABASE
    integration: str = DEFAULT_INTEGRATION
    host: str = DEFAULT_HOST
    mode: str = "oauth"
    connector: str = ""
    users: tuple[str, ...] = ()
    tenant_id: str = ""
    credential: str = field(default="", repr=False)

    @property
    def schema(self) -> str:
        return f"{self.database}.PUBLIC"

    @property
    def private(self) -> str:
        return f"{self.database}.LANGSMITH_PRIVATE"


def installation_from_env(command: str) -> Installation:
    mode = env("LS_AUTH_MODE", "oauth")
    if mode not in ("oauth", "shared-key"):
        sys.exit("LS_AUTH_MODE must be oauth or shared-key")
    if command == "refresh" and mode != "oauth":
        sys.exit("refresh is only supported for an existing OAuth installation")
    tenant = env("LS_TENANT_ID", required=False)
    reference = command == "print-sql"
    connector, users, credential = "", (), ""
    if mode == "oauth" and command in ("install", "refresh", "print-sql"):
        connector = origin(
            env("LS_CONNECTOR_HOST", None if command == "refresh" else DEFAULT_HOST)
        )
        users = federation_users(
            env("SF_FEDERATION_USERS", '["CANARY_USER"]' if reference else None)
        )
    name = "LS_INSTALLATION_SECRET" if mode == "oauth" else "LS_API_KEY"
    if reference:
        credential = f"REPLACE_{name}"
    elif command == "install" or (command == "preflight" and mode == "shared-key"):
        credential = env(name)
    return Installation(
        database=identifier(env("SF_TEST_DATABASE", DEFAULT_DATABASE)),
        integration=identifier(env("SF_INTEGRATION_NAME", DEFAULT_INTEGRATION)),
        host=origin(env("LS_HOST", DEFAULT_HOST)),
        mode=mode,
        tenant_id=str(UUID(tenant)) if tenant else "",
        connector=connector,
        users=users,
        credential=credential,
    )


def preflight(config: Installation) -> None:
    if config.mode != "shared-key":
        sys.exit(
            "OAuth has no local API key preflight. Use link and then test in an authorized Snowflake session."
        )
    from stream_query import stream_query

    headers = {"x-api-key": config.credential, "content-type": "application/json"}
    if config.tenant_id:
        headers["X-Tenant-Id"] = config.tenant_id
    days = int(env("LS_LOOKBACK_DAYS", "7"))
    query = f"SELECT count(*) AS n FROM runs WHERE start_time >= now() - INTERVAL '{days} days'"
    for row in stream_query(config.host, headers, query, [env("LS_PROJECT_ID")]):
        print(row[0])
    print("preflight OK")


def quoted_user(user: str) -> str:
    return '"' + user.replace('"', '""') + '"'


def grant_role(value: str) -> str:
    if re.fullmatch(r'"(?:[^"]|"")+"', value):
        name = user_name(value[1:-1].replace('""', '"'))
    elif re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]{0,254}", value):
        name = value.upper()
        value = name
    else:
        raise ValueError(
            "Enter an account role name. Double-quote case-sensitive or special names."
        )
    analyst_role(name)
    if name.upper() == "PUBLIC":
        raise ValueError(
            "Choose a restricted analyst role. PUBLIC includes every user."
        )
    return value


def public_functions(mode: str) -> tuple[str, ...]:
    return (*OAUTH_FUNCTIONS, QUERY_FUNCTION) if mode == "oauth" else (QUERY_FUNCTION,)


def installed_mode(cur, database: str) -> str:
    from snowflake.connector import Error

    try:
        cur.execute(
            f"SHOW USER FUNCTIONS LIKE 'QUERY_ROWS' IN SCHEMA {database}.LANGSMITH_PRIVATE ->> "
            """SELECT "max_num_arguments"::INTEGER FROM $1 WHERE "name" = 'QUERY_ROWS' AND "is_table_function" = 'Y'"""
        )
        helpers = cur.fetchall()
    except Error as exc:
        sys.exit(
            f"Could not inspect the installation in {database}{ui.snowflake_error(exc)}."
        )
    # QUERY_ROWS takes SQL, project IDs and a nonce. OAuth adds four identity arguments.
    if helpers == [(3,)]:
        return "shared-key"
    if helpers == [(7,)]:
        return "oauth"
    sys.exit(
        f"Could not identify a complete, supported LangSmith installation in {database}."
    )


def review_access(config: Installation, role: str) -> None:
    print(
        f"  {role} gets USAGE on {config.database}, {config.schema} and these functions."
    )
    for signature in public_functions(config.mode):
        print(f"    {config.schema}.{signature}")
    if config.users:
        print(f"  Provision missing OAuth identity tags for {', '.join(config.users)}.")
    if config.mode == "shared-key":
        print(
            "  Everyone who can call the query function gets the service key’s access."
        )


def provision_user(cur, config: Installation, name: str) -> None:
    tag = f"{config.schema}.LS_PRINCIPAL_ID"
    user = quoted_user(name)
    cur.execute("SELECT SYSTEM$GET_TAG(?, ?, 'USER')", (tag, user))
    if cur.fetchone()[0] is None:
        # Concurrent first-time grants must choose the same UUID. Recreating either
        # object gives it a new creation timestamp and therefore a fresh principal.
        cur.execute(
            f"SHOW TAGS LIKE 'LS_PRINCIPAL_ID' IN SCHEMA {config.schema} ->> "
            """SELECT CURRENT_ORGANIZATION_NAME(), CURRENT_ACCOUNT(), DATE_PART(epoch_nanosecond, "created_on")
               FROM $1 WHERE "name" = 'LS_PRINCIPAL_ID'"""
        )
        tag_identity = cur.fetchone()
        cur.execute(
            f"SHOW USERS STARTS WITH {sql_str(name)} LIMIT 1 ->> "
            f"""SELECT DATE_PART(epoch_nanosecond, "created_on") FROM $1 WHERE "name" = {sql_str(name)}"""
        )
        user_identity = cur.fetchone()
        if (
            not tag_identity
            or not user_identity
            or None in (*tag_identity, *user_identity)
        ):
            raise ValueError(f"Could not identify {tag} and Snowflake user {user}.")
        principal = uuid5(
            NAMESPACE_OID, json.dumps([*tag_identity, tag, name, *user_identity])
        )
        cur.execute(f"ALTER USER {user} SET TAG {tag} = '{principal}'")

    # This is the same allowlist and manual assignment the public wrappers see.
    cur.execute(
        f"SELECT TAG_VALUE FROM {config.private}.DIRECT_USER_TAGS WHERE OBJECT_NAME COLLATE 'utf8' = ?",
        (name,),
    )
    rows = cur.fetchall()
    if len(rows) == 1:
        value = rows[0][0]
        try:
            parsed = UUID(value) if isinstance(value, str) else None
        except ValueError:
            parsed = None
        if parsed and parsed.int and str(parsed) == value.lower():
            return
    raise ValueError(
        f"Check the direct UUID tag for {user} and its membership in the installed federation user list."
    )


def check_grantee(cur, role: str) -> None:
    from snowflake.connector import Error

    try:
        cur.execute(f"SHOW GRANTS TO ROLE {role}")
    except Error as exc:
        sys.exit(
            f"Could not inspect analyst role {role}{ui.snowflake_error(exc)}. Choose an existing account role."
        )


def grant_access(cur, config: Installation, role: str) -> None:
    from snowflake.connector import Error

    functions = [
        f"FUNCTION {config.schema}.{sig}" for sig in public_functions(config.mode)
    ]
    step = f"inspect {config.mode} functions in {config.database}"
    try:
        for function in functions:
            cur.execute(f"DESCRIBE {function}")
        for user in config.users:
            step = f"provision user {quoted_user(user)}"
            provision_user(cur, config, user)
            ui.done(f"Verified the direct identity tag for {quoted_user(user)}.")
        for obj in [
            f"DATABASE {config.database}",
            f"SCHEMA {config.schema}",
            *functions,
        ]:
            step = f"grant {role} usage on {obj}"
            cur.execute(f"GRANT USAGE ON {obj} TO ROLE {role}")
            ui.done(f"Granted {role} usage on {obj}.")
    except (Error, ValueError, KeyboardInterrupt) as exc:
        details = ui.snowflake_error(exc) if isinstance(exc, Error) else f" {exc}"
        retry = ["setup.py", "grant", "--database", config.database, "--role", role]
        for name in config.users:
            retry.append(f"--user={name}")
        sys.exit(
            f"Could not {step}.{details}\nEarlier statements may have committed. "
            f"After correcting the issue, rerun {shlex.join(retry)}"
        )


def setup_statements(config: Installation, refresh: bool = False) -> list[str]:
    oauth = config.mode == "oauth"
    if refresh and not oauth:
        sys.exit("refresh is only supported for an existing OAuth installation")
    secret = f"{config.private}.CREDENTIAL"
    statements = []
    if not refresh:
        hosts = sorted(
            {urlparse(h).netloc for h in (config.host, config.connector) if h}
        )
        statements = [
            f"USE DATABASE {config.database}",
            f"CREATE SCHEMA {config.private}",
            f"CREATE NETWORK RULE {config.private}.EGRESS MODE = EGRESS TYPE = HOST_PORT VALUE_LIST = ({', '.join(map(sql_str, hosts))})",
            f"CREATE SECRET {secret} TYPE = GENERIC_STRING SECRET_STRING = {sql_str(config.credential)}",
            f"""CREATE EXTERNAL ACCESS INTEGRATION {config.integration}
  ALLOWED_NETWORK_RULES = ({config.private}.EGRESS)
  ALLOWED_AUTHENTICATION_SECRETS = ({secret})
  ENABLED = TRUE""",
        ]
        if oauth:
            statements.append(f"CREATE TAG {config.schema}.LS_PRINCIPAL_ID")
    create = (
        "CREATE OR REPLACE SECURE FUNCTION" if refresh else "CREATE SECURE FUNCTION"
    )
    public_grants = " COPY GRANTS" if refresh else ""
    runtime = """LANGUAGE PYTHON VOLATILE RUNTIME_VERSION = '3.11'
  PACKAGES = ('requests')"""
    access = f"""EXTERNAL_ACCESS_INTEGRATIONS = ({config.integration})
  SECRETS = ('credential' = {secret})"""
    stream = Path(__file__).with_name("stream_query.py").read_text()
    if oauth:
        args = "sf_account STRING, sf_user STRING, sf_session STRING, nonce STRING, principal_id STRING"
        scans = []
        for user in config.users:
            quoted = sql_str(quoted_user(user))
            scans.append(f"""SELECT OBJECT_NAME, TAG_VALUE
  FROM TABLE({config.database}.INFORMATION_SCHEMA.TAG_REFERENCES({quoted}, 'USER'))
  WHERE TAG_DATABASE = '{config.database}' AND TAG_SCHEMA = 'PUBLIC' AND TAG_NAME = 'LS_PRINCIPAL_ID'
    AND DOMAIN = 'USER' AND OBJECT_NAME COLLATE 'utf8' = {sql_str(user)} AND APPLY_METHOD = 'MANUAL'""")
        view = f"{config.private}.DIRECT_USER_TAGS"
        create_view = (
            "CREATE OR REPLACE SECURE VIEW" if refresh else "CREATE SECURE VIEW"
        )
        statements.append(f"{create_view} {view} AS " + " UNION ALL ".join(scans))
        principal = f"""(SELECT IFF(COUNT(*) = 1, MIN(TAG_VALUE), NULL) AS principal_id
  FROM {view} WHERE OBJECT_NAME COLLATE 'utf8' = CURRENT_USER()) AS principal"""
        identity = "CURRENT_ACCOUNT(), CURRENT_USER(), TO_VARCHAR(CURRENT_SESSION()), UUID_STRING(), principal.principal_id"
        query_from = f"{principal}, "
        auth = (
            Path(__file__)
            .with_name("broker.py")
            .read_text()
            .replace("__BROKER_ORIGIN__", config.connector)
        )
        statements.append(f"""{create} {config.private}.SESSION_ACTION(action STRING, {args}, code STRING)
  RETURNS STRING {runtime}
  HANDLER = 'session_action'
  {access}
AS $$
{auth}$$""")
        for action in ("connect", "confirm", "disconnect"):
            arg = "code STRING" if action == "confirm" else ""
            value = "code" if action == "confirm" else "NULL::STRING"
            statements.append(f"""{create} {config.schema}.LANGSMITH_{action.upper()}({arg}){public_grants}
  RETURNS STRING VOLATILE
AS $$ SELECT {config.private}.SESSION_ACTION('{action}', {identity}, {value}) FROM {principal} $$""")
        handler = f"""class LangSmith:
    def process(self, sql, project_ids, account, user, session, nonce, principal_id):
        credential = broker("credential", account, user, session, nonce, principal_id)
        headers = {{"Authorization": "Bearer " + credential["access_token"], "X-Tenant-Id": credential["workspace_id"]}}
        yield from stream_query({config.host!r}, headers, sql, project_ids)
"""
    else:
        query_from = ""
        auth = "import _snowflake"
        handler = f"""class LangSmith:
    def process(self, sql, project_ids, nonce):
        headers = {{"x-api-key": _snowflake.get_generic_secret_string("credential"), "X-Request-Id": nonce}}
        if {bool(config.tenant_id)}:
            headers["X-Tenant-Id"] = {config.tenant_id!r}
        yield from stream_query({config.host!r}, headers, sql, project_ids)
"""
    statements.extend(
        [
            f"""{create} {config.private}.QUERY_ROWS(sql STRING, project_ids ARRAY, {args if oauth else "nonce STRING"})
  RETURNS TABLE (data VARIANT) {runtime}
  HANDLER = 'LangSmith'
  {access}
AS $$
{auth}
{stream}
{handler}$$""",
            f"""{create} {config.schema}.LANGSMITH_QUERY(sql STRING, project_ids ARRAY){public_grants}
  RETURNS TABLE (data VARIANT) VOLATILE
AS $$ SELECT data FROM {query_from}TABLE({config.private}.QUERY_ROWS(sql, project_ids, {identity if oauth else "UUID_STRING()"})) $$""",
        ]
    )
    if refresh:
        statements.extend(
            [
                f"DROP FUNCTION IF EXISTS {config.private}.SESSION_ACTION(STRING, STRING, STRING, STRING, STRING, STRING)",
                f"DROP FUNCTION IF EXISTS {config.private}.QUERY_ROWS(STRING, ARRAY, STRING, STRING, STRING, STRING)",
            ]
        )
    return statements


def check_target(cur, config: Installation, refresh: bool = False) -> None:
    scopes = [f"DATABASE {config.database}", f"SCHEMA {config.schema}"]
    if refresh:
        scopes.append(f"SCHEMA {config.private}")
    for scope in scopes:
        cur.execute(
            f"SHOW FUTURE GRANTS IN {scope} ->> SELECT 1 FROM $1 WHERE \"grant_on\" IS DISTINCT FROM 'TABLE' LIMIT 1"
        )
        if cur.fetchone() is not None:
            sys.exit(
                f"Future grants in {scope}; stop and choose an isolated target before installing or refreshing."
            )
    if refresh:
        for signature in public_functions(config.mode):
            cur.execute(f"DESCRIBE FUNCTION {config.schema}.{signature}")


def apply_installation(cur, config: Installation, refresh=False, progress=None) -> None:
    from snowflake.connector import Error

    statements = setup_statements(config, refresh=refresh)
    try:
        check_target(cur, config, refresh)
    except Error as exc:
        sys.exit(
            f"Could not inspect {config.database}{ui.snowflake_error(exc)}. Check the database, installed objects and role privileges."
        )
    if progress:
        progress("Database and PUBLIC schema passed the future-grant check.")
    for statement in statements:
        # Match only the operation and object name, including for CREATE SECRET.
        match = re.match(
            r"(?:USE|CREATE(?: OR REPLACE)?|DROP) "
            r"(DATABASE|SCHEMA|NETWORK RULE|SECRET|EXTERNAL ACCESS INTEGRATION|TAG|SECURE VIEW|(?:SECURE )?FUNCTION) "
            r"(?:IF EXISTS )?([A-Z_][A-Z0-9_.]*)",
            statement,
        )
        label = (
            f"{match[1].capitalize():<28} {match[2]}"
            if match
            else "Installation statement"
        )
        try:
            run(cur, statement)
        except Error as exc:
            sys.exit(
                f"Stopped at {label}{ui.snowflake_error(exc)}. Inspect existing objects and grants before retrying."
            )
        except KeyboardInterrupt:
            sys.exit(
                "Installation interrupted. Inspect the target for committed objects before retrying."
            )
        if progress:
            progress(label)


def setup(config: Installation, refresh: bool = False) -> None:
    with session(allow_interactive_auth=refresh) as cur:
        apply_installation(cur, config, refresh)
    print("refresh OK" if refresh else "setup OK")


def teardown_statements(config: Installation) -> list[str]:
    objects = [f"FUNCTION {config.schema}.LANGSMITH_QUERY(STRING, ARRAY)"]
    if config.mode == "oauth":
        objects.extend(
            [
                f"FUNCTION {config.schema}.LANGSMITH_CONNECT()",
                f"FUNCTION {config.schema}.LANGSMITH_CONFIRM(STRING)",
                f"FUNCTION {config.schema}.LANGSMITH_DISCONNECT()",
                f"FUNCTION {config.private}.SESSION_ACTION(STRING, STRING, STRING, STRING, STRING, STRING, STRING)",
                f"FUNCTION {config.private}.QUERY_ROWS(STRING, ARRAY, STRING, STRING, STRING, STRING, STRING)",
                f"VIEW {config.private}.DIRECT_USER_TAGS",
                f"TAG {config.schema}.LS_PRINCIPAL_ID",
            ]
        )
    else:
        objects.append(f"FUNCTION {config.private}.QUERY_ROWS(STRING, ARRAY, STRING)")
    objects.extend(
        [
            f"INTEGRATION {config.integration}",
            f"SECRET {config.private}.CREDENTIAL",
            f"NETWORK RULE {config.private}.EGRESS",
        ]
    )
    return [f"DROP {obj};" for obj in objects]


def guided_config(current_user: str) -> Installation:
    print("  Use the regional endpoints verified by your LangSmith operator.")
    print(
        "  oauth       Each analyst links their own LangSmith account (default).\n"
        "  shared-key  Choose this only for a configured LangSmith service key.\n"
        "             Everyone who can call the Snowflake function gets the service key’s access."
    )
    mode = ui.ask("LangSmith access", "oauth", choices=("oauth", "shared-key"))
    host = ui.ask("API origin", DEFAULT_HOST, validate=origin)
    if mode == "oauth":
        connector = ui.ask("Connector origin", DEFAULT_HOST, validate=origin)
        print(
            "  Enter one exact Snowflake user object name per line. Finish with an empty line."
        )
        users = [
            ui.ask("Federation user", current_user, validate=user_name, verbatim=True)
        ]
        while user := ui.ask("Additional user", "", validate=user_name, verbatim=True):
            if user not in users:
                users.append(user)
        return Installation(
            mode=mode,
            host=host,
            connector=connector,
            users=tuple(users),
            credential=ui.ask("Installation secret", secret=True),
        )
    print("  For an organization-scoped key, enter its workspace UUID.")
    tenant_id = ui.ask("Workspace UUID", "", validate=lambda value: str(UUID(value)))
    return Installation(
        mode=mode,
        host=host,
        tenant_id=tenant_id,
        credential=ui.ask("LangSmith service key", secret=True),
    )


def new_integration(cur) -> str:
    from snowflake.connector import Error

    print(
        "  Each installation gets a new account-level integration for its own secret and network rule."
    )
    print(
        "  To query an existing installation from another database, call its fully qualified query function."
    )
    suggested = DEFAULT_INTEGRATION
    while True:
        name = ui.ask("New integration", suggested, validate=identifier)
        try:
            cur.execute(
                f"""SHOW INTEGRATIONS LIKE {sql_str(name)} ->> SELECT 1 FROM $1 WHERE "name" = {sql_str(name)} LIMIT 1"""
            )
        except Error as exc:
            sys.exit(
                "Could not check existing integrations"
                + ui.snowflake_error(exc)
                + ". Use an installer role that can inspect account integrations."
            )
        if cur.fetchone() is None:
            return name
        ui.problem(
            f"{name} already exists. Enter an unused integration name for this installation."
        )
        suggested = None


def guided_install() -> None:
    print(ui.style("LangSmith for Snowflake", "1"))
    print("─" * 48)
    print("Guided installation  ·  Press Enter to accept a default.")
    with ExitStack() as stack:
        ui.section(1, "Snowflake connection")
        cur, (account, user, role, warehouse) = ui.verified_session(stack)
        ui.section(2, "LangSmith configuration")
        config = guided_config(user)
        ui.done("Configuration fields validated.")
        ui.section(3, "Review installation")
        print(
            "  Choose an existing database with a PUBLIC schema and unused installation names."
        )
        config = replace(
            config,
            database=ui.ask("Existing database", DEFAULT_DATABASE, validate=identifier),
            integration=new_integration(cur),
        )
        print("  Choose an existing analyst role with access to its query warehouse.")
        role_to_grant = ui.ask("Grant to analyst role", validate=grant_role)
        check_grantee(cur, role_to_grant)
        print()
        rows = [
            ("Snowflake account", account),
            ("User / role", f"{user} / {role}"),
            ("Warehouse", warehouse),
            ("Database", config.database),
            ("New private schema", config.private),
            ("New integration", config.integration),
            ("LangSmith access", config.mode),
            ("API origin", config.host),
        ]
        if config.mode == "oauth":
            rows.extend(
                [
                    ("Connector origin", config.connector),
                    ("Federation users", ", ".join(config.users)),
                ]
            )
        elif config.tenant_id:
            rows.append(("Workspace UUID", config.tenant_id))
        for label, value in rows:
            print(f"  {label:<22}  {value}")
        print()
        review_access(config, role_to_grant)
        print("  Snowflake commits each statement individually.")
        if not ui.confirm("Install and grant access?", "n"):
            print("Installation cancelled before creating objects.")
            return

        ui.section(4, "Installing")
        apply_installation(cur, config, progress=ui.done)
        grant_access(cur, config, role_to_grant)
    print("\n" + ui.style("Installation complete", "1;32"))
    print(f"  Account           {account}")
    print(f"  Query function    {config.schema}.LANGSMITH_QUERY")
    print(f"  Integration       {config.integration}")
    print(f"  Analyst role      {role_to_grant}")
    if config.mode == "oauth":
        print(
            f"\n  Each listed analyst can now link in their own private terminal "
            f"using {role_to_grant} and {config.database}."
        )
        print(
            "     uv run --no-project --with-requirements requirements.txt link.py link"
        )
    print(
        "\n  To grant access to another role later, run this command and sign in as ACCOUNTADMIN."
    )
    print(
        "     uv run --python 3.14 --no-project --with-requirements requirements.txt "
        f"setup.py grant --database {config.database}"
    )


def guided_grant(args) -> None:
    print(ui.style("Grant access to an installed LangSmith database", "1"))
    with ExitStack() as stack:
        cur, _ = ui.verified_session(stack, required_role="ACCOUNTADMIN")
        database = args.database or ui.ask(
            "Installed database", DEFAULT_DATABASE, validate=identifier
        )
        role = args.role or ui.ask("Grant to analyst role", validate=grant_role)
        check_grantee(cur, role)
        mode = installed_mode(cur, database)
        if mode == "shared-key" and args.user:
            sys.exit("User identity tags apply only to OAuth installations.")
        config = Installation(
            database=database, mode=mode, users=tuple(dict.fromkeys(args.user))
        )
        review_access(config, role)
        if ui.confirm("Apply these grants?", "n"):
            grant_access(cur, config, role)
            ui.done(f"Access granted to {role} in {database}.")
        else:
            print("Grant cancelled.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    install = commands.add_parser("install", help="Install into an existing database")
    modes = install.add_mutually_exclusive_group()
    modes.add_argument(
        "--interactive", action="store_true", help="Run the guided terminal installer"
    )
    modes.add_argument(
        "--non-interactive",
        action="store_true",
        help="Install from environment or .env settings without prompts",
    )
    grant = commands.add_parser(
        "grant", help="Grant an existing analyst role access as ACCOUNTADMIN"
    )
    grant.add_argument("--database", type=identifier, help="Installed database")
    grant.add_argument("--role", type=grant_role, help="Existing analyst account role")
    grant.add_argument(
        "--user",
        type=user_name,
        action="append",
        default=[],
        help="Provision an already listed OAuth federation user (repeatable)",
    )
    for name, help_text in (
        ("refresh", "Update an existing OAuth installation"),
        ("preflight", "Check LangSmith access for the configured service key"),
        ("print-sql", "Print redacted installation SQL for review"),
        ("print-teardown", "Print cleanup SQL for review"),
    ):
        commands.add_parser(name, help=help_text)
    args = parser.parse_args()
    command = args.command
    if (
        command == "grant"
        or command == "install"
        and (args.interactive or (sys.stdin.isatty() and not args.non_interactive))
    ):
        if not all(stream.isatty() for stream in (sys.stdin, sys.stdout, sys.stderr)):
            parser.error(f"Guided {command} requires a private terminal.")
        try:
            if command == "grant":
                guided_grant(args)
            else:
                guided_install()
        except (KeyboardInterrupt, EOFError):
            sys.exit(f"\n{command.capitalize()} cancelled.")
        return

    load_env(Path(__file__).with_name(".env"))
    config = installation_from_env(command)
    if command == "print-teardown":
        print(
            "-- Review only. Verify ownership, tag assignments and dependencies before dropping individual objects.\n"
            "-- Do not run against a partial installation or another installation's names."
        )
        print("\n".join(teardown_statements(config)))
    elif command == "print-sql":
        print(
            "-- Redacted reference only. Use setup.py install for the future-grant preflight and private credential injection."
        )
        print(";\n\n".join(setup_statements(config)) + ";")
    elif command == "preflight":
        preflight(config)
    else:
        setup(config, refresh=command == "refresh")


if __name__ == "__main__":
    main()

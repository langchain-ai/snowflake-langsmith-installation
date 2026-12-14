"""Administer a LangSmith Snowflake federation installation."""

import argparse
import json
import re
import sys
from pathlib import Path
from urllib.parse import urlparse
from uuid import UUID

from snowflake_client import env, identifier, load_env, run, session, sql_str

if __name__ == "__main__":
    load_env(Path(__file__).with_name(".env"))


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


LS_HOST = origin(env("LS_HOST", "https://api.smith.langchain.com"))
LS_TENANT_ID = env("LS_TENANT_ID", required=False)
if LS_TENANT_ID:
    LS_TENANT_ID = str(UUID(LS_TENANT_ID))
DB = identifier(env("SF_TEST_DATABASE", "LANGSMITH_TEST"))
SCHEMA = f"{DB}.PUBLIC"
PRIVATE = f"{DB}.LANGSMITH_PRIVATE"
INTEGRATION = identifier(env("SF_INTEGRATION_NAME", "LANGSMITH_ACCESS"))
MODE = env("LS_AUTH_MODE", "oauth")
if MODE not in ("oauth", "shared-key"):
    sys.exit("LS_AUTH_MODE must be oauth or shared-key")
DAYS = int(env("LS_LOOKBACK_DAYS", "7"))


def ls_headers() -> dict[str, str]:
    headers = {"x-api-key": env("LS_API_KEY"), "content-type": "application/json"}
    if LS_TENANT_ID:
        headers["X-Tenant-Id"] = LS_TENANT_ID
    return headers


def preflight() -> None:
    if MODE != "shared-key":
        sys.exit(
            "OAuth has no local API key preflight. Use link and then test in an authorized Snowflake session."
        )
    from stream_query import stream_query

    query = f"SELECT count(*) AS n FROM runs WHERE start_time >= now() - INTERVAL '{DAYS} days'"
    for row in stream_query(LS_HOST, ls_headers(), query, [env("LS_PROJECT_ID")]):
        print(row[0])
    print("preflight OK")


def setup_statements(redact: bool = False, refresh: bool = False) -> list[str]:
    oauth = MODE == "oauth"
    if refresh and not oauth:
        sys.exit("refresh is only supported for an existing OAuth installation")
    broker = (
        origin(
            env("LS_CONNECTOR_HOST", "https://connector.example" if redact else None)
        )
        if oauth
        else None
    )
    secret = f"{PRIVATE}.CREDENTIAL"
    statements = []
    if not refresh:
        name = "LS_INSTALLATION_SECRET" if oauth else "LS_API_KEY"
        credential = f"REPLACE_{name}" if redact else env(name)
        hosts = sorted({urlparse(h).netloc for h in (LS_HOST, broker) if h})
        statements = [
            f"USE DATABASE {DB}",
            f"CREATE SCHEMA {PRIVATE}",
            f"CREATE NETWORK RULE {PRIVATE}.EGRESS MODE = EGRESS TYPE = HOST_PORT VALUE_LIST = ({', '.join(map(sql_str, hosts))})",
            f"CREATE SECRET {secret} TYPE = GENERIC_STRING SECRET_STRING = {sql_str(credential)}",
            f"""CREATE EXTERNAL ACCESS INTEGRATION {INTEGRATION}
  ALLOWED_NETWORK_RULES = ({PRIVATE}.EGRESS)
  ALLOWED_AUTHENTICATION_SECRETS = ({secret})
  ENABLED = TRUE""",
        ]
        if oauth:
            statements.append(f"CREATE TAG {SCHEMA}.LS_PRINCIPAL_ID")
    create = (
        "CREATE OR REPLACE SECURE FUNCTION" if refresh else "CREATE SECURE FUNCTION"
    )
    public_grants = " COPY GRANTS" if refresh else ""
    runtime = """LANGUAGE PYTHON VOLATILE RUNTIME_VERSION = '3.11'
  PACKAGES = ('requests')"""
    access = f"""EXTERNAL_ACCESS_INTEGRATIONS = ({INTEGRATION})
  SECRETS = ('credential' = {secret})"""
    stream = Path(__file__).with_name("stream_query.py").read_text()
    if oauth:
        args = "sf_account STRING, sf_user STRING, sf_session STRING, nonce STRING, principal_id STRING"
        users = json.loads(
            env("SF_FEDERATION_USERS", '["CANARY_USER"]' if redact else None)
        )
        if (
            not isinstance(users, list)
            or not users
            or not all(
                isinstance(user, str) and 0 < len(user) <= 255 and user.isprintable()
                for user in users
            )
        ):
            raise ValueError(
                "SF_FEDERATION_USERS must be a nonempty JSON list of exact user names"
            )
        scans = []
        for user in dict.fromkeys(users):
            quoted = sql_str('"' + user.replace('"', '""') + '"')
            scans.append(f"""SELECT OBJECT_NAME, TAG_VALUE
  FROM TABLE({DB}.INFORMATION_SCHEMA.TAG_REFERENCES({quoted}, 'USER'))
  WHERE TAG_DATABASE = '{DB}' AND TAG_SCHEMA = 'PUBLIC' AND TAG_NAME = 'LS_PRINCIPAL_ID'
    AND DOMAIN = 'USER' AND OBJECT_NAME COLLATE 'utf8' = {sql_str(user)} AND APPLY_METHOD = 'MANUAL'""")
        view = f"{PRIVATE}.DIRECT_USER_TAGS"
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
            .replace("__BROKER_ORIGIN__", broker)
        )
        statements.append(f"""{create} {PRIVATE}.SESSION_ACTION(action STRING, {args}, code STRING)
  RETURNS STRING {runtime}
  HANDLER = 'session_action'
  {access}
AS $$
{auth}$$""")
        for action in ("connect", "confirm", "disconnect"):
            arg = "code STRING" if action == "confirm" else ""
            value = "code" if action == "confirm" else "NULL::STRING"
            statements.append(f"""{create} {SCHEMA}.LANGSMITH_{action.upper()}({arg}){public_grants}
  RETURNS STRING VOLATILE
AS $$ SELECT {PRIVATE}.SESSION_ACTION('{action}', {identity}, {value}) FROM {principal} $$""")
        handler = f"""class LangSmith:
    def process(self, sql, project_ids, account, user, session, nonce, principal_id):
        credential = broker("credential", account, user, session, nonce, principal_id)
        headers = {{"Authorization": "Bearer " + credential["access_token"], "X-Tenant-Id": credential["workspace_id"]}}
        yield from stream_query({LS_HOST!r}, headers, sql, project_ids)
"""
    else:
        query_from = ""
        auth = "import _snowflake"
        handler = f"""class LangSmith:
    def process(self, sql, project_ids, nonce):
        headers = {{"x-api-key": _snowflake.get_generic_secret_string("credential"), "X-Request-Id": nonce}}
        if {bool(LS_TENANT_ID)}:
            headers["X-Tenant-Id"] = {LS_TENANT_ID!r}
        yield from stream_query({LS_HOST!r}, headers, sql, project_ids)
"""
    statements.extend(
        [
            f"""{create} {PRIVATE}.QUERY_ROWS(sql STRING, project_ids ARRAY, {args if oauth else "nonce STRING"})
  RETURNS TABLE (data VARIANT) {runtime}
  HANDLER = 'LangSmith'
  {access}
AS $$
{auth}
{stream}
{handler}$$""",
            f"""{create} {SCHEMA}.LANGSMITH_QUERY(sql STRING, project_ids ARRAY){public_grants}
  RETURNS TABLE (data VARIANT) VOLATILE
AS $$ SELECT data FROM {query_from}TABLE({PRIVATE}.QUERY_ROWS(sql, project_ids, {identity if oauth else "UUID_STRING()"})) $$""",
        ]
    )
    if refresh:
        statements.extend(
            [
                f"DROP FUNCTION IF EXISTS {PRIVATE}.SESSION_ACTION(STRING, STRING, STRING, STRING, STRING, STRING)",
                f"DROP FUNCTION IF EXISTS {PRIVATE}.QUERY_ROWS(STRING, ARRAY, STRING, STRING, STRING, STRING)",
            ]
        )
    return statements


def setup(refresh: bool = False) -> None:
    statements = setup_statements(refresh=refresh)
    with session() as cur:
        scopes = [f"DATABASE {DB}", f"SCHEMA {SCHEMA}"]
        if refresh:
            scopes.append(f"SCHEMA {PRIVATE}")
        for scope in scopes:
            cur.execute(
                f"SHOW FUTURE GRANTS IN {scope} ->> SELECT 1 FROM $1 WHERE \"grant_on\" IS DISTINCT FROM 'TABLE' LIMIT 1"
            )
            if cur.fetchone() is not None:
                sys.exit(
                    f"Future grants in {scope}; stop and choose an isolated target before installing or refreshing."
                )
        if refresh:
            for signature in (
                "LANGSMITH_CONNECT()",
                "LANGSMITH_CONFIRM(STRING)",
                "LANGSMITH_DISCONNECT()",
                "LANGSMITH_QUERY(STRING, ARRAY)",
            ):
                cur.execute(f"DESCRIBE FUNCTION {SCHEMA}.{signature}")
        for statement in statements:
            run(cur, statement)
    print("refresh OK" if refresh else "setup OK")


def teardown_statements() -> list[str]:
    objects = [f"FUNCTION {SCHEMA}.LANGSMITH_QUERY(STRING, ARRAY)"]
    if MODE == "oauth":
        objects.extend(
            [
                f"FUNCTION {SCHEMA}.LANGSMITH_CONNECT()",
                f"FUNCTION {SCHEMA}.LANGSMITH_CONFIRM(STRING)",
                f"FUNCTION {SCHEMA}.LANGSMITH_DISCONNECT()",
                f"FUNCTION {PRIVATE}.SESSION_ACTION(STRING, STRING, STRING, STRING, STRING, STRING, STRING)",
                f"FUNCTION {PRIVATE}.QUERY_ROWS(STRING, ARRAY, STRING, STRING, STRING, STRING, STRING)",
                f"VIEW {PRIVATE}.DIRECT_USER_TAGS",
                f"TAG {SCHEMA}.LS_PRINCIPAL_ID",
            ]
        )
    else:
        objects.append(f"FUNCTION {PRIVATE}.QUERY_ROWS(STRING, ARRAY, STRING)")
    objects.extend(
        [
            f"INTEGRATION {INTEGRATION}",
            f"SECRET {PRIVATE}.CREDENTIAL",
            f"NETWORK RULE {PRIVATE}.EGRESS",
        ]
    )
    return [f"DROP {obj};" for obj in objects]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=("install", "refresh", "preflight", "print-sql", "print-teardown"),
    )
    command = parser.parse_args().command
    if command == "print-teardown":
        print(
            "-- Review only. Verify ownership, tag assignments and dependencies before dropping individual objects.\n"
            "-- Do not run against a partial installation or another installation's names."
        )
        print("\n".join(teardown_statements()))
    elif command == "print-sql":
        print(
            "-- Redacted reference only. Use setup.py install for the future-grant preflight and private credential injection."
        )
        print(";\n\n".join(setup_statements(redact=True)) + ";")
    elif command == "preflight":
        preflight()
    else:
        setup(refresh=command == "refresh")


if __name__ == "__main__":
    main()

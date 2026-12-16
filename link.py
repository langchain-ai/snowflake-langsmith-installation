"""Link, query, or unlink as a Snowflake analyst."""

import argparse
import os
import sys
import time
from contextlib import ExitStack
from pathlib import Path

import installer_terminal as ui
from snowflake_client import (
    DEFAULT_DATABASE,
    env,
    identifier,
    load_env,
    run,
    session,
    sql_str,
)

if __name__ == "__main__":
    load_env(Path(__file__).with_name(".env.analyst"))


def configured_schema() -> str:
    return identifier(env("SF_TEST_DATABASE", DEFAULT_DATABASE)) + ".PUBLIC"


def ls_call(sql: str) -> str:
    return f"TABLE({configured_schema()}.LANGSMITH_QUERY({sql_str(sql)}, ARRAY_CONSTRUCT({sql_str(env('LS_PROJECT_ID'))})))"


def print_rows(cur, rows) -> None:
    cols = [d[0] for d in cur.description]
    print("   " + " | ".join(cols))
    for row in rows[:25]:
        print("   " + " | ".join(str(v) for v in row))
    print(f"   ({len(rows)} rows)\n")


def test_queries() -> list[tuple[str, str]]:
    days = int(env("LS_LOOKBACK_DAYS", "7"))
    window = f"start_time >= now() - INTERVAL '{days} days'"
    tests = [
        (
            "a) smoke test: run counts by type",
            f"SELECT data FROM {ls_call(f'SELECT run_type, count(*) AS n FROM runs WHERE {window} GROUP BY 1')}",
        ),
        (
            "b) typed columns: top root runs by count and cost",
            f"""SELECT data:name::string AS name, data:runs::int AS runs, data:cost::float AS cost
FROM {ls_call(f"SELECT name, count(*) AS runs, sum(total_cost) AS cost FROM runs WHERE {window} AND is_root GROUP BY 1 ORDER BY 2 DESC LIMIT 20")}""",
        ),
        (
            "c) join LangSmith with Snowflake data (inline Snowflake table of run types)",
            f"""WITH ls AS (
  SELECT data:run_type::string AS run_type, data:n::int AS n
  FROM {ls_call(f"SELECT run_type, count(*) AS n FROM runs WHERE {window} GROUP BY 1")}
), sf AS (
  SELECT column1 AS run_type, column2 AS label
  FROM VALUES ('llm', 'Model call'), ('chain', 'Chain step'), ('tool', 'Tool call'), ('retriever', 'Retrieval')
)
SELECT ls.run_type, sf.label, ls.n FROM ls LEFT JOIN sf ON sf.run_type = ls.run_type ORDER BY ls.n DESC""",
        ),
    ]
    join_table = env("SF_JOIN_TABLE", required=False)
    metadata_key = env("LS_METADATA_KEY", required=False)
    join_column = env("SF_JOIN_COLUMN", "ID")
    if join_table and metadata_key:
        inner = (
            f"SELECT metadata ->> '{metadata_key}' AS join_key, count(*) AS runs, sum(total_cost) AS cost "
            f"FROM runs WHERE {window} GROUP BY 1"
        )
        tests.append(
            (
                f"d) join with {join_table} on metadata ->> '{metadata_key}' = {join_column}",
                f"""WITH ls AS (
  SELECT data:join_key::string AS join_key, data:runs::int AS runs, data:cost::float AS cost FROM {ls_call(inner)}
)
SELECT t.*, ls.runs, ls.cost FROM ls JOIN {join_table} t ON t.{join_column}::string = ls.join_key LIMIT 50""",
            )
        )
    return tests


def confirm(cur, schema: str) -> None:
    code = ui.ask("Browser confirmation code", secret=True).strip()
    if not code:
        raise ValueError("A confirmation code is required")
    for attempt in range(4):
        cur.execute(f"SELECT {schema}.LANGSMITH_CONFIRM(?)", (code,))
        status = cur.fetchone()
        if status == ("Confirmed",):
            return
        if status != ("Pending",) or attempt == 3:
            raise ValueError(
                "Session confirmation failed. Unlink and restart enrollment."
            )
        time.sleep(5 * (attempt + 1))


def has_analyst_settings() -> bool:
    required = (
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_ROLE",
        "SNOWFLAKE_WAREHOUSE",
        "SF_TEST_DATABASE",
    )
    browser = os.getenv("SNOWFLAKE_AUTHENTICATOR", "").lower() == "externalbrowser"
    return all(os.getenv(key) for key in required) and (
        browser or bool(os.getenv("SNOWFLAKE_PASSWORD"))
    )


def disconnect(cur, schema: str) -> None:
    if run(cur, f"SELECT {schema}.LANGSMITH_DISCONNECT()") != [("Disconnected",)]:
        raise ValueError(
            "Snowflake did not confirm the disconnect. Check the link before continuing."
        )


def link(*, relink: bool = False) -> None:
    if not all(stream.isatty() for stream in (sys.stdin, sys.stdout, sys.stderr)):
        sys.exit(
            "OAuth linking requires a private, unrecorded interactive terminal; do not redirect its output."
        )
    from snowflake.connector import Error

    print(ui.style("Link your LangSmith account to Snowflake", "1"))
    ui.section(1, "Snowflake analyst connection", total=2)
    step = "Snowflake connection"
    try:
        with ExitStack() as stack:
            if has_analyst_settings():
                cur = stack.enter_context(session(analyst=True))
                schema = configured_schema()
                ui.done(f"Connected using your analyst settings for {schema}.")
            else:
                cur, _ = ui.verified_session(stack, analyst=True)
                database = ui.ask(
                    "Installed database",
                    os.getenv("SF_TEST_DATABASE") or DEFAULT_DATABASE,
                    validate=identifier,
                )
                schema = f"{database}.PUBLIC"
            ui.section(2, "Authorize in LangSmith", total=2)
            step = "Session setup"
            run(cur, "ALTER SESSION SET USE_CACHED_RESULT = FALSE")
            if relink:
                account, user = run(cur, "SELECT CURRENT_ACCOUNT(), CURRENT_USER()")[0]
                print(
                    f"  Relinking disconnects {user} across all sessions for {schema} in {account}."
                )
                if not ui.confirm("Disconnect and link again?", "n"):
                    print("Relinking cancelled.")
                    return
                step = f"{schema}.LANGSMITH_DISCONNECT()"
                disconnect(cur, schema)
                ui.done(
                    "Disconnected. If approval is interrupted, resume with link.py link."
                )
            step = f"{schema}.LANGSMITH_CONNECT()"
            url = run(cur, f"SELECT {schema}.LANGSMITH_CONNECT()")[0][0]
            print(
                "  Open your private link. Verify the sign-in host and workspace, then authorize as yourself."
            )
            print(f"  {url}")
            step = f"{schema}.LANGSMITH_CONFIRM"
            confirm(cur, schema)
    except (KeyboardInterrupt, EOFError):
        sys.exit("\nLinking cancelled.")
    except Error as exc:
        if step.endswith(".LANGSMITH_CONNECT()") and "Already linked" in str(exc):
            sys.exit(
                "This Snowflake user is already linked. You can query LangSmith. "
                "To repeat browser approval, run link.py relink."
            )
        message = f"{step} failed{ui.snowflake_error(exc)}."
        if step.endswith(".LANGSMITH_CONNECT()") and exc.errno == 100357 and not relink:
            message += (
                " The Snowflake function failed before returning an approval link. "
                "If this user has already linked, changing roles keeps that link active. "
                "Use link.py relink to repeat browser approval."
            )
        sys.exit(message)
    except ValueError as exc:
        sys.exit(str(exc))
    ui.done(f"Linked. You can query {schema}.LANGSMITH_QUERY as this Snowflake user.")
    print(
        "  By default, link again after 30 idle days or 90 days from browser approval, whichever comes first. Your region may require linking sooner."
    )


def unlink() -> None:
    with session(analyst=True) as cur:
        run(cur, "ALTER SESSION SET USE_CACHED_RESULT = FALSE")
        try:
            disconnect(cur, configured_schema())
        except ValueError as exc:
            sys.exit(str(exc))
    print("Disconnected")


def test() -> None:
    with session(analyst=True) as cur:
        run(cur, f"USE SCHEMA {configured_schema()}")
        run(cur, "ALTER SESSION SET USE_CACHED_RESULT = FALSE")
        for title, statement in test_queries():
            print(f"== {title}")
            print_rows(cur, run(cur, statement))
    print("all tests OK")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=("link", "relink", "test", "unlink"),
        nargs="?",
        default="link",
    )
    command = parser.parse_args().command
    if command in ("link", "relink"):
        link(relink=command == "relink")
    elif command == "test":
        test()
    else:
        unlink()


if __name__ == "__main__":
    main()

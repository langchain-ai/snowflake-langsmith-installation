"""Link, query, or unlink as a Snowflake analyst."""

import argparse
import getpass
import sys
import time
import warnings
from pathlib import Path

from snowflake_client import env, identifier, load_env, run, session, sql_str

if __name__ == "__main__":
    load_env(Path(__file__).with_name(".env.analyst"))
SCHEMA = identifier(env("SF_TEST_DATABASE", "LANGSMITH_TEST")) + ".PUBLIC"
DAYS = int(env("LS_LOOKBACK_DAYS", "7"))


def ls_call(sql: str) -> str:
    return f"TABLE({SCHEMA}.LANGSMITH_QUERY({sql_str(sql)}, ARRAY_CONSTRUCT({sql_str(env('LS_PROJECT_ID'))})))"


def print_rows(cur, rows) -> None:
    cols = [d[0] for d in cur.description]
    print("   " + " | ".join(cols))
    for row in rows[:25]:
        print("   " + " | ".join(str(v) for v in row))
    print(f"   ({len(rows)} rows)\n")


def test_queries() -> list[tuple[str, str]]:
    window = f"start_time >= now() - INTERVAL '{DAYS} days'"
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


def confirm(cur) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        code = getpass.getpass("Private confirmation code from the browser: ").strip()
    if not code:
        raise ValueError("A confirmation code is required")
    for attempt in range(4):
        cur.execute(f"SELECT {SCHEMA}.LANGSMITH_CONFIRM(?)", (code,))
        status = cur.fetchone()
        if status == ("Confirmed",):
            return
        if status != ("Pending",) or attempt == 3:
            raise ValueError(
                "Session confirmation failed. Unlink and restart enrollment."
            )
        time.sleep(5 * (attempt + 1))


def link() -> None:
    if not all(stream.isatty() for stream in (sys.stdin, sys.stdout, sys.stderr)):
        sys.exit(
            "OAuth linking requires a private, unrecorded interactive terminal; do not redirect its output."
        )
    with session(analyst=True) as cur:
        run(cur, "ALTER SESSION SET USE_CACHED_RESULT = FALSE")
        url = run(cur, f"SELECT {SCHEMA}.LANGSMITH_CONNECT()")[0][0]
        print(f"Open your private link and authorize: {url}")
        confirm(cur)
    print(
        "Linked. Other sessions for this Snowflake user can now query. By default, link "
        "again after 30 days without successful credential use or 90 days from browser "
        "approval, whichever comes first. Your region may require linking sooner."
    )


def unlink() -> None:
    with session(analyst=True) as cur:
        run(cur, "ALTER SESSION SET USE_CACHED_RESULT = FALSE")
        run(cur, f"SELECT {SCHEMA}.LANGSMITH_DISCONNECT()")
    print("Disconnected")


def test() -> None:
    with session(analyst=True) as cur:
        run(cur, f"USE SCHEMA {SCHEMA}")
        run(cur, "ALTER SESSION SET USE_CACHED_RESULT = FALSE")
        for title, statement in test_queries():
            print(f"== {title}")
            print_rows(cur, run(cur, statement))
    print("all tests OK")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=("link", "test", "unlink"), nargs="?", default="link"
    )
    {"link": link, "test": test, "unlink": unlink}[parser.parse_args().command]()


if __name__ == "__main__":
    main()

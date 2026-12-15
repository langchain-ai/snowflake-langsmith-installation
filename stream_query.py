"""Snowflake handler source, embedded by the installer."""

import json

import requests


def events(lines):
    event = None
    data = []
    for line in lines:
        if not line:
            if event is None and data:
                raise ValueError("Missing LangSmith event type")
            if event is not None:
                yield event, "\n".join(data)
            event, data = None, []
        else:
            field, _, value = line.partition(b":")
            if field == b"event":
                event = value.removeprefix(b" ").decode("utf-8")
            elif field == b"data":
                data.append(value.removeprefix(b" ").decode("utf-8"))


def rows(lines):
    columns = None
    truncated = None
    reason = None
    count = 0
    for event, data in events(lines):
        if event == "error":
            problem = json.loads(data)
            detail = problem.get("detail") or problem.get("title", "query failed")
            raise ValueError(f"LangSmith SQL error ({problem['status']}): {detail}")
        if event == "end":
            if truncated is True:
                raise ValueError(
                    f"LangSmith result truncated ({reason}); aggregate or add LIMIT"
                )
            if truncated is not False:
                raise ValueError("Missing LangSmith query footer")
            return
        if event != "data":
            raise ValueError("Unexpected LangSmith stream event")
        for patch in json.loads(data):
            op, path, value = patch["op"], patch["path"], patch["value"]
            if (op, path) == ("add", "") and columns is None and value["rows"] == []:
                columns = []
            elif columns is None:
                raise ValueError("Missing LangSmith stream header")
            elif (op, path) == ("replace", "/columns"):
                columns = [c["name"] for c in value]
                if len(set(columns)) != len(columns):
                    raise ValueError(
                        "Use distinct column aliases in the LangSmith query"
                    )
            elif (op, path) == ("add", "/rows/-"):
                count += 1
                yield (dict(zip(columns, value, strict=True)),)
            elif (op, path) == ("replace", "/row_count"):
                if count != value:
                    raise ValueError("Incomplete LangSmith row batch")
            elif (op, path) == ("replace", "/is_truncated"):
                truncated = value
            elif (op, path) == ("replace", "/truncation_reason"):
                reason = value
            elif op != "replace" or path not in (
                "/execution_time_ms",
                "/warnings",
            ):
                raise ValueError("Unexpected LangSmith query patch")
    raise ValueError("LangSmith query stream closed without end")


def stream_query(host, headers, sql, project_ids):
    with requests.post(
        host + "/v2/sql/query",
        headers={**headers, "Accept": "text/event-stream"},
        json={"query": sql, "project_ids": project_ids},
        timeout=(10, 60),
        stream=True,
        allow_redirects=False,
    ) as response:
        if response.status_code != 200:
            raise ValueError(f"LangSmith SQL returned HTTP {response.status_code}")
        if (
            response.headers.get("Content-Type", "").split(";", 1)[0].lower()
            != "text/event-stream"
        ):
            raise ValueError("LangSmith SQL streaming is not available on this host")
        yield from rows(response.iter_lines(chunk_size=65536))

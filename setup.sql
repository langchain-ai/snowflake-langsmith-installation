-- Redacted reference only. Use setup.py install for the future-grant preflight and private credential injection.
USE DATABASE LANGSMITH_TEST;

CREATE SCHEMA LANGSMITH_TEST.LANGSMITH_PRIVATE;

CREATE NETWORK RULE LANGSMITH_TEST.LANGSMITH_PRIVATE.EGRESS MODE = EGRESS TYPE = HOST_PORT VALUE_LIST = ('api.smith.langchain.com', 'connector.example');

CREATE SECRET LANGSMITH_TEST.LANGSMITH_PRIVATE.CREDENTIAL TYPE = GENERIC_STRING SECRET_STRING = 'REPLACE_LS_INSTALLATION_SECRET';

CREATE EXTERNAL ACCESS INTEGRATION LANGSMITH_ACCESS
  ALLOWED_NETWORK_RULES = (LANGSMITH_TEST.LANGSMITH_PRIVATE.EGRESS)
  ALLOWED_AUTHENTICATION_SECRETS = (LANGSMITH_TEST.LANGSMITH_PRIVATE.CREDENTIAL)
  ENABLED = TRUE;

CREATE TAG LANGSMITH_TEST.PUBLIC.LS_PRINCIPAL_ID;

CREATE SECURE VIEW LANGSMITH_TEST.LANGSMITH_PRIVATE.DIRECT_USER_TAGS AS SELECT OBJECT_NAME, TAG_VALUE
  FROM TABLE(LANGSMITH_TEST.INFORMATION_SCHEMA.TAG_REFERENCES('"CANARY_USER"', 'USER'))
  WHERE TAG_DATABASE = 'LANGSMITH_TEST' AND TAG_SCHEMA = 'PUBLIC' AND TAG_NAME = 'LS_PRINCIPAL_ID'
    AND DOMAIN = 'USER' AND OBJECT_NAME COLLATE 'utf8' = 'CANARY_USER' AND APPLY_METHOD = 'MANUAL';

CREATE SECURE FUNCTION LANGSMITH_TEST.LANGSMITH_PRIVATE.SESSION_ACTION(action STRING, sf_account STRING, sf_user STRING, sf_session STRING, nonce STRING, principal_id STRING, code STRING)
  RETURNS STRING LANGUAGE PYTHON VOLATILE RUNTIME_VERSION = '3.11'
  PACKAGES = ('requests')
  HANDLER = 'session_action'
  EXTERNAL_ACCESS_INTEGRATIONS = (LANGSMITH_ACCESS)
  SECRETS = ('credential' = LANGSMITH_TEST.LANGSMITH_PRIVATE.CREDENTIAL)
AS $$
"""Snowflake handler source for the private OAuth helpers."""

from uuid import UUID

import _snowflake
import requests

BROKER = "https://connector.example"


def broker(action, account, user, session, nonce, principal_id, code=None):
    if not all((account, user, session, nonce)):
        raise ValueError("A Snowflake user session is required")
    try:
        principal = UUID(principal_id if isinstance(principal_id, str) else "")
        if not principal.int or str(principal) != principal_id.lower():
            raise ValueError
    except ValueError:
        raise ValueError(
            "Administrator must provision a valid LS_PRINCIPAL_ID user tag"
        ) from None
    payload = {
        "account": account,
        "user": user,
        "session": session,
        "principal_id": str(principal),
    }
    if action == "confirm":
        if not isinstance(code, str) or not code.strip():
            raise ValueError("A confirmation code is required")
        payload["code"] = code
    with requests.post(
        BROKER + "/snowflake/v1/" + action,
        headers={
            "Authorization": "Bearer "
            + _snowflake.get_generic_secret_string("credential"),
            "X-Request-Id": nonce,
        },
        json=payload,
        timeout=(10, 30),
        allow_redirects=False,
    ) as response:
        if response.status_code == 409:
            detail = response.json().get("detail")
            if (
                action == "confirm"
                and detail == "authorization pending; retry in a few seconds"
            ):
                return {"pending": True}
            if (
                action == "connect"
                and detail == "already linked; disconnect before linking again"
            ):
                raise ValueError(
                    "Already linked. Use a fresh session to query, or unlink first."
                )
            raise ValueError(
                "Not linked; use the private link command to connect and confirm"
            )
        if response.status_code != 200:
            raise ValueError(
                f"LangSmith connector returned HTTP {response.status_code}"
            )
        return response.json()


def session_action(action, account, user, session, nonce, principal_id, code):
    if action == "confirm":
        status = broker(action, account, user, session, nonce, principal_id, code)
        if status.get("pending") is True:
            return "Pending"
        if status.get("confirmed") is True:
            return "Confirmed"
        raise ValueError("Session confirmation failed")
    if action == "connect":
        return broker(action, account, user, session, nonce, principal_id)[
            "verification_uri_complete"
        ]
    if (
        action == "disconnect"
        and broker(action, account, user, session, nonce, principal_id)["disconnected"]
        is True
    ):
        return "Disconnected"
    raise ValueError("Unexpected LangSmith session action or response")
$$;

CREATE SECURE FUNCTION LANGSMITH_TEST.PUBLIC.LANGSMITH_CONNECT()
  RETURNS STRING VOLATILE
AS $$ SELECT LANGSMITH_TEST.LANGSMITH_PRIVATE.SESSION_ACTION('connect', CURRENT_ACCOUNT(), CURRENT_USER(), TO_VARCHAR(CURRENT_SESSION()), UUID_STRING(), principal.principal_id, NULL::STRING) FROM (SELECT IFF(COUNT(*) = 1, MIN(TAG_VALUE), NULL) AS principal_id
  FROM LANGSMITH_TEST.LANGSMITH_PRIVATE.DIRECT_USER_TAGS WHERE OBJECT_NAME COLLATE 'utf8' = CURRENT_USER()) AS principal $$;

CREATE SECURE FUNCTION LANGSMITH_TEST.PUBLIC.LANGSMITH_CONFIRM(code STRING)
  RETURNS STRING VOLATILE
AS $$ SELECT LANGSMITH_TEST.LANGSMITH_PRIVATE.SESSION_ACTION('confirm', CURRENT_ACCOUNT(), CURRENT_USER(), TO_VARCHAR(CURRENT_SESSION()), UUID_STRING(), principal.principal_id, code) FROM (SELECT IFF(COUNT(*) = 1, MIN(TAG_VALUE), NULL) AS principal_id
  FROM LANGSMITH_TEST.LANGSMITH_PRIVATE.DIRECT_USER_TAGS WHERE OBJECT_NAME COLLATE 'utf8' = CURRENT_USER()) AS principal $$;

CREATE SECURE FUNCTION LANGSMITH_TEST.PUBLIC.LANGSMITH_DISCONNECT()
  RETURNS STRING VOLATILE
AS $$ SELECT LANGSMITH_TEST.LANGSMITH_PRIVATE.SESSION_ACTION('disconnect', CURRENT_ACCOUNT(), CURRENT_USER(), TO_VARCHAR(CURRENT_SESSION()), UUID_STRING(), principal.principal_id, NULL::STRING) FROM (SELECT IFF(COUNT(*) = 1, MIN(TAG_VALUE), NULL) AS principal_id
  FROM LANGSMITH_TEST.LANGSMITH_PRIVATE.DIRECT_USER_TAGS WHERE OBJECT_NAME COLLATE 'utf8' = CURRENT_USER()) AS principal $$;

CREATE SECURE FUNCTION LANGSMITH_TEST.LANGSMITH_PRIVATE.QUERY_ROWS(sql STRING, project_ids ARRAY, sf_account STRING, sf_user STRING, sf_session STRING, nonce STRING, principal_id STRING)
  RETURNS TABLE (data VARIANT) LANGUAGE PYTHON VOLATILE RUNTIME_VERSION = '3.11'
  PACKAGES = ('requests')
  HANDLER = 'LangSmith'
  EXTERNAL_ACCESS_INTEGRATIONS = (LANGSMITH_ACCESS)
  SECRETS = ('credential' = LANGSMITH_TEST.LANGSMITH_PRIVATE.CREDENTIAL)
AS $$
"""Snowflake handler source for the private OAuth helpers."""

from uuid import UUID

import _snowflake
import requests

BROKER = "https://connector.example"


def broker(action, account, user, session, nonce, principal_id, code=None):
    if not all((account, user, session, nonce)):
        raise ValueError("A Snowflake user session is required")
    try:
        principal = UUID(principal_id if isinstance(principal_id, str) else "")
        if not principal.int or str(principal) != principal_id.lower():
            raise ValueError
    except ValueError:
        raise ValueError(
            "Administrator must provision a valid LS_PRINCIPAL_ID user tag"
        ) from None
    payload = {
        "account": account,
        "user": user,
        "session": session,
        "principal_id": str(principal),
    }
    if action == "confirm":
        if not isinstance(code, str) or not code.strip():
            raise ValueError("A confirmation code is required")
        payload["code"] = code
    with requests.post(
        BROKER + "/snowflake/v1/" + action,
        headers={
            "Authorization": "Bearer "
            + _snowflake.get_generic_secret_string("credential"),
            "X-Request-Id": nonce,
        },
        json=payload,
        timeout=(10, 30),
        allow_redirects=False,
    ) as response:
        if response.status_code == 409:
            detail = response.json().get("detail")
            if (
                action == "confirm"
                and detail == "authorization pending; retry in a few seconds"
            ):
                return {"pending": True}
            if (
                action == "connect"
                and detail == "already linked; disconnect before linking again"
            ):
                raise ValueError(
                    "Already linked. Use a fresh session to query, or unlink first."
                )
            raise ValueError(
                "Not linked; use the private link command to connect and confirm"
            )
        if response.status_code != 200:
            raise ValueError(
                f"LangSmith connector returned HTTP {response.status_code}"
            )
        return response.json()


def session_action(action, account, user, session, nonce, principal_id, code):
    if action == "confirm":
        status = broker(action, account, user, session, nonce, principal_id, code)
        if status.get("pending") is True:
            return "Pending"
        if status.get("confirmed") is True:
            return "Confirmed"
        raise ValueError("Session confirmation failed")
    if action == "connect":
        return broker(action, account, user, session, nonce, principal_id)[
            "verification_uri_complete"
        ]
    if (
        action == "disconnect"
        and broker(action, account, user, session, nonce, principal_id)["disconnected"]
        is True
    ):
        return "Disconnected"
    raise ValueError("Unexpected LangSmith session action or response")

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

class LangSmith:
    def process(self, sql, project_ids, account, user, session, nonce, principal_id):
        credential = broker("credential", account, user, session, nonce, principal_id)
        headers = {"Authorization": "Bearer " + credential["access_token"], "X-Tenant-Id": credential["workspace_id"]}
        yield from stream_query('https://api.smith.langchain.com', headers, sql, project_ids)
$$;

CREATE SECURE FUNCTION LANGSMITH_TEST.PUBLIC.LANGSMITH_QUERY(sql STRING, project_ids ARRAY)
  RETURNS TABLE (data VARIANT) VOLATILE
AS $$ SELECT data FROM (SELECT IFF(COUNT(*) = 1, MIN(TAG_VALUE), NULL) AS principal_id
  FROM LANGSMITH_TEST.LANGSMITH_PRIVATE.DIRECT_USER_TAGS WHERE OBJECT_NAME COLLATE 'utf8' = CURRENT_USER()) AS principal, TABLE(LANGSMITH_TEST.LANGSMITH_PRIVATE.QUERY_ROWS(sql, project_ids, CURRENT_ACCOUNT(), CURRENT_USER(), TO_VARCHAR(CURRENT_SESSION()), UUID_STRING(), principal.principal_id)) $$;

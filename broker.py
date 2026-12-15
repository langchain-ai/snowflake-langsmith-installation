"""Snowflake handler source for the private OAuth helpers."""

from uuid import UUID

import _snowflake
import requests

BROKER = "__BROKER_ORIGIN__"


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

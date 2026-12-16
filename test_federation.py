import ast
import io
import json
import runpy
import sys
import tempfile
import unittest
from itertools import chain
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import link
import setup
import snowflake_client
from stream_query import rows, stream_query


def event(name, data):
    return [b"event: " + name.encode(), b"data: " + data.encode(), b""]


def patches(*entries):
    return event(
        "data",
        json.dumps(
            [dict(zip(("op", "path", "value"), entry)) for entry in entries],
            ensure_ascii=False,
        ),
    )


PRINCIPAL = "10290329-0e53-4145-8d8b-e0a1a377916c"

HEADER = patches(("add", "", {"rows": [], "columns": [], "is_truncated": False}))
BATCH = patches(
    ("replace", "/columns", [{"name": "city", "data_type": "string"}]),
    ("add", "/rows/-", ["Zürich"]),
    ("replace", "/row_count", 1),
)
END = event("end", "")


class StreamTests(unittest.TestCase):
    def test_incremental(self):
        consumed_footer = False

        def footer():
            nonlocal consumed_footer
            consumed_footer = True
            yield from patches(
                ("replace", "/is_truncated", False),
                ("replace", "/truncation_reason", None),
            )
            yield from END

        results = rows(chain([b": heartbeat", b""], HEADER, BATCH, footer()))
        self.assertEqual(next(results), ({"city": "Zürich"},))
        self.assertFalse(consumed_footer)
        self.assertEqual(list(results), [])
        self.assertTrue(consumed_footer)

    def test_incomplete_batch(self):
        with self.assertRaisesRegex(ValueError, "Incomplete LangSmith row batch"):
            list(rows(HEADER + BATCH + patches(("replace", "/row_count", 2))))

    def test_empty_result(self):
        self.assertEqual(
            list(rows(HEADER + patches(("replace", "/is_truncated", False)) + END)), []
        )

    def test_partial_rows_do_not_turn_failures_into_success(self):
        for tail, message in [
            ([], "without end"),
            (END, "Missing LangSmith query footer"),
            (
                event("error", '{"status":504,"detail":"query timed out"}'),
                "query timed out",
            ),
            (
                patches(
                    ("replace", "/is_truncated", True),
                    ("replace", "/truncation_reason", "row_limit"),
                )
                + END,
                "row_limit",
            ),
        ]:
            with self.subTest(message=message):
                result = rows(HEADER + BATCH + tail)
                next(result)
                with self.assertRaisesRegex(ValueError, message):
                    list(result)

    @patch("stream_query.requests.post")
    def test_read_only_stream_request(self, post):
        response = MagicMock(
            status_code=200, headers={"Content-Type": "application/json"}
        )
        post.return_value.__enter__.return_value = response
        with self.assertRaisesRegex(ValueError, "streaming is not available"):
            list(
                stream_query(
                    "https://ls.example",
                    {"Authorization": "Bearer test"},
                    "select 1",
                    ["p"],
                )
            )
        self.assertEqual(post.call_args.args, ("https://ls.example/v2/sql/query",))
        kwargs = post.call_args.kwargs
        self.assertEqual(kwargs["headers"]["Accept"], "text/event-stream")
        self.assertTrue(kwargs["stream"])
        self.assertFalse(kwargs["allow_redirects"])
        self.assertEqual(kwargs["json"], {"query": "select 1", "project_ids": ["p"]})
        response.iter_lines.assert_not_called()


class InstallerTests(unittest.TestCase):
    def setUp(self):
        self.connect = self.enterContext(patch("snowflake.connector.connect"))
        self.cur = self.connect.return_value.cursor.return_value.__enter__.return_value
        self.cur.fetchone.side_effect = [
            ("ACCT", "ADMIN", "INSTALLER", "WH"),
            None,
            None,
            None,
            None,
        ]
        self.output = self.enterContext(patch("sys.stdout", new_callable=io.StringIO))
        for stream in (sys.stdin, sys.stdout, sys.stderr):
            self.enterContext(patch.object(stream, "isatty", return_value=True))
        self.enterContext(patch.dict("os.environ", {"NO_COLOR": "1"}, clear=True))

    def wizard(self, answers, secrets):
        with (
            patch.object(sys, "argv", ["setup.py", "install"]),
            patch(
                "setup.load_env",
                side_effect=AssertionError("Wizard read settings file"),
            ),
            patch("builtins.input", side_effect=answers),
            patch("getpass.getpass", side_effect=secrets),
        ):
            setup.main()

    def test_guided_oauth_installs_reviewed_targets_and_hides_credentials(self):
        self.cur.fetchone.side_effect = [
            ("ACCT", 'Admin."User', "INSTALLER", "USER_DEFAULT_WH"),
            (1,),
            None,
            None,
            None,
            (None,),
            ("ORG", "ACCT", 111),
            (222,),
            (PRINCIPAL,),
        ]
        self.cur.fetchall.return_value = [(PRINCIPAL,)]
        self.wizard(
            [
                "org-account",
                "admin",
                "INSTALLER",
                "",
                "mfa",
                "",
                "",
                "http://invalid",
                "",
                "",
                "Analyst,One",
                "",
                "invalid db",
                "reporting",
                "existing_access",
                "my_access",
                "PUBLIC",
                "federation_canary",
                "yes",
            ],
            ["private-password", "private-mfa", "private-install-secret"],
        )
        sql = [args.args[0] for args in self.cur.execute.call_args_list]
        self.assertIn("CREATE SCHEMA REPORTING.LANGSMITH_PRIVATE", sql)
        self.assertTrue(
            any(
                s.startswith("CREATE EXTERNAL ACCESS INTEGRATION MY_ACCESS")
                for s in sql
            )
        )
        self.assertTrue(
            any(
                "private-install-secret" in s and s.startswith("CREATE SECRET")
                for s in sql
            )
        )
        self.assertEqual(self.connect.call_args.kwargs["passcode"], "private-mfa")
        self.assertNotIn("warehouse", self.connect.call_args.kwargs)
        output = self.output.getvalue()
        self.assertIn("EXISTING_ACCESS already exists", output)
        self.assertIn("USER_DEFAULT_WH", output)
        self.assertIn("service key’s access", output)
        self.assertIn("link.py link", output)
        tagged = [s for s in sql if s.startswith("ALTER USER")]
        self.assertEqual(len(tagged), 1)
        self.assertRegex(
            tagged[0],
            r"""^ALTER USER "Admin\.""User" SET TAG REPORTING\.PUBLIC\.LS_PRINCIPAL_ID = '[a-f0-9-]{36}'$""",
        )
        self.assertEqual(
            [s for s in sql if s.startswith("GRANT ")],
            [
                f"GRANT USAGE ON {obj} TO ROLE FEDERATION_CANARY"
                for obj in (
                    "DATABASE REPORTING",
                    "SCHEMA REPORTING.PUBLIC",
                    "FUNCTION REPORTING.PUBLIC.LANGSMITH_CONNECT()",
                    "FUNCTION REPORTING.PUBLIC.LANGSMITH_CONFIRM(STRING)",
                    "FUNCTION REPORTING.PUBLIC.LANGSMITH_DISCONNECT()",
                    "FUNCTION REPORTING.PUBLIC.LANGSMITH_QUERY(STRING, ARRAY)",
                )
            ],
        )
        self.assertIn("PUBLIC includes every user", output)
        self.assertTrue(
            any('BROKER = "https://api.smith.langchain.com"' in s for s in sql)
        )
        self.assertIn("Installation complete", output)
        self.assertIn(
            "setup.py grant --database REPORTING",
            output.partition("Installation complete")[2],
        )
        self.assertIn("Analyst,One", output)
        self.assertIn("HTTPS origin", output)
        self.assertIn("identifier", output)
        for hidden in (
            "private-password",
            "private-mfa",
            "private-install-secret",
            "\033[",
        ):
            self.assertNotIn(hidden, output)

    def test_declining_shared_key_install_leaves_database_untouched(self):
        self.wizard(
            [
                "org-account",
                "admin",
                "INSTALLER",
                "",
                "",
                "shared-key",
                "",
                "",
                "",
                "",
                "readers",
                "",
            ],
            ["private-demo-key"],
        )
        self.assertEqual(
            self.connect.call_args.kwargs["authenticator"], "externalbrowser"
        )
        self.assertTrue(
            all(
                c.args[0].startswith(("SELECT ", "SHOW "))
                for c in self.cur.execute.call_args_list
            )
        )
        self.assertNotIn("private-demo-key", self.output.getvalue())
        self.assertIn("cancelled", self.output.getvalue())

    def grant(self, *args, answer="yes", active_role="ACCOUNTADMIN"):
        self.cur.fetchone.side_effect = [("ACCT", "ADMIN", active_role, "WH")]
        with (
            patch.object(
                sys,
                "argv",
                [
                    "setup.py",
                    "grant",
                    "--database",
                    "reporting",
                    "--role",
                    '"Reader.Team"',
                    *args,
                ],
            ),
            patch(
                "builtins.input",
                side_effect=["org-account", "admin", "WH", "mfa", answer],
            ),
            patch("getpass.getpass", side_effect=["private-password", "private-code"]),
            patch(
                "setup.installation_from_env",
                side_effect=AssertionError("Read installation settings"),
            ),
        ):
            setup.main()

    def test_grant_existing_installation_as_accountadmin(self):
        for arity, function_count in [(7, 4), (3, 1)]:
            with self.subTest(arity=arity):
                self.cur.execute.reset_mock()
                self.cur.fetchall.return_value = [(arity,)]
                self.grant()
                self.assertEqual(self.connect.call_args.kwargs["role"], "ACCOUNTADMIN")
                sql = [c.args[0] for c in self.cur.execute.call_args_list]
                self.assertTrue(
                    all(
                        s.startswith(
                            ("SELECT ", "SHOW ", "DESCRIBE ", "GRANT USAGE ON ")
                        )
                        for s in sql
                    )
                )
                grants = [s for s in sql if s.startswith("GRANT")]
                self.assertEqual(len(grants), 2 + function_count)
                self.assertTrue(
                    all(s.endswith(' TO ROLE "Reader.Team"') for s in grants)
                )
                self.assertIn(
                    'GRANT USAGE ON FUNCTION REPORTING.PUBLIC.LANGSMITH_QUERY(STRING, ARRAY) TO ROLE "Reader.Team"',
                    grants,
                )
                self.assertTrue(all("LANGSMITH_PRIVATE" not in s for s in grants))
                if arity == 3:
                    self.assertIn("service key’s access", self.output.getvalue())

    def test_grant_validates_sql_role_identifiers(self):
        for value in (
            "ACCOUNTADMIN",
            '"Public"',
            "reader; DROP ROLE reader",
            '"not closed',
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                setup.grant_role(value)
        self.assertEqual(setup.grant_role("federation$reader"), "FEDERATION$READER")
        self.assertEqual(setup.grant_role('"role ""A"""'), '"role ""A"""')

    def test_grant_stops_before_writing_on_cancel_or_unknown_installation(self):
        self.cur.fetchall.return_value = [(7,)]
        self.grant(answer="n")
        with self.assertRaisesRegex(SystemExit, "active role ACCOUNTADMIN"):
            self.grant(active_role="READER")
        self.cur.fetchall.return_value = [(3,), (7,)]
        with self.assertRaisesRegex(SystemExit, "supported LangSmith installation"):
            self.grant()
        self.assertTrue(
            all(
                c.args[0].startswith(("SELECT ", "SHOW "))
                for c in self.cur.execute.call_args_list
            )
        )

    def test_grant_with_listed_user_preserves_existing_identity(self):
        self.cur.fetchall.side_effect = [[(7,)], [(PRINCIPAL,)]]
        self.cur.fetchone.side_effect = [
            ("ACCT", "ADMIN", "ACCOUNTADMIN", "WH"),
            (PRINCIPAL,),
        ]
        with (
            patch.object(sys, "argv", ["setup.py", "grant", "--user", "Exact.User"]),
            patch(
                "builtins.input",
                side_effect=[
                    "org-account",
                    "admin",
                    "WH",
                    "sso",
                    "reporting",
                    "readers",
                    "yes",
                ],
            ),
        ):
            setup.main()
        self.cur.execute.assert_any_call(
            "SELECT SYSTEM$GET_TAG(?, ?, 'USER')",
            ("REPORTING.PUBLIC.LS_PRINCIPAL_ID", '"Exact.User"'),
        )
        self.assertFalse(
            any(
                c.args[0].startswith("ALTER USER")
                for c in self.cur.execute.call_args_list
            )
        )
        self.assertIn("Access granted to READERS", self.output.getvalue())

    def test_invalid_or_inherited_tag_stops_before_grants(self):
        for tag_rows in [
            [],
            [("not-a-uuid",)],
            [("00000000-0000-0000-0000-000000000000",)],
        ]:
            self.cur.fetchone.side_effect = [(PRINCIPAL,)]
            self.cur.fetchall.return_value = tag_rows
            with (
                self.subTest(tag_rows=tag_rows),
                self.assertRaisesRegex(SystemExit, "direct UUID tag"),
            ):
                setup.grant_access(
                    self.cur, setup.Installation(users=("Analyst",)), "READERS"
                )
            self.assertFalse(
                any(
                    c.args[0].startswith(("ALTER", "GRANT"))
                    for c in self.cur.execute.call_args_list
                )
            )

    def test_first_time_provisioners_agree_until_user_is_recreated(self):
        assignments = []
        for creation_time in (123, 123, 456):
            self.cur.execute.reset_mock()
            self.cur.fetchone.side_effect = [
                (None,),
                ("ORG", "ACCT", 111),
                (creation_time,),
            ]
            self.cur.fetchall.return_value = [(PRINCIPAL,)]
            setup.provision_user(self.cur, setup.Installation(), "Exact.User")
            assignments.append(
                next(
                    c.args[0]
                    for c in self.cur.execute.call_args_list
                    if c.args[0].startswith("ALTER USER")
                )
            )
        self.assertEqual(assignments[0], assignments[1])
        self.assertNotEqual(assignments[0], assignments[2])

    def test_grant_failure_names_retryable_step_without_exposing_sql(self):
        from snowflake.connector import ProgrammingError

        def reject_query_function(sql):
            if sql.startswith("GRANT USAGE ON FUNCTION"):
                raise ProgrammingError(
                    "sensitive raw error", errno=1234, sfqid="failed-query"
                )

        self.cur.execute.side_effect = reject_query_function
        self.cur.fetchall.return_value = [(3,)]
        with self.assertRaisesRegex(
            SystemExit, r"(?s)LANGSMITH_QUERY.*1234.*failed-query.*setup.py grant"
        ) as stopped:
            self.grant()
        self.assertNotIn("sensitive raw error", str(stopped.exception))
        self.assertNotIn("Access granted to", self.output.getvalue())

    def test_analyst_wizard_links_on_the_verified_session_without_settings(self):
        self.cur.fetchone.side_effect = [
            ("ACCT", "ANALYST", "READER", None),
            ("REPORT_WH",),
            ("Confirmed",),
        ]
        self.cur.fetchall.return_value = [("https://signin.example",)]
        with (
            patch.object(sys, "argv", ["link.py", "link"]),
            patch(
                "builtins.input",
                side_effect=[
                    "org-account",
                    "analyst",
                    "SYSADMIN",
                    "READER",
                    "",
                    "mfa",
                    "REPORT_WH",
                    "reporting",
                ],
            ),
            patch(
                "getpass.getpass",
                side_effect=["private-password", "private-mfa", "private-code"],
            ),
        ):
            link.main()
        self.assertEqual(self.connect.call_count, 1)
        self.assertEqual(self.connect.call_args.kwargs["role"], "READER")
        self.assertNotIn("warehouse", self.connect.call_args.kwargs)
        calls = self.cur.execute.call_args_list
        self.assertEqual(calls[0], call("USE SECONDARY ROLES NONE"))
        self.assertIn(call("USE WAREHOUSE IDENTIFIER(?)", ("REPORT_WH",)), calls)
        self.assertEqual(
            calls[-3:],
            [
                call("ALTER SESSION SET USE_CACHED_RESULT = FALSE"),
                call("SELECT REPORTING.PUBLIC.LANGSMITH_CONNECT()"),
                call("SELECT REPORTING.PUBLIC.LANGSMITH_CONFIRM(?)", ("private-code",)),
            ],
        )
        output = self.output.getvalue()
        self.assertIn("Linked.", output)
        self.assertIn("non-admin analyst role", output)
        self.assertNotIn("private-", output)

    def test_relink_checks_disconnect_before_connecting_on_the_same_session(self):
        for consent, status in [("y", "Disconnected"), ("", None), ("y", "Unexpected")]:
            with self.subTest(consent=consent, status=status):
                self.connect.reset_mock()
                self.cur.fetchone.side_effect = [
                    ("ACCT", "ME", "READER", "WH"),
                    ("Confirmed",),
                ]
                self.cur.fetchall.side_effect = [
                    [],
                    [("ACCT", "ME")],
                    [(status,)],
                    [("https://signin.example",)],
                ]
                with (
                    patch.object(sys, "argv", ["link.py", "relink"]),
                    patch(
                        "builtins.input",
                        side_effect=[
                            "acct",
                            "me",
                            "reader",
                            "wh",
                            "sso",
                            "reporting",
                            consent,
                        ],
                    ),
                    patch("getpass.getpass", return_value="private-code"),
                ):
                    if status == "Unexpected":
                        with self.assertRaisesRegex(
                            SystemExit, "did not confirm the disconnect"
                        ):
                            link.main()
                    else:
                        link.main()
                self.connect.assert_called_once()
                actions = [
                    c.args
                    for c in self.cur.execute.call_args_list
                    if "REPORTING.PUBLIC.LANGSMITH_" in c.args[0]
                ]
                expected = []
                if consent == "y":
                    expected.append(("SELECT REPORTING.PUBLIC.LANGSMITH_DISCONNECT()",))
                if status == "Disconnected":
                    expected.extend(
                        [
                            ("SELECT REPORTING.PUBLIC.LANGSMITH_CONNECT()",),
                            (
                                "SELECT REPORTING.PUBLIC.LANGSMITH_CONFIRM(?)",
                                ("private-code",),
                            ),
                        ]
                    )
                self.assertEqual(actions, expected)

    def test_secure_connect_error_names_the_function_without_guessing_or_disconnecting(
        self,
    ):
        from snowflake.connector import ProgrammingError

        def reject_connect(statement):
            if "LANGSMITH_CONNECT()" in statement:
                raise ProgrammingError(
                    "sensitive raw exception", errno=100357, sfqid="failed-query"
                )

        self.cur.execute.side_effect = reject_connect
        self.cur.fetchone.side_effect = [("ACCT", "ME", "READER", "WH")]
        with (
            patch(
                "builtins.input",
                side_effect=["acct", "me", "reader", "wh", "sso", "reporting"],
            ),
            self.assertRaisesRegex(
                SystemExit,
                r"REPORTING.PUBLIC.LANGSMITH_CONNECT\(\).*100357.*failed-query.*If this user has already linked",
            ) as stopped,
        ):
            link.link()
        self.assertNotIn("sensitive raw exception", str(stopped.exception))
        self.assertFalse(
            any("DISCONNECT()" in c.args[0] for c in self.cur.execute.call_args_list)
        )

    def test_ddl_error_reports_object_without_exposing_sql_or_retrying(self):
        from snowflake.connector import ProgrammingError

        def fail_secret(sql):
            if sql.startswith("CREATE SECRET"):
                raise ProgrammingError(sql, errno=1234)

        self.cur.execute.side_effect = fail_secret
        with self.assertRaises(SystemExit) as stopped:
            self.wizard(
                [
                    "org-account",
                    "admin",
                    "INSTALLER",
                    "",
                    "pat",
                    "shared-key",
                    "",
                    "",
                    "",
                    "",
                    "readers",
                    "y",
                ],
                ["private-token", "private-demo-key"],
            )
        self.assertIn("LANGSMITH_PRIVATE.CREDENTIAL", str(stopped.exception))
        self.assertIn("1234", str(stopped.exception))
        self.assertNotIn(
            "private-demo-key", self.output.getvalue() + str(stopped.exception)
        )
        self.assertNotIn("Installation complete", self.output.getvalue())
        self.assertTrue(self.cur.execute.call_args.args[0].startswith("CREATE SECRET"))

    def test_unattended_install_uses_legacy_settings_without_prompting(self):
        settings = {
            "SNOWFLAKE_ACCOUNT": "a",
            "SNOWFLAKE_USER": "u",
            "SNOWFLAKE_ROLE": "r",
            "SNOWFLAKE_WAREHOUSE": "wh",
            "SNOWFLAKE_PASSWORD": "private-token",
            "SF_TEST_DATABASE": "existing",
            "LS_AUTH_MODE": "shared-key",
            "LS_API_KEY": "private-demo-key",
        }
        for tty, flags in [(False, []), (True, ["--non-interactive"])]:
            with (
                self.subTest(tty=tty),
                patch.object(sys.stdin, "isatty", return_value=tty),
                patch.object(sys, "argv", ["setup.py", "install", *flags]),
                patch.dict("os.environ", settings),
                patch("setup.load_env"),
                patch(
                    "builtins.input", side_effect=AssertionError("Unexpected prompt")
                ),
                patch(
                    "getpass.getpass",
                    side_effect=AssertionError("Unexpected secret prompt"),
                ),
            ):
                self.cur.fetchone.side_effect = [None, None]
                setup.main()
                self.cur.execute.assert_any_call(
                    "CREATE SCHEMA EXISTING.LANGSMITH_PRIVATE"
                )
        self.assertNotIn("private-demo-key", self.output.getvalue())

    def test_unattended_missing_passcode_fails_before_connect(self):
        with (
            patch.dict(
                "os.environ",
                {
                    "SNOWFLAKE_ACCOUNT": "a",
                    "SNOWFLAKE_USER": "u",
                    "SNOWFLAKE_ROLE": "r",
                    "SNOWFLAKE_WAREHOUSE": "wh",
                    "SNOWFLAKE_PASSWORD": "pw",
                    "SF_TEST_DATABASE": "db",
                    "SNOWFLAKE_MFA": "1",
                },
            ),
            self.assertRaisesRegex(SystemExit, "SNOWFLAKE_PASSCODE"),
            snowflake_client.session(allow_interactive_auth=False),
        ):
            self.fail("Unexpected connection")
        self.connect.assert_not_called()


class HandlerTests(unittest.TestCase):
    def handlers(self, mode):
        with patch.dict(
            "os.environ",
            {"LS_AUTH_MODE": mode, "LS_CONNECTOR_HOST": "https://connector.example"},
        ):
            return setup.setup_statements(setup.installation_from_env("print-sql"))

    def load_handler(self, sql, handler):
        statement = next(stmt for stmt in sql if f"HANDLER = '{handler}'" in stmt)
        with (
            patch.dict(
                sys.modules,
                {
                    "_snowflake": MagicMock(
                        get_generic_secret_string=lambda _: "installation-only"
                    )
                },
            ),
            tempfile.TemporaryDirectory() as tmp,
        ):
            path = Path(tmp) / "handler.py"
            source = statement.split("$$")[1]
            ast.parse(source, feature_version=(3, 11))
            path.write_text(source)
            return runpy.run_path(str(path))[handler]

    def test_oauth_wrappers_and_generated_worksheet(self):
        config = setup.Installation()
        statements = self.handlers("oauth")
        wrappers = [
            s
            for s in statements
            if s.startswith("CREATE SECURE FUNCTION " + config.schema + ".")
        ]
        self.assertEqual(len(wrappers), 4)
        for sql in wrappers:
            self.assertIn(
                "CURRENT_ACCOUNT(), CURRENT_USER(), TO_VARCHAR(CURRENT_SESSION()), UUID_STRING()",
                sql,
            )
            self.assertIn(
                f"FROM {config.private}.DIRECT_USER_TAGS WHERE OBJECT_NAME COLLATE 'utf8' = CURRENT_USER()",
                sql,
            )
            self.assertNotIn("principal_id", sql.splitlines()[0].lower())
        with patch.dict(
            "os.environ",
            {"SF_FEDERATION_USERS": json.dumps(['Alice."Demo', "O'Brien"])},
        ):
            view = next(
                s for s in self.handlers("oauth") if s.startswith("CREATE SECURE VIEW")
            )
        self.assertIn("TAG_REFERENCES('\"Alice.\"\"Demo\"', 'USER')", view)
        self.assertIn("TAG_REFERENCES('\"O''Brien\"', 'USER')", view)
        self.assertEqual(view.count("APPLY_METHOD = 'MANUAL'"), 2)
        self.assertNotIn("CURRENT_USER()", view)
        self.assertNotIn("x-api-key", "".join(statements))
        self.assertNotIn("GRANT", "".join(statements))

    @patch("requests.post")
    def test_session_identity_and_direct_query(self, post):
        handler = self.load_handler(self.handlers("oauth"), "LangSmith")()
        broker = MagicMock(status_code=200)
        broker.json.return_value = {
            "access_token": "user-only",
            "workspace_id": "linked-workspace",
        }
        api = MagicMock(status_code=200, headers={"Content-Type": "text/event-stream"})
        api.iter_lines.return_value = (
            HEADER + BATCH + patches(("replace", "/is_truncated", False)) + END
        )
        post.return_value.__enter__.side_effect = [broker, api]
        sql = "select 'https://other.example'"
        self.assertEqual(
            list(handler.process(sql, ["p"], "a", "alice", "123", "nonce", PRINCIPAL)),
            [({"city": "Zürich"},)],
        )
        exchange, query = post.call_args_list
        self.assertEqual(
            exchange.args[0], "https://connector.example/snowflake/v1/credential"
        )
        self.assertEqual(
            exchange.kwargs["json"],
            {
                "account": "a",
                "user": "alice",
                "session": "123",
                "principal_id": PRINCIPAL,
            },
        )
        self.assertEqual(
            exchange.kwargs["headers"]["Authorization"], "Bearer installation-only"
        )
        self.assertEqual(query.args[0], setup.DEFAULT_HOST + "/v2/sql/query")
        self.assertEqual(
            query.kwargs["headers"],
            {
                "Authorization": "Bearer user-only",
                "X-Tenant-Id": "linked-workspace",
                "Accept": "text/event-stream",
            },
        )
        self.assertEqual(query.kwargs["json"], {"query": sql, "project_ids": ["p"]})
        self.assertTrue(
            all(not req.kwargs["allow_redirects"] for req in (exchange, query))
        )

    @patch("requests.post")
    def test_no_fallback_on_unlinked_or_denied_session(self, post):
        handler = self.load_handler(self.handlers("oauth"), "LangSmith")()
        for status, message in [(409, "private link command"), (403, "403")]:
            with self.subTest(status=status):
                post.reset_mock()
                post.return_value.__enter__.return_value.status_code = status
                with self.assertRaisesRegex(ValueError, message):
                    list(
                        handler.process(
                            "select 1", ["p"], "a", "alice", "123", "nonce", PRINCIPAL
                        )
                    )
                self.assertEqual(post.call_count, 1)

    @patch("requests.post")
    def test_session_actions_expose_only_user_facing_values(self, post):
        action = self.load_handler(self.handlers("oauth"), "session_action")
        response = post.return_value.__enter__.return_value
        response.status_code = 200
        for op, reply, expected in [
            (
                "connect",
                {"verification_uri_complete": "https://verify.example"},
                "https://verify.example",
            ),
            ("disconnect", {"disconnected": True}, "Disconnected"),
        ]:
            response.json.return_value = {**reply, "access_token": "never-expose"}
            self.assertEqual(
                action(op, "a", "alice", "123", "nonce", PRINCIPAL, None), expected
            )
            self.assertEqual(
                post.call_args.args[0], "https://connector.example/snowflake/v1/" + op
            )
            self.assertEqual(
                post.call_args.kwargs["json"],
                {
                    "account": "a",
                    "user": "alice",
                    "session": "123",
                    "principal_id": PRINCIPAL,
                },
            )
        with self.assertRaises(ValueError):
            action("credential", "a", "alice", "123", "nonce", PRINCIPAL, None)

    @patch("requests.post")
    def test_confirm_binds_code_and_identity_without_exposing_reply(self, post):
        action = self.load_handler(self.handlers("oauth"), "session_action")
        response = post.return_value.__enter__.return_value
        response.status_code = 200
        response.json.return_value = {"confirmed": True, "access_token": "never-expose"}
        self.assertEqual(
            action("confirm", "a", "alice", "123", "nonce", PRINCIPAL, "private-code"),
            "Confirmed",
        )
        self.assertEqual(
            post.call_args.args, ("https://connector.example/snowflake/v1/confirm",)
        )
        self.assertEqual(
            post.call_args.kwargs["json"],
            {
                "account": "a",
                "user": "alice",
                "session": "123",
                "principal_id": PRINCIPAL,
                "code": "private-code",
            },
        )
        self.assertFalse(post.call_args.kwargs["allow_redirects"])
        response.json.return_value = {"confirmed": False}
        with self.assertRaisesRegex(ValueError, "Session confirmation failed"):
            action("confirm", "a", "alice", "123", "nonce", PRINCIPAL, "private-code")
        response.status_code = 409
        response.json.return_value = {
            "detail": "authorization pending; retry in a few seconds"
        }
        self.assertEqual(
            action("confirm", "a", "alice", "123", "nonce", PRINCIPAL, "private-code"),
            "Pending",
        )
        response.status_code = 403
        with self.assertRaisesRegex(
            ValueError, "^LangSmith connector returned HTTP 403$"
        ):
            action("confirm", "a", "alice", "456", "nonce", PRINCIPAL, "private-code")

    @patch("getpass.getpass", return_value="private-code")
    def test_smoke_confirm_uses_server_bind_without_displaying_code(self, prompt):
        cur = MagicMock()
        cur.fetchone.side_effect = [("Pending",), ("Confirmed",)]
        with patch("builtins.print") as output, patch("link.time.sleep"):
            link.confirm(cur, link.configured_schema())
        self.assertEqual(
            cur.execute.call_args_list,
            [
                call(
                    f"SELECT {link.configured_schema()}.LANGSMITH_CONFIRM(?)",
                    ("private-code",),
                )
            ]
            * 2,
        )
        output.assert_not_called()

    @patch("link.session")
    def test_redirected_oauth_link_stops_before_connect(self, connect):
        with (
            patch.object(sys.stdout, "isatty", return_value=False),
            self.assertRaisesRegex(SystemExit, "private.*terminal"),
        ):
            link.link()
        connect.assert_not_called()

    @patch("requests.post")
    def test_invalid_tag_never_calls_broker(self, post):
        action = self.load_handler(self.handlers("oauth"), "session_action")
        for principal in (
            None,
            "",
            "not-a-uuid",
            "00000000-0000-0000-0000-000000000000",
        ):
            with (
                self.subTest(principal=principal),
                self.assertRaisesRegex(ValueError, "LS_PRINCIPAL_ID"),
            ):
                action(
                    "connect", "account", 'Alice."Test', "123", "nonce", principal, None
                )
        post.assert_not_called()

    def test_refresh_preserves_public_grants_and_reuses_installed_objects(self):
        with patch.dict(
            "os.environ",
            {
                "LS_CONNECTOR_HOST": "https://connector.example",
                "SF_FEDERATION_USERS": '["ANALYST"]',
            },
            clear=True,
        ):
            config = setup.installation_from_env("refresh")
            statements = setup.setup_statements(config, refresh=True)
        for stmt in statements:
            if stmt.startswith(f"CREATE OR REPLACE SECURE FUNCTION {config.schema}."):
                self.assertIn(" COPY GRANTS", stmt)
            elif stmt.startswith(
                (
                    f"CREATE OR REPLACE SECURE FUNCTION {config.private}.",
                    f"CREATE OR REPLACE SECURE VIEW {config.private}.",
                )
            ):
                self.assertNotIn(" COPY GRANTS", stmt)
            else:
                self.assertTrue(
                    stmt.startswith(f"DROP FUNCTION IF EXISTS {config.private}.")
                )
        with self.assertRaises(SystemExit):
            setup.setup_statements(setup.Installation(mode="shared-key"), refresh=True)

    @patch("getpass.getpass", return_value="code")
    @patch("link.session")
    def test_link_closes_without_querying_or_unlinking(self, connect, prompt):
        cur = connect.return_value.__enter__.return_value
        cur.fetchall.return_value = [("https://example.test",)]
        cur.fetchone.return_value = ("Confirmed",)
        with (
            patch.dict(
                "os.environ",
                {
                    "SNOWFLAKE_ACCOUNT": "a",
                    "SNOWFLAKE_USER": "analyst",
                    "SNOWFLAKE_ROLE": "analyst_role",
                    "SNOWFLAKE_WAREHOUSE": "wh",
                    "SF_TEST_DATABASE": "db",
                    "SNOWFLAKE_AUTHENTICATOR": "externalbrowser",
                },
                clear=True,
            ),
            patch.object(sys, "argv", ["link.py", "link"]),
            patch.object(sys.stdin, "isatty", return_value=True),
            patch.object(sys.stdout, "isatty", return_value=True),
            patch.object(sys.stderr, "isatty", return_value=True),
            patch("builtins.print"),
        ):
            link.main()
        self.assertEqual(
            [c.args for c in cur.execute.call_args_list],
            [
                ("ALTER SESSION SET USE_CACHED_RESULT = FALSE",),
                ("SELECT DB.PUBLIC.LANGSMITH_CONNECT()",),
                ("SELECT DB.PUBLIC.LANGSMITH_CONFIRM(?)", ("code",)),
            ],
        )
        connect.return_value.__exit__.assert_called_once()

    @patch("link.session")
    def test_query_and_unlink_are_separate(self, connect):
        cur = connect.return_value.__enter__.return_value
        with (
            patch("link.test_queries", return_value=[("demo", "SELECT data")]),
            patch("builtins.print"),
        ):
            link.test()
            self.assertEqual(
                [c.args[0] for c in cur.execute.call_args_list],
                [
                    f"USE SCHEMA {link.configured_schema()}",
                    "ALTER SESSION SET USE_CACHED_RESULT = FALSE",
                    "SELECT data",
                ],
            )
            cur.execute.reset_mock()
            cur.fetchall.return_value = [("Disconnected",)]
            link.unlink()
            self.assertEqual(
                [c.args[0] for c in cur.execute.call_args_list],
                [
                    "ALTER SESSION SET USE_CACHED_RESULT = FALSE",
                    f"SELECT {link.configured_schema()}.LANGSMITH_DISCONNECT()",
                ],
            )

    def test_explicit_shared_mode_has_no_linking_path(self):
        statements = self.handlers("shared-key")
        self.assertNotIn("LS_PRINCIPAL_ID", "".join(statements))
        self.assertNotIn("LANGSMITH_CONNECT", "".join(statements))
        self.assertNotIn("LANGSMITH_CONFIRM", "".join(statements))
        handler = self.load_handler(statements, "LangSmith")()
        with patch.dict(
            handler.process.__globals__, {"stream_query": MagicMock(return_value=[])}
        ) as ns:
            list(handler.process("select 1", ["p"], "nonce"))
            self.assertIn("x-api-key", ns["stream_query"].call_args.args[1])

    def test_fresh_and_teardown_preserve_existing_objects(self):
        for mode in ("oauth", "shared-key"):
            with self.subTest(mode=mode):
                config = setup.Installation(mode=mode)
                sql = self.handlers(mode)
                self.assertIn(f"USE DATABASE {config.database}", sql)
                self.assertIn(f"CREATE SCHEMA {config.private}", sql)
                self.assertFalse(
                    any(
                        s.startswith(("CREATE DATABASE", "CREATE OR REPLACE", "DROP "))
                        for s in sql
                    )
                )
                drops = setup.teardown_statements(config)
                self.assertFalse(
                    any(s.startswith(("DROP DATABASE", "DROP SCHEMA")) for s in drops)
                )
                self.assertIn(
                    f"DROP FUNCTION {config.schema}.LANGSMITH_QUERY(STRING, ARRAY);",
                    drops,
                )

    @patch("setup.session")
    def test_future_grants_stop_setup_before_ddl(self, session):
        cur = session.return_value.__enter__.return_value
        cur.fetchone.side_effect = [None, ("USAGE",)]
        with (
            patch.dict(
                "os.environ",
                {
                    "LS_CONNECTOR_HOST": "https://connector.example",
                    "LS_INSTALLATION_SECRET": "test-only",
                    "SF_FEDERATION_USERS": '["Alice"]',
                },
            ),
            self.assertRaisesRegex(SystemExit, "Future grants"),
        ):
            config = setup.installation_from_env("install")
            setup.setup(config)
        self.assertEqual(
            [c.args[0].split(" ->> ")[0] for c in cur.execute.call_args_list],
            [
                f"SHOW FUTURE GRANTS IN DATABASE {config.database}",
                f"SHOW FUTURE GRANTS IN SCHEMA {config.schema}",
            ],
        )

    def test_analyst_connection_methods_and_session_privileges(self):
        for settings, expected in (
            (
                {"SNOWFLAKE_MFA": "1", "SNOWFLAKE_PASSWORD": "pw"},
                {"password": "pw", "passcode": "code"},
            ),
            ({"SNOWFLAKE_MFA": "0", "SNOWFLAKE_PASSWORD": "pat"}, {"password": "pat"}),
            (
                {"SNOWFLAKE_MFA": "1", "SNOWFLAKE_AUTHENTICATOR": "externalbrowser"},
                {"authenticator": "externalbrowser"},
            ),
        ):
            sf = MagicMock()
            with (
                self.subTest(method=expected),
                patch.dict(
                    sys.modules, {"snowflake": sf, "snowflake.connector": sf.connector}
                ),
                patch.dict(
                    "os.environ",
                    {
                        "SNOWFLAKE_ACCOUNT": "a",
                        "SNOWFLAKE_USER": "u",
                        "SNOWFLAKE_ROLE": "ANALYST",
                        "SNOWFLAKE_WAREHOUSE": "wh",
                        "SF_TEST_DATABASE": "db",
                        **settings,
                    },
                    clear=True,
                ),
                patch("getpass.getpass", return_value="code") as prompt,
                snowflake_client.session(analyst=True) as cur,
            ):
                args = sf.connector.connect.call_args.kwargs
                self.assertEqual(
                    {
                        k: args[k]
                        for k in ("password", "passcode", "authenticator")
                        if k in args
                    },
                    expected,
                )
                self.assertEqual(args["role"], "ANALYST")
                self.assertEqual(args["paramstyle"], "qmark")
                cur.execute.assert_called_once_with("USE SECONDARY ROLES NONE")
                self.assertEqual(prompt.called, "passcode" in expected)
            sf.connector.connect.return_value.close.assert_called_once_with()

    def test_analysts_cannot_default_to_or_select_accountadmin(self):
        for values in ({}, {"SNOWFLAKE_ROLE": '"AccountAdmin"'}):
            with (
                self.subTest(values=values),
                patch.dict("os.environ", values, clear=True),
                self.assertRaises(SystemExit),
                snowflake_client.session(analyst=True),
            ):
                self.fail("Should not connect with an absent or administrator role")

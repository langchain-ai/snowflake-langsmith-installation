# Query LangSmith from Snowflake

Run read-only LangSmith SQL and join the results with warehouse tables without copying the underlying traces. The default **OAuth** installation uses each analyst’s LangSmith permissions. Snowflake privileges grant access to the function, not to LangSmith projects.

## Install (Snowflake administrator)

From the installer checkout, start the wizard in a private terminal:

```bash
uv run --python 3.14 --no-project --with-requirements requirements.txt setup.py install
```

The wizard reads your answers from the terminal. Press Enter to accept a displayed default. It hides passwords, passcodes, access tokens and installation secrets as you type. Your answers stay out of local settings files. The LangSmith credential is stored in the installation’s private Snowflake secret.

**Before you start**

- A LangSmith workspace integration manager registers one installation for one Snowflake account and one workspace, enables the workspace SQL API, and verifies the administrator through your organization’s directory or approval process. Check the account locator with `SELECT CURRENT_ACCOUNT()`. Verify the organization, workspace, region, and connector, API and browser sign-in origins with the regional operator using trusted LangSmith settings.
- Transfer the installation credential to that administrator through an approved, access-controlled secret manager. Enter it at the hidden prompt. Keep it out of chat, email, tickets, screenshots, worksheets and shell history. If exposed or misdelivered, disable that installation and obtain a fresh credential.
- Choose an existing database with a `PUBLIC` schema. Reserve a new `LANGSMITH_PRIVATE` schema, unused public object names and a unique account-level integration name. Use a role authorized to see **all** grants and create the required objects. Review database and schema owners, inherited grants, future grants and history/logging controls. Only trusted admins should control the private schema, identity tag, wrappers and integration.

| Wizard step | What you’ll do |
| --- | --- |
| 1. Snowflake connection | Enter the account identifier, username and installer role. Press Enter at Warehouse to use your Snowflake user’s default, or enter a warehouse your role can use. The wizard shows the active warehouse after sign-in and asks for one if the session has none. |
| 2. LangSmith configuration | `oauth` is the default. The API and connector origins both default to `https://api.smith.langchain.com`. Confirm the approved origins for your region. The first federation user defaults to the authenticated Snowflake user object name. Accept it, replace it, or add other users. Choose `shared-key` only for a configured LangSmith service key. Everyone who can call the query function gets that key’s access. |
| 3. Review installation | Select the existing database, new integration and existing analyst account role. Review the target role, public function signatures and OAuth users before confirming installation and grants. |
| 4. Installing | The wizard creates the objects, provisions direct identity tags for the listed OAuth users, and grants the selected role usage on the database, public schema and public functions. The summary gives analysts their database, role and link command. |

Snowflake commits each DDL statement individually. If a step fails, inspect which objects were created before retrying or cleaning up. The installer checks future grants on the database and `PUBLIC` schema and permits only future table grants. Choose another isolated database if the check fails. Keep grants needed by other workloads in place. For an existing OAuth installation, use **refresh** below. When migrating from shared-key, revoke access to the old function and retire its key separately.

**Using another database.** To join traces with tables in another database in the same account, call the existing function by its fully qualified name, for example `LANGSMITH_TEST.PUBLIC.LANGSMITH_QUERY`, with a role granted access to both. For an independent installation, choose a new account-level integration name such as `LANGSMITH_LEARNING_ACCESS`. Each installation creates a private secret and egress rule in its own database. A dedicated integration keeps those allowlists and each installation’s cleanup independent. [Snowflake external access integrations](https://docs.snowflake.com/en/developer-guide/external-network-access/creating-using-external-network-access)

[setup.sql](setup.sql) and `setup.py print-sql` provide redacted SQL for review. Never substitute real credentials into a worksheet. To turn off terminal color, set `NO_COLOR=1`.

### Unattended installation

```bash
uv run --python 3.14 --no-project --with-requirements requirements.txt setup.py install --non-interactive
```

Use [env.example](env.example) for the setting names. Supply values as environment variables or copy non-secret settings to an optional `.env`. Exported values take precedence. Inject Snowflake and LangSmith credentials from your secret manager. For OAuth, supply `LS_INSTALLATION_SECRET` and set `SF_FEDERATION_USERS` to a JSON list such as `["ANALYST_ONE","Analyst.Two"]`. Redirected stdin selects unattended installation automatically. The guided path reads its installation settings directly from your answers.

For unattended password + MFA, supply both `SNOWFLAKE_PASSWORD` and `SNOWFLAKE_PASSCODE` when `SNOWFLAKE_MFA=1`. For an approved [Snowflake programmatic access token](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens), supply it as `SNOWFLAKE_PASSWORD` with `SNOWFLAKE_MFA=0`. Use password-only sign-in only if account policy permits. Unset `SNOWFLAKE_PASSCODE` when using a method without a passcode. Browser SSO runs interactively and Snowflake or your IdP handles its MFA. Snowflake sign-in is separate from an analyst’s LangSmith browser approval.

### Grant access to an existing installation

Run `setup.py grant` in a private terminal to add an analyst role, finish an unattended installation, or resume interrupted provisioning. The command signs in as `ACCOUNTADMIN`, detects the installed access mode and shows the grants for confirmation. It only requires Snowflake sign-in. The role must already exist, and its analysts need warehouse access.

```bash
uv run --python 3.14 --no-project --with-requirements requirements.txt setup.py grant \
  --database REAL_ESTATE_DB --role FEDERATION_CANARY
```

Omit either flag to enter it at the prompt. For an OAuth user already in the installation’s federation user list, append `--user SURAJVATHSA` to provision or verify their direct identity tag. Repeat `--user` for additional listed users. A role-only grant makes no user changes. Both commands preserve existing tag assignments. After a successful OAuth grant, a provisioned analyst can run `link.py link` with the installed database and granted role.

### Existing OAuth installation: refresh in place

Deploy the regional connector and ingress serving `/snowflake/v1/{connect,confirm,credential,disconnect}` first. If the connector origin is changing, have the administrator verify and update the installation’s egress allowlist before refreshing; do not widen access to unrelated hosts. Legacy session links are not migrated. **Do not run setup or teardown on the installed database.** Use a maintenance window; DDL commits per statement. Remove non-canary access before starting. If a step fails, keep access restricted, fix it, and repeat the refresh. Verify `SF_TEST_DATABASE`, `SF_INTEGRATION_NAME`, `LS_HOST`, and `LS_CONNECTOR_HOST` against the existing OAuth installation (never target unrelated objects or a shared-key installation).

Fresh installations already have the tag. Only for an older OAuth installation missing the tag, as the trusted owner create it once in the **installed database** (examples use `LANGSMITH_TEST`). If it already exists, verify its owner, grants and associations; **never replace** it:

```sql
CREATE TAG LANGSMITH_TEST.PUBLIC.LS_PRINCIPAL_ID;
```

For a refresh, supply the existing owner’s Snowflake settings, database, integration name, regional endpoints and full user list in the environment or an optional non-secret `.env`. Use the values reviewed during installation. To sign in with browser SSO for refresh or the analyst CLI, set `SNOWFLAKE_AUTHENTICATOR=externalbrowser`.

```bash
LS_AUTH_MODE=oauth uv run --no-project --with-requirements requirements.txt setup.py refresh
```

Refresh reuses the existing network rule, secret and integration without reading or rotating the secret. It replaces the four public entry points with `COPY GRANTS`, installs the new private helpers, then removes only their obsolete overloads. It does not drop the database or touch its tables. Audit effective grants again before enabling access.

### Provision one Snowflake user

Object tagging must be supported in the target account. Only trusted administrators may create/replace the tag or assign its values, including via global or inherited `APPLY TAG`. Do not tag the account, use an inherited tag, or grant analysts tag administration. The identifier is not a credential, but its integrity is security-critical. For **each new Snowflake user object**, including a recreated username, generate a fresh UUID and assign it directly to that user. Do not copy values between users or from an old user; preserve the same value for the lifetime of the same user object. Check the target user and current association before assigning; rotating the tag breaks the link. A Snowflake administrator can use:

```sql
SELECT UUID_STRING();
ALTER USER "Exact.User@Example.com" SET TAG LANGSMITH_TEST.PUBLIC.LS_PRINCIPAL_ID = '<fresh UUID returned above>';
```

The guided installer assigns missing tags and verifies each user through the installed identity view before granting access. For an existing installation, `setup.py grant --user <exact-user-name>` performs the same check. An existing invalid or inherited tag requires administrator review.

Use the actual object name (not login alias), exact case and SQL double-quote escaping. On every OAuth setup or refresh, specify the full `SF_FEDERATION_USERS` list. Adding or removing users requires an admin refresh. The owner-only secure view looks up [TAG_REFERENCES](https://docs.snowflake.com/en/sql-reference/functions/tag_references) with a literal quoted object name for each listed user; the wrappers select only the row for the actual `CURRENT_USER()`. The view matches the exact object name, installed tag and `MANUAL` assignment. Missing, inherited, legacy (`NONE`/NULL), invalid or inaccessible tags cannot be used. If the lookup is not supported under the canary role, stop: do not grant wider metadata or private-helper access to make it work.

### Grant preflight

Review effective grants, inherited and secondary roles, `PUBLIC`, and future grants in the target database and both schemas. Inspect who can alter wrappers/helpers, read or use the secret, use the integration or create functions: these privileges must remain with trusted administrators, never analysts. Restrict query/result and bind-value history to authorized operators; disable access to bind values (`ALLOW_BIND_VALUES_ACCESS`) and turn off client debug logs, terminal recording and diagnostic/request-body capture that can collect links or bindings. Verify those controls with the actual client and account. If they cannot be verified, **do not enable linking**.

Use a restricted **canary role** for the live two-user check below. Review effective access before confirming the wizard or grant command. For OAuth, they apply the following grants. Shared-key installations grant database, public schema and query function usage. Expand access after the check passes.

```sql
GRANT USAGE ON DATABASE LANGSMITH_TEST TO ROLE federation_canary;
GRANT USAGE ON SCHEMA LANGSMITH_TEST.PUBLIC TO ROLE federation_canary;
GRANT USAGE ON FUNCTION LANGSMITH_TEST.PUBLIC.LANGSMITH_CONNECT() TO ROLE federation_canary;
GRANT USAGE ON FUNCTION LANGSMITH_TEST.PUBLIC.LANGSMITH_CONFIRM(STRING) TO ROLE federation_canary;
GRANT USAGE ON FUNCTION LANGSMITH_TEST.PUBLIC.LANGSMITH_QUERY(STRING, ARRAY) TO ROLE federation_canary;
GRANT USAGE ON FUNCTION LANGSMITH_TEST.PUBLIC.LANGSMITH_DISCONNECT() TO ROLE federation_canary;
```

**Keep `LANGSMITH_PRIVATE` owner-only.** Do not grant analysts or PUBLIC usage, create, ownership, secret access, integration access, or broad/future grants on the private schema or its objects. Private Python handlers accept identity arguments only from trusted SQL wrappers, which derive account, user, session and the protected principal UUID from Snowflake. Do not grant anyone the ability to replace either layer or change its destinations.

## Query (analyst)

From a **separate analyst checkout and private terminal**, run:

```bash
uv run --no-project --with-requirements requirements.txt link.py link
```

The wizard asks for your Snowflake account, username, non-admin analyst role, warehouse, sign-in method and the database named by your administrator. Open the private approval link and enter the browser confirmation code at the hidden prompt in the same terminal.

To repeat browser approval for a demo with an already linked Snowflake user, run the following in a private terminal. Switching Snowflake roles preserves the user’s link. The wizard asks for confirmation, disconnects that user across sessions for the selected installation, verifies the disconnect, and starts fresh approval on the same connection.

```bash
uv run --python 3.14 --no-project --with-requirements requirements.txt link.py relink
```

Complete analyst settings in the environment or optional `.env.analyst` let you go straight to browser approval. For the separate `test` and `unlink` commands, supply the settings in [analyst.env.example](analyst.env.example). Use your own credentials and analyst role. The CLI disables secondary roles for the connection.

Start linking **only in a private, unrecorded client that supports server-side parameter binding**, such as `link.py link` in an interactive terminal. Choose your canary or analyst role at the prompt, or supply it through `SNOWFLAKE_ROLE`. The browser approval must return to the original Snowflake session. Do not use shared accounts, pooled sessions, client-side parameter substitution or redirected output.

1. In that client select `LANGSMITH_TEST.PUBLIC`, set `USE_CACHED_RESULT=FALSE` for the session, and execute `SELECT LANGSMITH_CONNECT()`. Open only the link you requested. Verify the regional sign-in host, organization and workspace before authorizing as yourself. Do not share the link.
2. Enter the short-lived, single-use browser code at the client’s hidden prompt. On the same connection the Python connector (`paramstyle="qmark"`) calls `cur.execute("SELECT LANGSMITH_TEST.PUBLIC.LANGSMITH_CONFIRM(?)", (code,))`. Browser approval alone does not enable queries. Never enter someone else’s code or put a code in SQL text, a worksheet, a URL or a shell command. Binding keeps it out of SQL text but does not hide it from all privileged history or diagnostics.
3. After `Confirmed`, close the linking client. The **same tagged user and installation** can use the link from another Snowflake session. By default, you must link again after **30 days without successful credential use** or **90 days from browser approval**, whichever comes first. A query that obtains a credential from the connector resets only the idle timer; opening a worksheet or viewing cached results does not. Regional limits may be shorter. Existing eight-hour approvals keep their original deadline. Run these commands in separate invocations under the analyst role (`LS_PROJECT_ID` is needed for `test` only):

```bash
uv run --no-project --with-requirements requirements.txt link.py link
uv run --no-project --with-requirements requirements.txt link.py test
```

`link` performs only connect/confirm and closes without querying or disconnecting. `test` runs example queries and never changes a link, even on query failure. In a fresh Snowflake or Hex SQL session, disable cached-result reuse (`ALTER SESSION SET USE_CACHED_RESULT = FALSE`) and check `SELECT CURRENT_ACCOUNT(), CURRENT_USER(), CURRENT_ROLE()` before running:

```sql
SELECT data:name::string AS name, data:runs::int AS runs
FROM TABLE(LANGSMITH_TEST.PUBLIC.LANGSMITH_QUERY(
  'SELECT name, count(*) AS runs FROM runs
   WHERE start_time >= now() - INTERVAL ''7 days'' GROUP BY 1 ORDER BY 2 DESC LIMIT 20',
  ARRAY_CONSTRUCT('<project-uuid>')));
```

Hex must use **per-user Snowflake authentication** to the same account as the CLI. A shared service user or pooled identity cannot represent an individual analyst. Disable tool-side result caching/sharing for the canary; unlinking cannot erase stored results. SQL and result rows go directly between Snowflake and the LangSmith SQL API, not through the connector. The SQL API authorizes project access with the user's token and the connector-selected workspace; there is no shared-key fallback.

To revoke the active link for all sessions of this principal, run this in a separate invocation or call `SELECT LANGSMITH_TEST.PUBLIC.LANGSMITH_DISCONNECT()` from any session of the same tagged user:

```bash
uv run --no-project --with-requirements requirements.txt link.py unlink
```

### Live acceptance gate

Use two **distinct, non-admin Snowflake logins** with distinct UUIDs (and two LangSmith users with different project access). Under their real effective roles:

1. Check that neither can call a private helper, read/use the secret, replace a wrapper, or assign/copy the protected tag. Before tagging, check an untagged user cannot link or query.
2. From an unlinked user, check browser approval without confirmation cannot query. Confirmation must fail on another session, another user, and on replay. Complete confirmation only on the original connection using the bound hidden code.
3. Close the linking connection. In a new worksheet or per-user Hex connection as the same user, verify the permitted project is readable. Another Snowflake user must not inherit the grant, even for identical SQL. Link that second user to their own LangSmith account and verify that denied projects remain denied.
4. Unlink from a new session and verify another session of that principal can no longer query; the other user must be unaffected. Verify expiration fails closed and fresh linking restores access. For a disposable canary, recreate its username and assign a **new** UUID: no old grant may work. Do not recreate a real analyst’s account for a test.

Record pass/fail without links, codes, tokens or trace data. Keep access restricted if any check fails.

### Offboarding and incident response

Unlink while signed in as that user when possible. Disable the Snowflake user to prevent new sign-ins, revoke the applicable direct and inherited role grants, **terminate existing Snowflake sessions**, and cancel active Snowflake statements if needed. Remove LangSmith workspace/project access and revoke LangSmith grants as appropriate. Disable the installation if its credential or trusted administrator is compromised. Disconnecting or disabling future issuance does not recall an issued bearer immediately, erase returned data, or guarantee cancellation of a query already running in LangSmith.

### Streaming and limits

The handler requests `text/event-stream` and maps each appended row to a Snowflake VARIANT using the current column names. It does not collect all result rows. Heartbeats are not rows. A server error, incomplete stream or truncated result fails the statement rather than treating a partial aggregate as complete. Streaming does not remove the server’s default 1,000-row / ~10 MB limits or guarantee the worksheet displays rows before the statement completes. Use distinct column aliases and put filters, time bounds, aggregates and limits in the **inner LangSmith SQL**: Snowflake cannot push predicates through the function.

### Shared service key (opt in)

Choose `shared-key` only for a configured LangSmith service key. Everyone who can call the Snowflake function gets the same access as the service key. This mode installs only the query entry point and needs no analyst linking. For unattended setup, set `LS_AUTH_MODE=shared-key` and inject the service key as `LS_API_KEY` (and `LS_TENANT_ID` for an org-scoped key). `setup.py preflight` tests the key against the streaming endpoint before setup.

## Northwind demo

A fictional outdoor-gear retailer, Northwind Outfitters, with a shopping assistant and a support agent. [`northwind_demo.py`](northwind_demo.py) generates 150 customers and writes matching data to both sides, joined on `customer_id`, `ticket_id`, and session IDs:

- **LangSmith:** ~2,500 traces (~9,000 runs) plus feedback, sent to a new project `northwind-demo-<timestamp>`.
- **Snowflake:** `northwind_snowflake_setup.sql` creates `CUSTOMERS`, `ORDERS`, `TICKETS`, `MODEL_PRICING`, and live views over LangSmith (`LS_LLM_USAGE`, `LS_CUSTOMER_EXPERIENCE`, `LS_FEEDBACK`, `LS_SHOPPING_SESSIONS`, `LS_SUPPORT_TICKETS`) in a new `NORTHWIND_<timestamp>` schema in `SF_TEST_DATABASE`, leaving existing demo data untouched.

The data has planted patterns that the four queries in `northwind_demo_queries.sql` rediscover:

1. **Agent unit economics:** power users whose LLM spend exceeds their revenue.
2. **Agent quality vs churn:** churned members had worse agent experiences; 2b lists active members likely to churn next.
3. **Prompt v1 vs v2:** v2 wins on evals and cost but loses on revenue.
4. **Support deflection in dollars,** by topic.

Run it after the one-time setup:

```bash
uv run --no-project --with-requirements requirements.txt northwind_demo.py   # inject LS_API_KEY separately; uses LS_HOST and SF_TEST_DATABASE from .env
```

Wait ~2 minutes, execute `northwind_snowflake_setup.sql` with a separately authorized demo role (stop on the first error; do not grant analysts setup privileges) (the last statement should count ~140–150 customers with traces), then run each query in `northwind_demo_queries.sql` on its own. `--dry-run` writes the SQL files without sending traces.

**The demo expires.** LangSmith only accepts traces from the last 24 hours, so the script backdates them by under a day, and the views look back 14 days. Once the traces age out or retention deletes them (about 14 days on dev), the views return nothing. Rerun the script and the new `northwind_snowflake_setup.sql` before demoing; the views embed the new project ID.

## Teardown

Unlink active principals and decommission the installation credential at the connector (or revoke the shared demo key in LangSmith). From the admin checkout, run `uv run --no-project setup.py print-teardown` to **print, not execute**, the mode-specific cleanup SQL. [teardown.sql](teardown.sql) shows the OAuth defaults. Verify the installed names, ownership, tag assignments and dependencies, then execute **only individual statements for objects that belong exclusively to this installation**. Unset the tag on provisioned users before dropping it. If installation stopped part-way, do not use the list blindly. The database, both schemas, Northwind data and unrelated objects are left intact; an administrator can separately inspect and remove an empty installation-owned private schema when appropriate.

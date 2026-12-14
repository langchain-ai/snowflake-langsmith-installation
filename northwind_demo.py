#!/usr/bin/env python3
"""Generate the Northwind demo: matching LangSmith traces and Snowflake tables with planted insights.

Northwind Outfitters is an online retailer with two agents:
  - shopping-assistant: helps members find products (A/B test of prompt v1 vs v2)
  - support-agent: handles support tickets, resolving them or escalating to a human

Usage:
    python northwind_demo.py              # send traces + feedback, write the two Snowflake SQL files
    python northwind_demo.py --dry-run    # only write the SQL files (no LangSmith calls)

Outputs:
    northwind_snowflake_setup.sql   tables + data + live LangSmith views (paste into a worksheet, Run All)
    northwind_demo_queries.sql      the four demo queries (run one at a time)
"""

import os
import random
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

from snowflake_client import env, identifier, load_env

HERE = Path(__file__).parent
load_env(HERE / ".env")

DRY_RUN = "--dry-run" in sys.argv
rng = random.Random(42)
NOW = datetime.now(timezone.utc).replace(microsecond=0)
WINDOW_DAYS = 0.9  # LangSmith ingestion only accepts start_time within 24h of now
DB = identifier(env("SF_TEST_DATABASE"))
SCHEMA = f"{DB}.NORTHWIND_{NOW:%Y%m%d_%H%M%S}"
FUNCTION = f"{DB}.PUBLIC.LANGSMITH_QUERY"

FIRST = ["Ava", "Liam", "Mia", "Noah", "Zoe", "Ethan", "Ivy", "Lucas", "Nora", "Owen", "Ruby", "Leo", "Maya", "Eli", "Isla", "Kai"]
LAST = ["Chen", "Patel", "Garcia", "Kim", "Nguyen", "Smith", "Rossi", "Silva", "Cohen", "Okafor", "Muller", "Sato", "Haddad", "Novak"]
TIERS = {"Free": 0.0, "Plus": 9.99, "Premium": 29.99}
REGIONS = ["US", "US", "US", "EU", "EU", "UK", "CA", "APAC"]
TOPICS = {
    "order_status": dict(deflect=0.92, minutes=6),
    "returns": dict(deflect=0.75, minutes=12),
    "account_access": dict(deflect=0.60, minutes=10),
    "billing": dict(deflect=0.40, minutes=18),
    "damaged_item": dict(deflect=0.22, minutes=25),
}
SHOPPING_QUERIES = [
    "waterproof hiking boots under $150", "a warm jacket for a ski trip", "gift ideas for a runner",
    "lightweight tent for two people", "trail running shoes for wide feet", "merino base layers",
    "a daypack with a laptop sleeve", "something to keep coffee hot while camping",
]
SUPPORT_QUESTIONS = {
    "order_status": "Where is my order? It was supposed to arrive yesterday.",
    "returns": "How do I return the boots I bought last week?",
    "account_access": "I can't log in to my account.",
    "billing": "I was charged twice for my Premium membership.",
    "damaged_item": "My tent arrived with a broken pole.",
}
PROMPTS = {
    "v1": dict(model="gpt-4o", search_rate=0.85, helpfulness=0.74, conversion=0.20, aov=85.0, prompt_tokens=(18000, 42000)),
    "v2": dict(model="gpt-4o-mini", search_rate=0.40, helpfulness=0.83, conversion=0.08, aov=62.0, prompt_tokens=(9000, 22000)),
}


def ts(days_ago_max: float, days_ago_min: float = 0.0) -> datetime:
    return NOW - timedelta(seconds=rng.uniform(days_ago_min * 86400, days_ago_max * 86400))


# ---------- customers ----------
customers = []
for i in range(150):
    tier = rng.choices(list(TIERS), weights=[50, 35, 15])[0]
    customers.append(
        dict(
            customer_id=f"NW-{1001 + i}",
            name=f"{rng.choice(FIRST)} {rng.choice(LAST)}",
            tier=tier,
            monthly_fee=TIERS[tier],
            region=rng.choice(REGIONS),
            signup_date=(NOW - timedelta(days=rng.randint(30, 900))).date(),
            status="active",
            churned_at=None,
            profile="normal",
        )
    )
for c in rng.sample([c for c in customers if c["tier"] != "Premium"], 8):
    c["profile"] = "power_user"
normal = [c for c in customers if c["profile"] == "normal"]
for c in rng.sample(normal, 20):
    c["profile"] = "churned"
    c["status"] = "churned"
    c["churned_at"] = ts(0.3, 0.05)
for c in rng.sample([c for c in customers if c["profile"] == "normal" and c["tier"] == "Premium"], 5):
    c["profile"] = "at_risk"


def bad_experience(c) -> bool:
    return c["profile"] in ("churned", "at_risk")


def activity_end(c) -> float:
    return (NOW - c["churned_at"]).total_seconds() / 86400 if c["churned_at"] else 0.0


# ---------- traces (built in memory first) ----------
traces = []
feedback = []
orders = []
tickets = []


def llm_child(root, name, model, start, prompt_tokens, completion_tokens, md, prompt):
    seconds = 0.4 + completion_tokens / 120 + rng.uniform(0, 0.8)
    end = start + timedelta(seconds=seconds)
    return dict(
        name=name, run_type="llm", start=start, end=end,
        inputs={"messages": [{"role": "user", "content": prompt}]},
        outputs={
            "content": "…",
            "usage_metadata": {
                "input_tokens": prompt_tokens,
                "output_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
            },
        },
        metadata={**md, "ls_model_name": model, "ls_provider": "openai"},
    )


def tool_child(name, start, inputs, outputs, md):
    end = start + timedelta(seconds=rng.uniform(0.2, 1.5))
    return dict(name=name, run_type="tool", start=start, end=end, inputs=inputs, outputs=outputs, metadata=md)


def build_turn(root_name, md, start, steps, prompt, error=None):
    children = []
    t = start + timedelta(milliseconds=50)
    for step in steps:
        child = step(t)
        children.append(child)
        t = child["end"] + timedelta(milliseconds=30)
    end = t + timedelta(milliseconds=40)
    trace = dict(
        id=uuid.uuid4(), name=root_name, start=start, end=end, metadata=md,
        inputs={"question": prompt}, outputs=None if error else {"answer": "…"}, error=error, children=children,
    )
    traces.append(trace)
    return trace


# Shopping sessions
session_weights = [8 if c["profile"] == "power_user" else 1 for c in customers]
for s in range(800):
    c = rng.choices(customers, weights=session_weights)[0]
    version = "v1" if rng.random() < 0.5 else "v2"
    p = PROMPTS[version]
    session_id = f"shop-{uuid.UUID(int=rng.getrandbits(128)).hex[:12]}"
    md = {"customer_id": c["customer_id"], "thread_id": session_id, "prompt_version": version, "agent": "shopping-assistant"}
    start = ts(WINDOW_DAYS, activity_end(c) + 0.05)
    query = rng.choice(SHOPPING_QUERIES)
    turns = rng.choices([1, 2, 3], weights=[45, 35, 20])[0]
    if c["profile"] == "power_user":
        turns = rng.choice([3, 4, 5])
    last = None
    for turn in range(turns):
        error = None
        if rng.random() < (0.30 if bad_experience(c) else 0.03):
            error = rng.choice(["ToolError: product search timed out", "RateLimitError: upstream model overloaded"])
        steps = []
        n_llm = rng.choice([2, 3]) if c["profile"] == "power_user" else rng.choice([1, 2])
        for k in range(n_llm):
            pt = rng.randint(*p["prompt_tokens"]) * (5 if c["profile"] == "power_user" else 1)
            ct = rng.randint(150, 700)
            steps.append(lambda t, pt=pt, ct=ct, k=k: llm_child(None, "chat-model", p["model"], t, pt, ct, md, query))
            if k == 0 and rng.random() < p["search_rate"]:
                steps.append(lambda t: tool_child("search_products", t, {"query": query}, {"results": rng.randint(3, 20)}, md))
        last = build_turn("shopping-assistant", md, start, steps, query, error)
        start = last["end"] + timedelta(seconds=rng.randint(20, 240))
    feedback.append(dict(run_id=last["id"], key="helpfulness", score=round(min(1, max(0, rng.gauss(p["helpfulness"], 0.08))), 2)))
    if rng.random() < 0.35:
        thumbs = 0 if rng.random() < (0.65 if bad_experience(c) else 0.15) else 1
        feedback.append(dict(run_id=last["id"], key="user_score", score=thumbs))
    if c["status"] == "active" and last["error"] is None and rng.random() < p["conversion"] * {"at_risk": 0.5, "power_user": 0.2}.get(c["profile"], 1):
        orders.append(
            dict(
                order_id=f"ORD-{len(orders) + 50001}", customer_id=c["customer_id"], session_id=session_id,
                order_ts=min(NOW, last["end"] + timedelta(minutes=rng.randint(1, 40))),
                amount=round(max(15, rng.gauss(p["aov"], p["aov"] * 0.35)), 2), channel="agent",
            )
        )

# Orders placed without the agent (baseline revenue)
for _ in range(350):
    c = rng.choices(customers, weights=[0.1 if c["profile"] == "power_user" else 1 for c in customers])[0]
    orders.append(
        dict(
            order_id=f"ORD-{len(orders) + 50001}", customer_id=c["customer_id"], session_id=None,
            order_ts=ts(WINDOW_DAYS, activity_end(c)), amount=round(max(15, rng.gauss(70, 25)), 2), channel="web",
        )
    )

# Support tickets
ticket_weights = [3 if bad_experience(c) else 1 for c in customers]
for n in range(300):
    c = rng.choices(customers, weights=ticket_weights)[0]
    topic = rng.choices(list(TOPICS), weights=[30, 25, 15, 18, 12])[0]
    if bad_experience(c) and rng.random() < 0.5:
        topic = rng.choice(["billing", "damaged_item"])
    cfg = TOPICS[topic]
    ticket_id = f"TCK-{70001 + n}"
    md = {"customer_id": c["customer_id"], "thread_id": ticket_id, "ticket_id": ticket_id, "topic": topic, "agent": "support-agent", "prompt_version": "support-v3"}
    created = ts(WINDOW_DAYS, activity_end(c) + 0.05)
    deflect_p = cfg["deflect"] * (0.5 if bad_experience(c) else 1.0)
    resolved = rng.random() < deflect_p
    question = SUPPORT_QUESTIONS[topic]
    turns = rng.choice([1, 2]) if resolved else rng.choice([2, 3])
    start = created
    for turn in range(turns):
        is_last = turn == turns - 1
        error = None
        if not resolved and rng.random() < (0.35 if bad_experience(c) else 0.04):
            error = "ToolError: order system returned 503"
        steps = [
            lambda t: llm_child(None, "chat-model", "gpt-4o-mini", t, rng.randint(6000, 15000), rng.randint(100, 400), md, question),
            lambda t: tool_child("lookup_order", t, {"customer_id": c["customer_id"]}, {"status": "found"}, md),
        ]
        if is_last and not resolved and error is None:
            steps.append(lambda t: tool_child("escalate_to_human", t, {"reason": topic}, {"queued": True}, md))
        last = build_turn("support-agent", md, start, steps, question, error)
        start = last["end"] + timedelta(seconds=rng.randint(30, 300))
    if rng.random() < 0.5:
        thumbs = 1 if resolved and rng.random() < 0.85 else 0
        feedback.append(dict(run_id=last["id"], key="user_score", score=thumbs))
    csat = rng.choice([4, 5, 5]) if resolved else rng.choice([2, 3, 3, 4])
    if bad_experience(c):
        csat = max(1, csat - rng.choice([1, 2]))
    tickets.append(
        dict(
            ticket_id=ticket_id, customer_id=c["customer_id"], topic=topic, created_at=created,
            resolution="resolved_by_agent" if resolved else "escalated_to_human",
            human_minutes=0 if resolved else max(3, int(rng.gauss(cfg["minutes"], cfg["minutes"] * 0.3))), csat=csat,
        )
    )

print(f"Generated {len(customers)} customers, {len(traces)} traces "
      f"({sum(len(t['children']) + 1 for t in traces)} runs), {len(feedback)} feedback, "
      f"{len(orders)} orders, {len(tickets)} tickets")


# ---------- send to LangSmith ----------
project_id = "<project-uuid>"
if not DRY_RUN:
    os.environ["LANGSMITH_TRACING"] = "true"
    from langsmith import Client, RunTree

    client = Client(
        api_url=os.environ["LS_HOST"].rstrip("/"),
        api_key=os.environ["LS_API_KEY"],
        workspace_id=os.environ.get("LS_TENANT_ID") or None,
    )
    project_name = os.environ.get("LS_DEMO_PROJECT") or f"northwind-demo-{NOW:%Y%m%d-%H%M}"
    project = client.create_project(project_name, description="Northwind Outfitters LangSmith x Snowflake demo", upsert=True)
    project_id = str(project.id)
    print(f"Sending traces to project '{project_name}' ({project_id}) at {client.api_url} ...")
    for i, t in enumerate(traces):
        root = RunTree(
            id=t["id"], name=t["name"], run_type="chain", inputs=t["inputs"], start_time=t["start"],
            extra={"metadata": t["metadata"]}, project_name=project_name, client=client,
        )
        for ch in t["children"]:
            child = root.create_child(
                ch["name"], ch["run_type"], inputs=ch["inputs"], start_time=ch["start"], extra={"metadata": ch["metadata"]}
            )
            child.end(outputs=ch["outputs"], end_time=ch["end"])
        root.end(outputs=t["outputs"], error=t["error"], end_time=t["end"])
        root.post(exclude_child_runs=False)
        if (i + 1) % 250 == 0:
            print(f"  {i + 1}/{len(traces)} traces")
            client.flush()
    client.flush()
    print("Traces sent. Waiting 20s before adding feedback ...")
    time.sleep(20)
    trace_of = {t["id"]: t["id"] for t in traces}

    def send(fb):
        for attempt in range(3):
            try:
                client.create_feedback(
                    fb["run_id"], fb["key"], score=fb["score"], trace_id=trace_of[fb["run_id"]], extend_trace_retention=False
                )
                return True
            except Exception as exc:
                if attempt == 2:
                    print(f"  feedback failed: {exc}")
                time.sleep(2)
        return False

    with ThreadPoolExecutor(max_workers=12) as pool:
        ok = sum(pool.map(send, feedback))
    print(f"Feedback sent: {ok}/{len(feedback)}")


# ---------- Snowflake SQL ----------
def lit(v):
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return str(v)
    if isinstance(v, datetime):
        return f"'{v.strftime('%Y-%m-%d %H:%M:%S')}'::TIMESTAMP_NTZ"
    return "'" + str(v).replace("'", "''") + "'"


def inserts(table, cols, rows):
    out = []
    for i in range(0, len(rows), 500):
        values = ",\n".join("  (" + ", ".join(lit(r[c]) for c in cols) + ")" for r in rows[i : i + 500])
        out.append(f"INSERT INTO {SCHEMA}.{table} ({', '.join(cols)}) VALUES\n{values};")
    return "\n\n".join(out)


def ls_view(name, columns, sql):
    sql = " ".join(sql.split()).replace("'", "''")
    cols = ",\n  ".join(f"data:{c}::{t} AS {c}" for c, t in columns)
    return (
        f"CREATE VIEW {SCHEMA}.{name} AS\nSELECT\n  {cols}\n"
        f"FROM TABLE({FUNCTION}(\n  '{sql}',\n  ARRAY_CONSTRUCT('{project_id}')));"
    )


W = "start_time >= now() - INTERVAL '14 days'"
setup_sql = f"""-- Northwind demo: Snowflake side. Use a demo role; stop on any error.
CREATE SCHEMA {SCHEMA};

CREATE TABLE {SCHEMA}.CUSTOMERS (customer_id STRING, name STRING, tier STRING, monthly_fee NUMBER(10,2), region STRING, signup_date DATE, status STRING, churned_at TIMESTAMP_NTZ);
CREATE TABLE {SCHEMA}.ORDERS (order_id STRING, customer_id STRING, session_id STRING, order_ts TIMESTAMP_NTZ, amount NUMBER(10,2), channel STRING);
CREATE TABLE {SCHEMA}.TICKETS (ticket_id STRING, customer_id STRING, topic STRING, created_at TIMESTAMP_NTZ, resolution STRING, human_minutes NUMBER, csat NUMBER);
CREATE TABLE {SCHEMA}.MODEL_PRICING (model STRING, input_per_1m NUMBER(10,4), output_per_1m NUMBER(10,4));

INSERT INTO {SCHEMA}.MODEL_PRICING VALUES ('gpt-4o', 2.50, 10.00), ('gpt-4o-mini', 0.15, 0.60);

{inserts("CUSTOMERS", ["customer_id", "name", "tier", "monthly_fee", "region", "signup_date", "status", "churned_at"], [{**c, "signup_date": str(c["signup_date"])} for c in customers])}

{inserts("ORDERS", ["order_id", "customer_id", "session_id", "order_ts", "amount", "channel"], orders)}

{inserts("TICKETS", ["ticket_id", "customer_id", "topic", "created_at", "resolution", "human_minutes", "csat"], tickets)}

-- Live LangSmith views: every query against these calls LangSmith; nothing is copied.
{ls_view("LS_LLM_USAGE", [("customer_id", "string"), ("prompt_version", "string"), ("model", "string"), ("prompt_tokens", "int"), ("completion_tokens", "int"), ("llm_calls", "int")],
f"SELECT metadata ->> 'customer_id' AS customer_id, metadata ->> 'prompt_version' AS prompt_version, metadata ->> 'ls_model_name' AS model, sum(prompt_tokens) AS prompt_tokens, sum(completion_tokens) AS completion_tokens, count(*) AS llm_calls FROM runs WHERE {W} AND run_type = 'llm' GROUP BY 1, 2, 3")}

{ls_view("LS_CUSTOMER_EXPERIENCE", [("customer_id", "string"), ("traces", "int"), ("failed_traces", "int")],
f"SELECT metadata ->> 'customer_id' AS customer_id, count(*) AS traces, sum(CASE WHEN status = 'error' THEN 1 ELSE 0 END) AS failed_traces FROM runs WHERE {W} AND is_root GROUP BY 1")}

{ls_view("LS_FEEDBACK", [("customer_id", "string"), ("agent", "string"), ("prompt_version", "string"), ("feedback_key", "string"), ("avg_score", "float"), ("ratings", "int")],
f"SELECT r.metadata ->> 'customer_id' AS customer_id, r.metadata ->> 'agent' AS agent, r.metadata ->> 'prompt_version' AS prompt_version, f.key AS feedback_key, avg(f.score) AS avg_score, count(*) AS ratings FROM runs r JOIN feedbacks f ON f.run_id = r.id WHERE r.{W} AND r.is_root GROUP BY 1, 2, 3, 4")}

{ls_view("LS_SHOPPING_SESSIONS", [("session_id", "string"), ("prompt_version", "string"), ("turns", "int"), ("failed_turns", "int")],
f"SELECT metadata ->> 'thread_id' AS session_id, max(metadata ->> 'prompt_version') AS prompt_version, count(*) AS turns, sum(CASE WHEN status = 'error' THEN 1 ELSE 0 END) AS failed_turns FROM runs WHERE {W} AND is_root AND name = 'shopping-assistant' GROUP BY 1")}

{ls_view("LS_SUPPORT_TICKETS", [("ticket_id", "string"), ("turns", "int"), ("failed_turns", "int"), ("agent_escalated", "int"), ("prompt_tokens", "int"), ("completion_tokens", "int")],
f"SELECT metadata ->> 'ticket_id' AS ticket_id, sum(CASE WHEN is_root THEN 1 ELSE 0 END) AS turns, sum(CASE WHEN is_root AND status = 'error' THEN 1 ELSE 0 END) AS failed_turns, max(CASE WHEN name = 'escalate_to_human' THEN 1 ELSE 0 END) AS agent_escalated, sum(CASE WHEN run_type = 'llm' THEN prompt_tokens ELSE 0 END) AS prompt_tokens, sum(CASE WHEN run_type = 'llm' THEN completion_tokens ELSE 0 END) AS completion_tokens FROM runs WHERE {W} AND metadata ->> 'agent' = 'support-agent' GROUP BY 1")}

-- Smoke test: should return one row per customer with traces
SELECT COUNT(*) AS customers_with_traces FROM {SCHEMA}.LS_CUSTOMER_EXPERIENCE;
"""

queries_sql = f"""-- Northwind demo queries. Run each one on its own (cursor inside it, Cmd+Enter).
-- LS_* views are live LangSmith data; CUSTOMERS / ORDERS / TICKETS / MODEL_PRICING live in Snowflake.
USE SCHEMA {SCHEMA};

-- 1) Agent unit economics (last ~24h): which customers cost more in LLM spend than they bring in?
WITH llm_cost AS (
  SELECT u.customer_id,
         SUM(u.prompt_tokens * p.input_per_1m + u.completion_tokens * p.output_per_1m) / 1e6 AS llm_cost
  FROM LS_LLM_USAGE u JOIN MODEL_PRICING p ON p.model = u.model
  GROUP BY 1
), revenue AS (
  SELECT c.customer_id, c.name, c.tier,
         c.monthly_fee * {WINDOW_DAYS} / 30 + COALESCE(SUM(o.amount) * 0.30, 0) AS gross_profit
  FROM CUSTOMERS c LEFT JOIN ORDERS o ON o.customer_id = c.customer_id
  GROUP BY 1, 2, 3, c.monthly_fee
)
SELECT r.name, r.tier,
       ROUND(r.gross_profit, 2) AS gross_profit,
       ROUND(l.llm_cost, 2) AS agent_llm_cost,
       ROUND(r.gross_profit - l.llm_cost, 2) AS margin
FROM revenue r JOIN llm_cost l ON l.customer_id = r.customer_id
ORDER BY margin ASC
LIMIT 15;

-- 2) Agent quality vs churn: did churned members have a worse agent experience?
WITH x AS (
  SELECT c.customer_id, c.name, c.tier, c.monthly_fee, c.status,
         e.traces, e.failed_traces,
         f.avg_score AS thumbs_up_rate
  FROM CUSTOMERS c
  JOIN LS_CUSTOMER_EXPERIENCE e ON e.customer_id = c.customer_id
  LEFT JOIN (SELECT customer_id, SUM(avg_score * ratings) / SUM(ratings) AS avg_score
             FROM LS_FEEDBACK WHERE feedback_key = 'user_score' GROUP BY 1) f ON f.customer_id = c.customer_id
)
SELECT status,
       COUNT(*) AS customers,
       ROUND(100 * SUM(failed_traces) / SUM(traces), 1) AS failed_trace_pct,
       ROUND(100 * AVG(thumbs_up_rate), 1) AS thumbs_up_pct
FROM x GROUP BY 1 ORDER BY 1;

-- 2b) ...and the active members who look like they're about to churn, by revenue
SELECT c.name, c.tier, c.monthly_fee,
       e.traces, e.failed_traces,
       ROUND(100 * e.failed_traces / e.traces, 1) AS failed_trace_pct
FROM CUSTOMERS c JOIN LS_CUSTOMER_EXPERIENCE e ON e.customer_id = c.customer_id
WHERE c.status = 'active' AND e.traces >= 5 AND e.failed_traces / e.traces >= 0.2
ORDER BY c.monthly_fee DESC, failed_trace_pct DESC;

-- 3) Prompt v1 vs v2: v2 wins on evals and cost, but what about revenue?
WITH sessions AS (
  SELECT s.session_id, s.prompt_version, o.amount
  FROM LS_SHOPPING_SESSIONS s LEFT JOIN ORDERS o ON o.session_id = s.session_id
), evals AS (
  SELECT prompt_version, SUM(avg_score * ratings) / SUM(ratings) AS helpfulness
  FROM LS_FEEDBACK WHERE agent = 'shopping-assistant' AND feedback_key = 'helpfulness' GROUP BY 1
), cost AS (
  SELECT u.prompt_version, SUM(u.prompt_tokens * p.input_per_1m + u.completion_tokens * p.output_per_1m) / 1e6 AS llm_cost
  FROM LS_LLM_USAGE u JOIN MODEL_PRICING p ON p.model = u.model
  WHERE u.prompt_version IN ('v1', 'v2') GROUP BY 1
)
SELECT s.prompt_version,
       COUNT(*) AS sessions,
       ROUND(e.helpfulness, 3) AS eval_helpfulness,
       ROUND(c.llm_cost / COUNT(*), 3) AS llm_cost_per_session,
       ROUND(100 * COUNT(s.amount) / COUNT(*), 1) AS conversion_pct,
       ROUND(SUM(COALESCE(s.amount, 0)) / COUNT(*), 2) AS revenue_per_session,
       ROUND((SUM(COALESCE(s.amount, 0)) * 0.30 - c.llm_cost) / COUNT(*), 2) AS profit_per_session
FROM sessions s JOIN evals e ON e.prompt_version = s.prompt_version JOIN cost c ON c.prompt_version = s.prompt_version
GROUP BY s.prompt_version, e.helpfulness, c.llm_cost
ORDER BY 1;

-- 4) Support deflection in dollars (human agent cost: $0.80/minute)
SELECT t.topic,
       COUNT(*) AS tickets,
       ROUND(100 * AVG(IFF(t.resolution = 'resolved_by_agent', 1, 0)), 1) AS deflection_pct,
       ROUND(AVG(t.csat), 2) AS avg_csat,
       ROUND(100 * SUM(l.failed_turns) / SUM(l.turns), 1) AS agent_failed_turn_pct,
       ROUND(SUM(l.prompt_tokens * 0.15 + l.completion_tokens * 0.60) / 1e6, 2) AS agent_llm_cost,
       ROUND(SUM(IFF(t.resolution = 'resolved_by_agent', 1, 0))
             * AVG(IFF(t.resolution = 'escalated_to_human', t.human_minutes, NULL)) * 0.80, 2) AS human_cost_avoided
FROM TICKETS t JOIN LS_SUPPORT_TICKETS l ON l.ticket_id = t.ticket_id
GROUP BY 1
ORDER BY deflection_pct DESC;
"""

(HERE / "northwind_snowflake_setup.sql").write_text(setup_sql)
(HERE / "northwind_demo_queries.sql").write_text(queries_sql)
print("\nWrote northwind_snowflake_setup.sql and northwind_demo_queries.sql")
if not DRY_RUN:
    print(f"Project ID: {project_id}")
    print("Wait ~2 minutes for traces to become queryable, then run the setup SQL in Snowflake.")

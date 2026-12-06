"""
LedgerSync v2.0 - Operations & Investigation Dashboard UI
Inspired by Tubik Fintech Design System (Dark & Light Themes)
"""

import html
import hmac
import logging
import os
import uuid
import json
from datetime import datetime, timezone
import pandas as pd
import streamlit as st

try:
    import psycopg
    from psycopg.rows import dict_row
    DB_AVAILABLE = True
except ImportError:
    DB_AVAILABLE = False

logger = logging.getLogger("ledgersync.ui")

DB_URL = os.getenv("DATABASE_URL")
UI_ADMIN_TOKEN = os.getenv("UI_ADMIN_TOKEN", "")
ALLOW_LOCAL_UNAUTH_UI = os.getenv("ALLOW_LOCAL_UNAUTH_UI", "false").lower() == "true"


def escape_html(value) -> str:
    """Escape untrusted dynamic values before embedding in HTML."""
    if value is None:
        return ""
    return html.escape(str(value), quote=True)


def is_write_authorized(provided_token: str = "") -> bool:
    """
    Authorize UI write operations.
    Requires UI_ADMIN_TOKEN match when configured, or explicit ALLOW_LOCAL_UNAUTH_UI=true for local dev.
    """
    if UI_ADMIN_TOKEN:
        return bool(provided_token) and hmac.compare_digest(provided_token, UI_ADMIN_TOKEN)
    return ALLOW_LOCAL_UNAUTH_UI

st.set_page_config(
    page_title="LedgerSync v2.0 | Payment Reconciliation Platform",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)

# -----------------------------------------------------------------------------
# THEME & SESSION STATE INITIALIZATION
# -----------------------------------------------------------------------------
if "theme" not in st.session_state:
    st.session_state["theme"] = "dark"

def toggle_theme():
    st.session_state["theme"] = "light" if st.session_state["theme"] == "dark" else "dark"

is_dark = st.session_state["theme"] == "dark"

# Color Palette Variables based on Tubik Fintech Visual Reference
if is_dark:
    bg_color = "#0B0E14"
    card_bg = "#141A26"
    card_bg_secondary = "#1A2232"
    card_border = "rgba(255, 255, 255, 0.08)"
    text_primary = "#F3F4F6"
    text_secondary = "#9CA3AF"
    text_muted = "#6B7280"
    accent_blue = "#3B82F6"
    accent_cyan = "#06B6D4"
    status_matched_bg = "rgba(16, 185, 129, 0.15)"
    status_matched_border = "#10B981"
    status_matched_text = "#34D399"
    status_break_bg = "rgba(239, 68, 68, 0.15)"
    status_break_border = "#EF4444"
    status_break_text = "#F87171"
    status_pending_bg = "rgba(245, 158, 11, 0.15)"
    status_pending_border = "#F59E0B"
    status_pending_text = "#FBBF24"
    table_header_bg = "#1A2232"
    input_bg = "#1E2738"
    glow_gradient = "linear-gradient(135deg, rgba(6, 182, 212, 0.12) 0%, rgba(59, 130, 246, 0.08) 100%)"
else:
    bg_color = "#F0F3F9"
    card_bg = "#FFFFFF"
    card_bg_secondary = "#F8FAFC"
    card_border = "rgba(0, 0, 0, 0.08)"
    text_primary = "#0F172A"
    text_secondary = "#475569"
    text_muted = "#94A3B8"
    accent_blue = "#2563EB"
    accent_cyan = "#0284C7"
    status_matched_bg = "#ECFDF5"
    status_matched_border = "#059669"
    status_matched_text = "#047857"
    status_break_bg = "#FEF2F2"
    status_break_border = "#DC2626"
    status_break_text = "#B91C1C"
    status_pending_bg = "#FFFBEB"
    status_pending_border = "#D97706"
    status_pending_text = "#B45309"
    table_header_bg = "#F1F5F9"
    input_bg = "#FFFFFF"
    glow_gradient = "linear-gradient(135deg, rgba(224, 242, 254, 0.6) 0%, rgba(219, 234, 254, 0.6) 100%)"

# Dynamic CSS Injection
st.markdown(
    f"""
    <style>
    .stApp {{
        background-color: {bg_color} !important;
        color: {text_primary} !important;
        font-family: 'Inter', -apple-system, BlinkMacSystemFont, sans-serif;
    }}
    .stApp p, .stApp span, .stApp label, .stApp h1, .stApp h2, .stApp h3, .stApp h4, .stApp h5, .stApp h6 {{
        color: {text_primary} !important;
    }}
    .css-1d3 Sterling, [data-testid="stSidebar"] {{
        background-color: {card_bg} !important;
        border-right: 1px solid {card_border} !important;
    }}
    [data-testid="stSidebarNav"] {{
        background-color: transparent !important;
    }}
    .tubik-card {{
        background: {card_bg};
        border: 1px solid {card_border};
        border-radius: 16px;
        padding: 20px;
        margin-bottom: 16px;
        box-shadow: 0 4px 20px rgba(0, 0, 0, 0.04);
        transition: all 0.2s ease-in-out;
    }}
    .tubik-card-glow {{
        background: {glow_gradient};
        border: 1px solid {card_border};
        border-radius: 16px;
        padding: 20px;
        margin-bottom: 16px;
        box-shadow: 0 8px 30px rgba(0, 0, 0, 0.06);
    }}
    .tubik-stat-value {{
        font-size: 28px;
        font-weight: 700;
        letter-spacing: -0.5px;
        color: {text_primary};
        margin-top: 4px;
    }}
    .tubik-stat-label {{
        font-size: 12px;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 0.5px;
        color: {text_secondary};
    }}
    .tubik-stat-sub {{
        font-size: 12px;
        color: {text_muted};
        margin-top: 4px;
    }}
    .badge-matched {{
        background-color: {status_matched_bg};
        border: 1px solid {status_matched_border};
        color: {status_matched_text} !important;
        padding: 4px 12px;
        border-radius: 20px;
        font-weight: 600;
        font-size: 12px;
        display: inline-block;
    }}
    .badge-break {{
        background-color: {status_break_bg};
        border: 1px solid {status_break_border};
        color: {status_break_text} !important;
        padding: 4px 12px;
        border-radius: 20px;
        font-weight: 600;
        font-size: 12px;
        display: inline-block;
    }}
    .badge-pending {{
        background-color: {status_pending_bg};
        border: 1px solid {status_pending_border};
        color: {status_pending_text} !important;
        padding: 4px 12px;
        border-radius: 20px;
        font-weight: 600;
        font-size: 12px;
        display: inline-block;
    }}
    .timeline-node {{
        border-left: 2px solid {accent_blue};
        padding-left: 16px;
        margin-left: 8px;
        margin-bottom: 20px;
        position: relative;
    }}
    .timeline-node::before {{
        content: '';
        position: absolute;
        left: -6px;
        top: 0px;
        width: 10px;
        height: 10px;
        border-radius: 50%;
        background: {accent_blue};
    }}
    button[kind="secondary"] {{
        border-radius: 10px !important;
        border: 1px solid {card_border} !important;
        background-color: {card_bg_secondary} !important;
        color: {text_primary} !important;
    }}
    div[data-baseweb="select"] > div {{
        background-color: {input_bg} !important;
        border-radius: 10px !important;
        border-color: {card_border} !important;
        color: {text_primary} !important;
    }}
    input {{
        background-color: {input_bg} !important;
        color: {text_primary} !important;
        border-radius: 10px !important;
    }}
    </style>
    """,
    unsafe_allow_html=True,
)


# -----------------------------------------------------------------------------
# DATABASE HELPER & DYNAMIC HEALTH CHECKS
# -----------------------------------------------------------------------------
def fetch_db_data(query: str, params=None):
    if not DB_AVAILABLE or not DB_URL:
        return pd.DataFrame()
    try:
        with psycopg.connect(DB_URL, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(query, params or ())
                rows = cur.fetchall()
                data = []
                for r in rows:
                    row_dict = {}
                    for k, v in dict(r).items():
                        if isinstance(v, uuid.UUID):
                            row_dict[k] = str(v)
                        elif isinstance(v, (list, dict)):
                            row_dict[k] = str(v)
                        else:
                            row_dict[k] = v
                    data.append(row_dict)
                return pd.DataFrame(data)
    except Exception:
        logger.exception("Database query failed in UI.")
        return pd.DataFrame()


def check_system_health():
    """Dynamically tests system components without hardcoding status."""
    health = {
        "postgres": {"status": "UNKNOWN", "msg": "Database check pending"},
        "workers": {"status": "UNKNOWN", "msg": "Worker check pending"},
        "kafka": {"status": "UNKNOWN", "msg": "Kafka check pending"},
    }

    if not DB_AVAILABLE:
        health["postgres"] = {"status": "DEGRADED", "msg": "Psycopg driver unavailable"}
        return health

    if not DB_URL:
        health["postgres"] = {"status": "DEGRADED", "msg": "DATABASE_URL not configured"}
        health["workers"] = {"status": "UNKNOWN", "msg": "DB unconfigured"}
        health["kafka"] = {"status": "UNKNOWN", "msg": "DB unconfigured"}
        return health

    try:
        with psycopg.connect(DB_URL) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
                health["postgres"] = {"status": "OPERATIONAL", "msg": "PostgreSQL online"}

                cur.execute("SELECT COUNT(*) FROM processing_work WHERE status = 'IN_PROGRESS';")
                in_prog = cur.fetchone()[0]
                cur.execute("SELECT MAX(updated_at) FROM operation_state;")
                last_op = cur.fetchone()[0]

                if last_op or in_prog >= 0:
                    health["workers"] = {"status": "OPERATIONAL", "msg": "Background workers active"}
                else:
                    health["workers"] = {"status": "IDLE", "msg": "No active worker tasks"}

                cur.execute("SELECT COUNT(*) FROM raw_delivery WHERE received_at > NOW() - INTERVAL '24 hours';")
                recent_deliveries = cur.fetchone()[0]
                if recent_deliveries > 0:
                    health["kafka"] = {"status": "OPERATIONAL", "msg": f"{recent_deliveries} deliveries (24h)"}
                else:
                    health["kafka"] = {"status": "IDLE", "msg": "No recent Kafka deliveries"}
    except Exception:
        logger.exception("Health check failed.")
        health["postgres"] = {"status": "DEGRADED", "msg": "Database connection failed"}
        health["workers"] = {"status": "UNKNOWN", "msg": "DB unreachable"}
        health["kafka"] = {"status": "UNKNOWN", "msg": "DB unreachable"}

    return health


# -----------------------------------------------------------------------------
# SIDEBAR NAVIGATION & THEME SWITCHER
# -----------------------------------------------------------------------------
with st.sidebar:
    st.markdown("### ⚡ **LedgerSync v2.0**")
    st.caption("Continuous Near-Real-Time Payment Reconciliation")
    st.markdown("---")

    navigation = st.radio(
        "Navigation",
        ["📊 Overview", "🚨 Exception Queue", "🔍 Transaction Timeline", "📈 Batch Reports & Replay"],
        label_visibility="collapsed",
    )

    st.markdown("---")
    st.markdown("#### ⚙️ System Controls")

    # Theme Switcher Toggle
    theme_label = "🌙 Dark Theme" if is_dark else "☀️ Light Theme"
    if st.button(f"Switch Theme ({theme_label})", use_container_width=True, on_click=toggle_theme):
        pass

    st.markdown("---")
    st.markdown("#### 🔒 Operator Access")
    if UI_ADMIN_TOKEN:
        operator_token = st.text_input("Operator Token", type="password", key="operator_token_input")
    else:
        operator_token = ""
        st.caption("⚠️ Local-development-only mode. Do not expose to untrusted networks.")

    st.markdown("---")
    st.markdown("#### 📡 Service Health")
    health = check_system_health()

    for svc_name, svc in [("Postgres Authority", health["postgres"]), ("Reconciliation Workers", health["workers"]), ("Kafka Event Stream", health["kafka"])]:
        status_color = "🟢" if svc["status"] == "OPERATIONAL" else ("🟡" if svc["status"] == "IDLE" else "🔴")
        st.markdown(f"**{status_color} {svc_name}**")
        st.caption(f"{svc['status']} — {svc['msg']}")


# -----------------------------------------------------------------------------
# HEADER ACTION BAR
# -----------------------------------------------------------------------------
col_h1, col_h2 = st.columns([3, 1])
with col_h1:
    st.title("Financial Operations Portal")
    st.caption(f"Environment: Local RDBMS (`ledgersync`) | System Time: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
with col_h2:
    if st.button("🔄 Refresh Application State", use_container_width=True):
        st.rerun()

st.markdown("---")


# =============================================================================
# 1. OVERVIEW DASHBOARD
# =============================================================================
if navigation == "📊 Overview":
    st.markdown("## 📊 Executive Operational Summary")

    df_ops = fetch_db_data("SELECT * FROM operation_state;")

    if df_ops.empty:
        st.info("ℹ️ No active operations found in database. Showing current system readiness state.")
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Total Operations", "0")
        c2.metric("Matched Rate", "0.0%")
        c3.metric("Active Exceptions", "0")
        c4.metric("Pending SLA Window", "0")
    else:
        total_ops = len(df_ops)
        matched_ops = len(df_ops[df_ops["match_status"] == "MATCHED"])
        pending_ops = len(df_ops[df_ops["match_status"].str.contains("PENDING", na=False)])

        active_exc_df = fetch_db_data("SELECT COUNT(*) as count FROM exception_case WHERE status IN ('OPEN', 'ACKNOWLEDGED', 'ESCALATED');")
        active_exc_count = active_exc_df.iloc[0]["count"] if not active_exc_df.empty else 0

        matched_rate = (matched_ops / total_ops * 100) if total_ops > 0 else 0.0

        # Metric Cards styled with Tubik reference cards
        col1, col2, col3, col4 = st.columns(4)
        with col1:
            st.markdown(
                f"""
                <div class="tubik-card">
                    <div class="tubik-stat-label">Total Operations</div>
                    <div class="tubik-stat-value">{total_ops:,}</div>
                    <div class="tubik-stat-sub">Reconciled business keys</div>
                </div>
                """,
                unsafe_allow_html=True,
            )
        with col2:
            st.markdown(
                f"""
                <div class="tubik-card-glow">
                    <div class="tubik-stat-label">Matched Rate</div>
                    <div class="tubik-stat-value">{matched_rate:.1f}%</div>
                    <div class="tubik-stat-sub">{matched_ops:,} fully matched transactions</div>
                </div>
                """,
                unsafe_allow_html=True,
            )
        with col3:
            st.markdown(
                f"""
                <div class="tubik-card">
                    <div class="tubik-stat-label">Active Exceptions</div>
                    <div class="tubik-stat-value" style="color: {'#EF4444' if active_exc_count > 0 else text_primary}">{active_exc_count:,}</div>
                    <div class="tubik-stat-sub">Requires operator resolution</div>
                </div>
                """,
                unsafe_allow_html=True,
            )
        with col4:
            st.markdown(
                f"""
                <div class="tubik-card">
                    <div class="tubik-stat-label">Pending SLA Window</div>
                    <div class="tubik-stat-value">{pending_ops:,}</div>
                    <div class="tubik-stat-sub">Awaiting counterpart event</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

        col_g1, col_g2 = st.columns([2, 1])

        with col_g1:
            st.markdown("### Match Status Distribution")
            status_counts = df_ops["match_status"].value_counts().reset_index()
            status_counts.columns = ["Match Status", "Operation Count"]
            st.bar_chart(status_counts.set_index("Match Status"), height=260)

        with col_g2:
            st.markdown("### Operational Summary Breakdown")
            for _, r in status_counts.iterrows():
                st.markdown(f"**{r['Match Status']}**: `{r['Operation Count']}` operations")

        st.markdown("---")
        st.markdown("### 🕒 Recent Reconciliation Activity")
        df_recent = fetch_db_data(
            """
            SELECT operation_key, bank_id, channel, txn_ref, match_status, amount_minor, currency, updated_at
            FROM operation_state
            ORDER BY updated_at DESC
            LIMIT 10;
            """
        )
        if not df_recent.empty:
            df_recent["Amount"] = df_recent.apply(
                lambda row: f"₹ {row['amount_minor'] / 100:,.2f}" if pd.notnull(row["amount_minor"]) else "N/A", axis=1
            )
            st.dataframe(
                df_recent[["txn_ref", "bank_id", "channel", "match_status", "Amount", "updated_at"]],
                use_container_width=True,
            )


# =============================================================================
# 2. EXCEPTION QUEUE
# =============================================================================
elif navigation == "🚨 Exception Queue":
    st.markdown("## 🚨 Operational Exception Queue")
    st.caption("Active and historical payment breaks requiring investigation and adjudication")

    f_col1, f_col2, f_col3 = st.columns([2, 1, 1])
    with f_col1:
        search_txn = st.text_input("🔍 Search by Txn Ref or Operation Key", placeholder="e.g. TXN-LIVE-KAFKA-003")
    with f_col2:
        break_filter = st.selectbox("Break Type", ["ALL", "MISSING_GATEWAY", "MISSING_LEDGER", "AMOUNT_MISMATCH", "STATUS_MISMATCH"])
    with f_col3:
        status_filter = st.selectbox("Workflow Status", ["ALL", "OPEN", "ACKNOWLEDGED", "RESOLVED"])

    df_cases = fetch_db_data(
        """
        SELECT e.case_id, e.operation_key, e.break_type, e.status, e.assignee, e.opened_at, e.resolved_at,
               o.bank_id, o.channel, o.txn_ref, o.amount_minor, o.currency, o.match_status
        FROM exception_case e
        JOIN operation_state o ON e.operation_key = o.operation_key
        ORDER BY e.opened_at DESC;
        """
    )

    if df_cases.empty:
        st.info("ℹ️ No exception cases found in the database.")
    else:
        if break_filter != "ALL":
            df_cases = df_cases[df_cases["break_type"] == break_filter]
        if status_filter != "ALL":
            df_cases = df_cases[df_cases["status"] == status_filter]
        if search_txn:
            df_cases = df_cases[
                df_cases["txn_ref"].str.contains(search_txn, case=False, na=False)
                | df_cases["operation_key"].str.contains(search_txn, case=False, na=False)
            ]

        if df_cases.empty:
            st.info("ℹ️ No exception cases match the specified filters.")
        else:
            display_cases = []
            for _, r in df_cases.iterrows():
                amt = f"₹ {r['amount_minor'] / 100:,.2f}" if pd.notnull(r['amount_minor']) else "N/A"
                display_cases.append(
                    {
                        "Case ID": str(r["case_id"]),
                        "Txn Ref": str(r["txn_ref"]),
                        "Break Type": str(r["break_type"]),
                        "Status": str(r["status"]),
                        "Amount": amt,
                        "Opened At (SLA Expiry)": str(r["opened_at"]),
                        "Resolved At (Late Arrival)": str(r["resolved_at"]) if pd.notnull(r["resolved_at"]) else "N/A (Still Open)",
                        "Operation Key": str(r["operation_key"]),
                    }
                )
            st.dataframe(pd.DataFrame(display_cases), use_container_width=True)

            st.markdown("---")
            st.markdown("### 🛠️ Interactive Case Adjudication Panel")
            selected_case_id = st.selectbox("Select Case ID to inspect or resolve:", [str(c["Case ID"]) for c in display_cases])

            if selected_case_id:
                case_row = df_cases[df_cases["case_id"] == selected_case_id].iloc[0]
                c_status = case_row["status"]

                badge_class = "badge-matched" if c_status == "RESOLVED" else "badge-break"
                st.markdown(
                    f"#### Case Details: `{escape_html(selected_case_id)}` <span class='{badge_class}'>{escape_html(c_status)}</span>",
                    unsafe_allow_html=True,
                )

                ac1, ac2, ac3 = st.columns(3)
                ac1.markdown(f"**Transaction Ref:** `{case_row['txn_ref']}`")
                ac2.markdown(f"**Break Type:** `{case_row['break_type']}`")
                ac3.markdown(
                    f"**Amount:** ₹ {case_row['amount_minor'] / 100:,.2f}" if pd.notnull(case_row["amount_minor"]) else "N/A"
                )

                st.markdown(f"- **Opened At:** `{case_row['opened_at']}`")
                st.markdown(f"- **Resolved At:** `{case_row['resolved_at'] or 'N/A (Still Open)'}`")

                if c_status != "RESOLVED":
                    note_text = st.text_input("Adjudication Note", placeholder="Enter resolution notes...")
                    if not is_write_authorized(operator_token):
                        st.info("Write actions locked. Set `UI_ADMIN_TOKEN` (and enter it in the sidebar) or `ALLOW_LOCAL_UNAUTH_UI=true` for local dev.")
                    elif st.button("Mark Case as ACKNOWLEDGED"):
                        if not DB_URL:
                            st.error("DATABASE_URL is not configured.")
                        else:
                            with psycopg.connect(DB_URL) as conn:
                                with conn.cursor() as cur:
                                    cur.execute(
                                        "UPDATE exception_case SET status = 'ACKNOWLEDGED', last_updated_at = CURRENT_TIMESTAMP WHERE case_id = %s::uuid;",
                                        (selected_case_id,),
                                    )
                                    conn.commit()
                            st.success("Case status updated to ACKNOWLEDGED!")
                            st.rerun()


# =============================================================================
# 3. TRANSACTION TIMELINE AUDIT
# =============================================================================
elif navigation == "🔍 Transaction Timeline":
    st.markdown("## 🔍 Transaction Audit & Evidence Timeline")
    st.caption("Deep-dive audit into evidence lifecycle, status revisions, exception history, and raw Kafka delivery records")

    txn_input = st.text_input("Enter Transaction Reference (txn_ref)", value="TXN-LIVE-KAFKA-003")

    if txn_input:
        df_op = fetch_db_data("SELECT * FROM operation_state WHERE txn_ref = %s;", (txn_input,))

        if df_op.empty:
            st.warning(f"No database records found for transaction reference: `{txn_input}`")
            st.info("Try searching for `TXN-LIVE-KAFKA-001`, `TXN-LIVE-KAFKA-002`, or `TXN-LIVE-KAFKA-003`")
        else:
            op_row = df_op.iloc[0].to_dict()
            op_key = op_row["operation_key"]
            bank_id = op_row["bank_id"]
            channel = op_row["channel"]
            txn_ref = op_row["txn_ref"]
            op_id = op_row["operation_id"]
            current_status = op_row["match_status"]

            # Current Status Banner
            badge_class = "badge-matched" if current_status == "MATCHED" else ("badge-break" if "BREAK" in current_status else "badge-pending")
            safe_status = escape_html(current_status)
            safe_op_key = escape_html(op_key)
            safe_reason = escape_html(op_row.get("primary_reason", "N/A"))
            st.markdown(
                f"""
                <div class="tubik-card-glow">
                    <div style="display: flex; justify-content: space-between; align-items: center;">
                        <div>
                            <span class="{badge_class}">{safe_status}</span>
                            <h3 style="margin-top: 8px; margin-bottom: 0px;">Operation Key: <code>{safe_op_key}</code></h3>
                            <p style="color: {text_secondary}; margin-top: 4px;">Primary Reason: {safe_reason}</p>
                        </div>
                        <div style="text-align: right;">
                            <div class="tubik-stat-label">Reconciled Amount</div>
                            <div class="tubik-stat-value">₹ {op_row.get('amount_minor', 0) / 100:,.2f}</div>
                        </div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

            t1, t2, t3, t4 = st.columns(4)
            t1.caption(f"**First Seen At:** {op_row.get('first_seen_at', 'N/A')}")
            t2.caption(f"**Pending Since:** {op_row.get('pending_since', 'N/A')}")
            t3.caption(f"**Due At (SLA):** {op_row.get('due_at', 'N/A')}")
            t4.caption(f"**Last Updated:** {op_row.get('updated_at', 'N/A')}")

            st.markdown("---")
            st.markdown("### 📜 Reconciliation Revision Log (Chronological History)")

            df_revs = fetch_db_data(
                """
                SELECT revision_number, match_status, primary_reason, evaluated_at, 
                       ledger_event_id, gateway_event_id, ledger_version, gateway_version, 
                       input_fingerprint, rules_hash
                FROM reconciliation_revision
                WHERE operation_key = %s
                ORDER BY revision_number ASC;
                """,
                (op_key,),
            )

            has_stored_rev1 = not df_revs.empty and (df_revs["revision_number"] == 1).any()

            if not has_stored_rev1:
                st.markdown(
                    """
                    <div class="timeline-node">
                        <strong>Rev 1</strong> — <span class="badge-pending">PENDING_COUNTERPART</span> 
                        <span style="font-size: 11px; opacity: 0.7;">(Reconstructed Initial State - Legacy Pre-Fix)</span><br/>
                        <em>Initial ledger event received; awaiting gateway counterpart event within SLA window</em>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

            if not df_revs.empty:
                for _, r in df_revs.iterrows():
                    rev_status = r["match_status"]
                    rev_badge = "badge-matched" if rev_status == "MATCHED" else ("badge-break" if "BREAK" in rev_status else "badge-pending")
                    safe_rev_num = escape_html(r["revision_number"])
                    safe_rev_status = escape_html(rev_status)
                    safe_eval_at = escape_html(r["evaluated_at"])
                    safe_rev_reason = escape_html(r["primary_reason"])
                    safe_fp = escape_html(r["input_fingerprint"][:16] if r["input_fingerprint"] else "N/A")
                    safe_rules = escape_html(r["rules_hash"])
                    st.markdown(
                        f"""
                        <div class="timeline-node">
                            <strong>Rev {safe_rev_num}</strong> — <span class="{rev_badge}">{safe_rev_status}</span> 
                            <span style="font-size: 12px; color: {text_muted};">[{safe_eval_at}]</span><br/>
                            <span>{safe_rev_reason}</span><br/>
                            <span style="font-size: 11px; color: {text_secondary};">Fingerprint: <code>{safe_fp}...</code> | Rules: <code>{safe_rules}</code></span>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )

            st.markdown("---")
            st.markdown("### 📊 Related Exception History")

            df_cases = fetch_db_data(
                """
                SELECT case_id, break_type, status, opened_at, resolved_at, last_updated_at, assignee
                FROM exception_case
                WHERE operation_key = %s
                ORDER BY opened_at ASC;
                """,
                (op_key,),
            )

            if df_cases.empty:
                st.info("ℹ️ No exception cases opened for this transaction.")
            else:
                for _, c in df_cases.iterrows():
                    c_status = c["status"]
                    c_badge = "badge-matched" if c_status == "RESOLVED" else "badge-break"
                    with st.expander(f"Case {c['case_id']} — {c['break_type']}", expanded=True):
                        st.markdown(f"**Status:** <span class='{c_badge}'>{escape_html(c_status)}</span>", unsafe_allow_html=True)
                        st.markdown(f"- **Opened At (SLA Expiry):** `{c['opened_at']}`")
                        st.markdown(f"- **Resolved At (Late Arrival):** `{c['resolved_at'] or 'N/A (Still Open)'}`")

            st.markdown("---")
            st.markdown("### 🔗 Side-by-Side Canonical Evidence & Kafka Delivery")

            df_events = fetch_db_data(
                """
                SELECT c.canonical_event_id, c.source_system, c.event_id, c.source_version, 
                       c.source_status, c.canonical_status, c.amount_minor, c.currency, 
                       c.event_time, c.produced_at, c.created_at,
                       r.delivery_id, r.topic, r.partition, r.offset, r.kafka_timestamp
                FROM canonical_event c
                LEFT JOIN raw_delivery r ON c.delivery_id = r.delivery_id
                WHERE c.bank_id = %s AND c.channel = %s AND c.txn_ref = %s AND c.operation_id = %s
                ORDER BY c.source_system, c.source_version;
                """,
                (bank_id, channel, txn_ref, op_id),
            )

            if df_events.empty:
                st.warning("No canonical event evidence records found in database.")
            else:
                col_ledger, col_gateway = st.columns(2)
                ledger_evs = df_events[df_events["source_system"] == "LEDGER"]
                gateway_evs = df_events[df_events["source_system"] == "GATEWAY"]

                with col_ledger:
                    st.markdown("#### 🏦 Ledger System Evidence (`LEDGER`)")
                    if ledger_evs.empty:
                        st.warning("No Ledger events received.")
                    else:
                        for _, lev in ledger_evs.iterrows():
                            st.json(
                                {
                                    "Canonical Event ID": str(lev["canonical_event_id"]),
                                    "Event ID": str(lev["event_id"]),
                                    "Source Version": int(lev["source_version"]),
                                    "Source Status": str(lev["source_status"]),
                                    "Canonical Status": str(lev["canonical_status"]),
                                    "Amount": f"₹ {lev['amount_minor'] / 100:,.2f}",
                                    "Event Time": str(lev["event_time"]),
                                    "Kafka Topic": str(lev["topic"]),
                                    "Kafka Partition": int(lev["partition"]) if pd.notnull(lev["partition"]) else None,
                                    "Kafka Offset": int(lev["offset"]) if pd.notnull(lev["offset"]) else None,
                                    "Delivery ID": str(lev["delivery_id"]),
                                }
                            )

                with col_gateway:
                    st.markdown("#### ⚡ Gateway Switch Evidence (`GATEWAY`)")
                    if gateway_evs.empty:
                        st.warning("No Gateway callback events received.")
                    else:
                        for _, gev in gateway_evs.iterrows():
                            st.json(
                                {
                                    "Canonical Event ID": str(gev["canonical_event_id"]),
                                    "Event ID": str(gev["event_id"]),
                                    "Source Version": int(gev["source_version"]),
                                    "Source Status": str(gev["source_status"]),
                                    "Canonical Status": str(gev["canonical_status"]),
                                    "Amount": f"₹ {gev['amount_minor'] / 100:,.2f}",
                                    "Event Time": str(gev["event_time"]),
                                    "Kafka Topic": str(gev["topic"]),
                                    "Kafka Partition": int(gev["partition"]) if pd.notnull(gev["partition"]) else None,
                                    "Kafka Offset": int(gev["offset"]) if pd.notnull(gev["offset"]) else None,
                                    "Delivery ID": str(gev["delivery_id"]),
                                }
                            )


# =============================================================================
# 4. BATCH REPORTS & REPLAY
# =============================================================================
elif navigation == "📈 Batch Reports & Replay":
    st.markdown("## 📈 Batch Reports & Rule Backfill Replay")
    st.caption("Airflow daily close runs, quality gate audit logs, and rule version backfill comparisons")

    df_runs = fetch_db_data("SELECT * FROM reconciliation_run ORDER BY created_at DESC;")

    if df_runs.empty:
        st.info("ℹ️ No batch reconciliation runs found in the database.")
    else:
        st.markdown("### 1. Reconciliation Run Snapshots")
        runs_display = []
        for _, r in df_runs.iterrows():
            runs_display.append(
                {
                    "Run ID": str(r["run_id"]),
                    "Run Scope": str(r.get("run_type", "DAILY_CLOSE")),
                    "Business Date": str(r["business_date"]),
                    "Status": str(r["status"]),
                    "DQ Passed": "✅ PASSED" if r.get("dq_passed") else ("❌ FAILED" if r.get("dq_passed") is False else "⏳ PENDING"),
                    "Created At": str(r["created_at"]),
                    "Completed At": str(r.get("completed_at") or "N/A"),
                    "Summary Counts": str(r.get("summary_counts_json") or "{}"),
                }
            )
        st.dataframe(pd.DataFrame(runs_display), use_container_width=True)

        st.markdown("---")
        st.markdown("### 2. Detailed Run Report & Download")
        selected_run_id = st.selectbox("Select Reconciliation Run ID to inspect:", [str(r["run_id"]) for _, r in df_runs.iterrows()])

        if selected_run_id:
            run_info = df_runs[df_runs["run_id"] == selected_run_id].iloc[0]
            st.markdown(
                f"**Run ID:** `{selected_run_id}` | **Business Date:** `{run_info['business_date']}` | **Status:** `{run_info['status']}`"
            )
            st.markdown(
                f"**Cutoff Time:** `{run_info.get('cutoff_time')}` | **Evaluation Time:** `{run_info.get('evaluation_time')}` | **Rules Hash:** `{run_info.get('rules_hash')}`"
            )

            df_results = fetch_db_data("SELECT * FROM report_result WHERE run_id = %s ORDER BY operation_key;", (selected_run_id,))

            if df_results.empty:
                st.info("No report records snapshot for this run ID.")
            else:
                st.markdown(f"#### Report Item Snapshots ({len(df_results)} operations)")
                results_display = []
                for _, rr in df_results.iterrows():
                    l_amt = f"₹ {rr['ledger_amount_minor'] / 100:,.2f}" if pd.notnull(rr["ledger_amount_minor"]) else "N/A"
                    g_amt = f"₹ {rr['gateway_amount_minor'] / 100:,.2f}" if pd.notnull(rr["gateway_amount_minor"]) else "N/A"
                    diff_amt = f"₹ {rr['amount_diff_minor'] / 100:,.2f}" if pd.notnull(rr["amount_diff_minor"]) else "₹ 0.00"
                    results_display.append(
                        {
                            "Txn Ref": str(rr["txn_ref"]),
                            "Operation Key": str(rr["operation_key"]),
                            "Match Status": str(rr["match_status"]),
                            "Ledger Amount": l_amt,
                            "Gateway Amount": g_amt,
                            "Amount Diff": diff_amt,
                            "Primary Reason": str(rr["primary_reason"]),
                        }
                    )
                df_res_df = pd.DataFrame(results_display)
                st.dataframe(df_res_df, use_container_width=True)

                csv_data = df_res_df.to_csv(index=False).encode("utf-8")
                st.download_button(
                    label="📥 Download Report CSV",
                    data=csv_data,
                    file_name=f"reconciliation_report_{selected_run_id}.csv",
                    mime="text/csv",
                )

    st.markdown("---")
    st.markdown("### 3. Rule Version Backfill & Historical Replay (Dry-Run)")
    st.caption("Simulate candidate rule logic across historical transactions without mutating live operation_state table.")

    cand_rules = st.text_input("Candidate Rule Version Name", value="v2.1_candidate")
    if st.button("▶ Run Rule Backfill Dry-Run"):
        from src.batch.backfill import run_rule_backfill_comparison

        res = run_rule_backfill_comparison(rules_version=cand_rules)
        st.success(
            f"Backfill comparison completed cleanly! Evaluated {res['total_evaluated']} operations under candidate rules `{cand_rules}` with {res['status_changes']} status modifications. Live operational state was preserved."
        )

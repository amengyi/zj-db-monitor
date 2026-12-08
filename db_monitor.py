# -*- coding: utf-8 -*-
"""数据库存储空间实时监控（Streamlit Cloud 部署版）"""
import html as _h
import os
import sqlite3
import time
from datetime import datetime, timedelta

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st

# ---------- 数据库配置（密码放 st.secrets，不入代码库） ----------
DB_CONF = {
    "host": st.secrets.get("PG_HOST", "pgm-bp13olu77l4k8w41.pg.rds.aliyuncs.com"),
    "user": st.secrets.get("PG_USER", "admin_china"),
    "password": st.secrets["PG_PASSWORD"],
    "port": int(st.secrets.get("PG_PORT", 5432)),
    "dbname": st.secrets.get("PG_DBNAME", "bopha_china"),
}
HISTORY_DB = os.path.join("/tmp", "db_monitor_history.db")
RETAIN_DAYS = 30  # 历史保留天数


def fmt_size(b):
    b = float(b)
    for u in ["B", "KB", "MB", "GB", "TB"]:
        if b < 1024 or u == "TB":
            return f"{b:,.2f} {u}" if u != "B" else f"{int(b)} B"
        b /= 1024


def get_pg_conn(try_secs=10):
    """带重试的连接：Streamlit Cloud 冷启动首次连接偶发超时"""
    last = None
    for _ in range(3):
        try:
            return psycopg2.connect(connect_timeout=try_secs, **DB_CONF)
        except psycopg2.OperationalError as e:
            last = e
            time.sleep(2)
    raise last


def pg_guard(fn, *args, **kwargs):
    """连��失败时给出可操作的提示，而不是白屏 Traceback"""
    try:
        return fn(*args, **kwargs)
    except psycopg2.OperationalError as e:
        msg = str(e)
        if "timeout" in msg or "timed out" in msg:
            hint = ("连接超时：最可能是阿里云 RDS 白名单未放行 Streamlit Cloud 服务器 IP。"
                    "请到 RDS 控制台 → 数据安全性 → 白名单，临时放开后重试。")
        elif "password" in msg or "authentication" in msg:
            hint = "认证失败：请检查 App 的 Secrets 中 PG_PASSWORD 是否正确。"
        else:
            hint = "数据库连接失败：请检查 RDS 实例状态与白名单设置。"
        st.error(f"⚠️ {hint}\n\n原始错误：`{msg}`")
        st.stop()
    except psycopg2.DatabaseError as e:
        st.error(f"⚠️ 数据库查询失败：`{e}`")
        st.stop()


def fetch_db_sizes():
    """实例级：一次连接拿到所有库的大小"""
    cur = get_pg_conn().cursor()
    cur.execute("""
        SELECT datname, pg_database_size(datname)
        FROM pg_database
        WHERE datallowconn
          AND datname NOT IN ('template1', 'rdsadmin', 'postgres')
        ORDER BY 2 DESC""")
    rows = cur.fetchall()
    return pd.DataFrame(rows, columns=["数据库", "bytes"])


def save_snapshot(df):
    """写入本地 SQLite 历史库（含 __total__ 实例级虚拟行）"""
    now = datetime.now()
    try:
        with sqlite3.connect(HISTORY_DB, timeout=10) as con:
            con.execute("""CREATE TABLE IF NOT EXISTS size_history
                           (ts TEXT, dbname TEXT, bytes INTEGER)""")
            rows = [(now.isoformat(timespec="seconds"), r["数据库"], int(r["bytes"]))
                    for _, r in df.iterrows()]
            rows.append((now.isoformat(timespec="seconds"), "__total__",
                         int(df["bytes"].sum())))
            con.executemany("INSERT INTO size_history VALUES (?,?,?)", rows)
            con.execute("DELETE FROM size_history WHERE ts < ?",
                        ((now - timedelta(days=RETAIN_DAYS)).isoformat(timespec="seconds"),))
    except Exception:
        pass  # 历史记录写失败不影响实时监控（云端容器 /tmp 可能只读或锁库）


@st.cache_data(ttl=5, show_spinner=False)
def load_history():
    try:
        if not os.path.exists(HISTORY_DB):
            return pd.DataFrame(columns=["时间", "数据库", "bytes"])
        with sqlite3.connect(HISTORY_DB, timeout=10) as con:
            df = pd.read_sql("SELECT ts, dbname, bytes FROM size_history ORDER BY ts", con)
        df.columns = ["时间", "数据库", "bytes"]
        df["时间"] = pd.to_datetime(df["时间"])
        return df
    except Exception:
        return pd.DataFrame(columns=["时间", "数据库", "bytes"])


@st.cache_data(ttl=300, show_spinner=False)
def fetch_table_detail(dbname):
    """库内表级明细：top 30 大表（尝试用同一账号连目标库）"""
    cfg = dict(DB_CONF)
    cfg["dbname"] = dbname
    conn = psycopg2.connect(connect_timeout=10, **cfg)
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT c.relname,
                   pg_total_relation_size(c.oid),
                   pg_relation_size(c.oid),
                   pg_indexes_size(c.oid),
                   c.reltuples::bigint
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public' AND c.relkind = 'r'
            ORDER BY 2 DESC LIMIT 30""")
        rows = cur.fetchall()
    finally:
        conn.close()
    df = pd.DataFrame(rows, columns=["表名", "总大小bytes", "数据bytes", "索引bytes", "行数估算"])
    if len(df):
        # 与总览页统一：按 1024^3 换算，标签统一叫 GB（云盘容量同口径）
        df["总大小(GB)"] = df["总大小bytes"] / 1024**3
        df["数据(GB)"] = df["数据bytes"] / 1024**3
        df["索引(GB)"] = df["索引bytes"] / 1024**3
        # 保留 bytes 列：数据字典卡片需按 bytes 计算可读大小
        df = df.drop(columns=["数据bytes", "索引bytes"])
    return df


@st.cache_data(ttl=600, show_spinner=False)
def fetch_tables_meta(dbname):
    """库内全部表 + 表注释 + 行数估算"""
    cfg = dict(DB_CONF)
    cfg["dbname"] = dbname
    conn = psycopg2.connect(connect_timeout=10, **cfg)
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT c.relname,
                   obj_description(c.oid, 'pg_class'),
                   c.reltuples::bigint
            FROM pg_class c
            WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'r'
            ORDER BY c.relname""")
        rows = cur.fetchall()
    finally:
        conn.close()
    return pd.DataFrame(rows, columns=["表名", "表注释", "行数估算"])


@st.cache_data(ttl=600, show_spinner=False)
def fetch_columns(dbname, table):
    """表字段元数据：字段名/类型/非空/默认值/备注 + 主键定义"""
    cfg = dict(DB_CONF)
    cfg["dbname"] = dbname
    conn = psycopg2.connect(connect_timeout=10, **cfg)
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT a.attname,
                   format_type(a.atttypid, a.atttypmod),
                   a.attnotnull,
                   pg_get_expr(d.adbin, d.adrelid),
                   col_description(a.attrelid, a.attnum)
            FROM pg_attribute a
            LEFT JOIN pg_attrdef d
                   ON d.adrelid = a.attrelid AND d.adnum = a.attnum
            WHERE a.attrelid = (SELECT oid FROM pg_class
                                WHERE relname = %s
                                  AND relnamespace = 'public'::regnamespace)
              AND a.attnum > 0 AND NOT a.attisdropped
            ORDER BY a.attnum""", (table,))
        rows = cur.fetchall()
        cur.execute("""
            SELECT pg_get_constraintdef(oid)
            FROM pg_constraint
            WHERE conrelid = (SELECT oid FROM pg_class
                              WHERE relname = %s
                                AND relnamespace = 'public'::regnamespace)
              AND contype = 'p'""", (table,))
        pk = [r[0] for r in cur.fetchall()]
    finally:
        conn.close()
    df = pd.DataFrame(rows, columns=["字段名", "类型", "非空", "默认值", "备注"])
    return df, pk


def build_ddl(table, table_comment, cols, pk):
    """重建建表语句（含默认值/NOT NULL/主键）+ 表及字段 COMMENT 语句"""
    defs = []
    for _, r in cols.iterrows():
        s = f'    "{r["字段名"]}" {r["类型"]}'
        if pd.notna(r["默认值"]):
            s += f' DEFAULT {r["默认值"]}'
        if r["非空"]:
            s += " NOT NULL"
        defs.append(s)
    defs.extend(f"    {p}" for p in pk)
    ddl = f'CREATE TABLE "{table}" (\n' + ",\n".join(defs) + "\n);\n"

    def esc(t):
        return str(t).replace("'", "''")

    if pd.notna(table_comment):
        ddl += f'\nCOMMENT ON TABLE "{table}" IS \'{esc(table_comment)}\';\n'
    for _, r in cols.iterrows():
        if pd.notna(r["备注"]):
            ddl += (f'COMMENT ON COLUMN "{table}"."{r["字段名"]}" '
                    f'IS \'{esc(r["备注"])}\';\n')
    return ddl


def growth(hist, dbname, hours):
    """近 N 小时增长（与最早不早于 N 小时前的快照比较）"""
    sub = hist[(hist["数据库"] == dbname) & (hist["bytes"] > 0)]
    if len(sub) < 2:
        return None
    now = datetime.now()
    cutoff = now - timedelta(hours=hours)
    past = sub[sub["时间"] <= cutoff]
    if past.empty:
        past = sub.iloc[[0]]
    cur_v = sub.iloc[-1]["bytes"]
    old_v = past.iloc[-1]["bytes"]
    return cur_v - old_v


# ---------- 页面 ----------
st.set_page_config(page_title="数据库存储监控", layout="wide")

# 全局视觉风格：仿 DataHub/DataWorks 数据目录的卡片式设计
st.markdown("""
<style>
:root { --dd-primary:#1f6feb; --dd-border:#e6e8eb; --dd-bg:#f7f9fc; }
section[data-testid="stSidebar"] { background:#0f172a; }
section[data-testid="stSidebar"] * { color:#e2e8f0 !important; }
section[data-testid="stSidebar"] .stSelectbox label,
section[data-testid="stSidebar"] .stSlider label,
section[data-testid="stSidebar"] .stNumberInput label { color:#94a3b8 !important; }
/* 侧边栏输入控件：深色底 + 浅色字（覆盖上面的通配染色，保证可读） */
section[data-testid="stSidebar"] input,
section[data-testid="stSidebar"] textarea {
    background:#1e293b !important; color:#f8fafc !important;
    border:1px solid #334155 !important; border-radius:6px;
}
/* number_input 的上下步进按钮 */
section[data-testid="stSidebar"] .stNumberInput button {
    background:#334155 !important; color:#e2e8f0 !important; border:none;
}
/* selectbox / multiselect 下拉展开面板为浅色底，文字改深色 */
section[data-testid="stSidebar"] [data-baseweb="popover"] *,
section[data-testid="stSidebar"] [data-baseweb="menu"] *,
section[data-testid="stSidebar"] [data-baseweb="select"] ul *,
section[data-testid="stSidebar"] li[role="option"],
section[data-testid="stSidebar"] li[aria-selected] { color:#0f172a !important; background:#ffffff !important; }
section[data-testid="stSidebar"] li[aria-selected="true"],
section[data-testid="stSidebar"] li[data-highlighted="true"] { background:#eef2f7 !important; }
/* 下拉框当前值文字（深色容器内）保持浅色 */
section[data-testid="stSidebar"] [data-baseweb="select"] > div,
section[data-testid="stSidebar"] [data-baseweb="select"] [class*="ValueContainer"] { color:#e2e8f0 !important; }
.dd-card { border:1px solid var(--dd-border); border-radius:12px;
           background:var(--dd-bg); padding:4px 18px 14px; margin:6px 0 16px; }
.dd-card .dd-head { display:flex; align-items:center; gap:10px; flex-wrap:wrap;
                    padding:12px 0 8px; }
.dd-table-name { font-size:19px; font-weight:700; color:#0f172a; letter-spacing:.3px; }
.dd-badge { display:inline-block; padding:2px 10px; border-radius:999px;
            font-size:12px; font-weight:600; line-height:18px; }
.dd-badge.db  { background:#dbeafe; color:#1d4ed8; }
.dd-badge.pk  { background:#fef3c7; color:#b45309; }
.dd-badge.nn  { background:#dcfce7; color:#15803d; }
.dd-badge.num { background:#ede9fe; color:#6d28d9; }
.dd-badge.txt { background:#cffafe; color:#0e7490; }
.dd-badge.tmp { background:#fce7f3; color:#be185d; }
.dd-badge.other { background:#f1f5f9; color:#475569; }
.dd-comment { color:#64748b; font-size:13px; margin-bottom:4px; }
.dd-stat { font-size:12.5px; color:#64748b; }
.dd-stat b { color:#0f172a; font-weight:600; }
.dd-col-name { font-family:ui-monospace,Menlo,monospace; font-weight:600;
               font-size:12.5px; color:#0f172a; }
.dd-type { font-family:ui-monospace,Menlo,monospace; font-size:12px; }
</style>
""", unsafe_allow_html=True)


def _type_badge(t):
    t = str(t).lower()
    if "timestamp" in t or "date" in t or "time" in t:
        cls = "tmp"
    elif any(k in t for k in ["int", "numeric", "decimal", "float", "real", "double"]):
        cls = "num"
    elif any(k in t for k in ["char", "text", "citext"]):
        cls = "txt"
    else:
        cls = "other"
    return f'<span class="dd-badge {cls} dd-type">{_h.escape(str(t))}</span>'


def _render_table_card(dbname, tname, tcomment, size_row, cols, pk):
    """单张表的数据字典卡片（仿 DataHub 表详情页）"""
    pk_cols = set()
    for d in pk:
        pk_cols |= {c.strip() for c in d.replace("PRIMARY KEY", "")
                    .replace("(", "").replace(")", "").split(",")}
    n = len(cols)
    stats = [f'<b>{n}</b> 个字段', f'<b>{len(pk_cols)}</b> 个主键字段',
             f'<b>{cols["非空"].sum()}</b> 个必填字段']
    if size_row is not None:
        stats += [f'总大小 <b>{fmt_size(size_row["总大小bytes"])}</b>',
                  f'数据 <b>{fmt_size(size_row["数据(GB)"] * 1024**3)}</b>',
                  f'索引 <b>{fmt_size(size_row["索引(GB)"] * 1024**3)}</b>',
                  f'约 <b>{size_row["行数估算"]:,.0f}</b> 行']
    head = (
        '<div class="dd-head">'
        f'<span class="dd-table-name">{_h.escape(dbname)}.{_h.escape(tname)}</span>'
        f'<span class="dd-badge db">库 {_h.escape(dbname)}</span>'
        + ('<span class="dd-badge pk">PRIMARY KEY</span>' if pk else
           '<span class="dd-badge other">无主键</span>')
        + '</div>'
        + ('<div class="dd-comment">' + _h.escape(str(tcomment)) + '</div>'
           if tcomment and str(tcomment) != "nan" else '')
        + '<div class="dd-stat">' + " &nbsp;·&nbsp; ".join(stats) + '</div>'
    )
    rows_html = []
    for _, r in cols.iterrows():
        is_pk = r["字段名"] in pk_cols
        badges = [_type_badge(r["类型"])]
        if is_pk:
            badges.append('<span class="dd-badge pk">🔑 PK</span>')
        if r["非空"]:
            badges.append('<span class="dd-badge nn">NOT NULL</span>')
        default = f'<code>{_h.escape(str(r["默认值"]))}</code>' \
            if pd.notna(r["默认值"]) else "—"
        comment = _h.escape(str(r["备注"])) if r["备注"] and str(r["备注"]) != "nan" \
            else '<span style="color:#cbd5e1">未填写</span>'
        rows_html.append(
            '<tr>'
            '<td style="padding:7px 10px; border-bottom:1px solid var(--dd-border);">'
            f'<span class="dd-col-name">{"🔑 " if is_pk else ""}{_h.escape(r["字段名"])}</span></td>'
            '<td style="padding:7px 10px; border-bottom:1px solid var(--dd-border);">'
            + " ".join(badges) + '</td>'
            '<td style="padding:7px 10px; border-bottom:1px solid var(--dd-border); font-size:12.5px;">'
            + default + '</td>'
            '<td style="padding:7px 10px; border-bottom:1px solid var(--dd-border); font-size:12.5px; color:#475569;">'
            + comment + '</td>'
            '</tr>')
    table_html = (
        '<table style="width:100%; border-collapse:collapse; margin-top:10px;">'
        '<thead><tr style="background:#eef2f7; font-size:12px; color:#64748b;">'
        '<th style="text-align:left; padding:6px 10px;">字段</th>'
        '<th style="text-align:left; padding:6px 10px;">类型 / 约束</th>'
        '<th style="text-align:left; padding:6px 10px;">默认值</th>'
        '<th style="text-align:left; padding:6px 10px;">备注</th>'
        '</tr></thead><tbody>' + "".join(rows_html) + '</tbody></table>')

    st.markdown('<div class="dd-card">' + head + table_html + '</div>',
                unsafe_allow_html=True)


st.title("🗄️ 数据库存储空间监控")


@st.cache_data(ttl=3600, show_spinner=False)
def _pg_version():
    try:
        cur = get_pg_conn().cursor()
        cur.execute("SELECT version()")
        v = cur.fetchone()[0] or ""
        # "PostgreSQL 17.6" 形态
        import re as _re
        mm = _re.search(r"PostgreSQL\s+(\d+(?:\.\d+)?)", v)
        return mm.group(1) if mm else ""
    except Exception:
        return ""


_pv = _pg_version()
st.caption(f"实例：`{DB_CONF['host']}:{DB_CONF['port']}` · "
           f"PostgreSQL {_pv or 'N/A'}（阿里云 RDS）")

# 侧边栏
st.sidebar.title("⚙️ 设置")
interval = st.sidebar.selectbox("自动刷新间隔", ["关闭", "10 秒", "30 秒", "1 分钟", "5 分钟"],
                               index=2)
sec_map = {"关闭": None, "10 秒": 10, "30 秒": 30, "1 分钟": 60, "5 分钟": 300}
refresh_sec = sec_map[interval]
if "quota_gb" not in st.session_state:
    with sqlite3.connect(HISTORY_DB) as _c:
        try:
            _v = _c.execute("SELECT v FROM kv WHERE k='quota_gb'").fetchone()
            st.session_state.quota_gb = int(_v[0]) if _v else 400
        except Exception:
            st.session_state.quota_gb = 400
quota_gb = st.sidebar.number_input("实例容量上限（GB，在阿里云控制台确认规格后填写）",
                                   min_value=10, max_value=32000,
                                   value=st.session_state.quota_gb, step=10,
                                   help="购买实例的实际存储上限，用于计算使用率与预警")
if quota_gb != st.session_state.quota_gb:
    st.session_state.quota_gb = quota_gb
    with sqlite3.connect(HISTORY_DB) as _c:
        _c.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v INTEGER)")
        _c.execute("INSERT OR REPLACE INTO kv VALUES ('quota_gb', ?)", (quota_gb,))
warn_pct, crit_pct = st.sidebar.slider("容量预警阈值 %", 50, 99, (80, 90))
st.sidebar.divider()
st.sidebar.caption("说明：页面打开及每次刷新都会自动采样一次各库大小，"
                   "历史保存在本地 SQLite，用于趋势与增速分析。")

tab1, tab2, tab3 = st.tabs(["📊 总览", "🗂️ 表级明细", "📖 数据字典"])


@st.fragment(run_every=refresh_sec)
def live_overview(hist_all, hist=None):
    """总览全部内容在 fragment 内渲染，自动刷新时整体更新"""
    df = pg_guard(fetch_db_sizes)
    try:
        save_snapshot(df)
    except Exception:
        pass

    used = int(df["bytes"].sum())
    quota = quota_gb * 1024**3
    free = max(quota - used, 0)
    pct = used / quota * 100
    if pct >= crit_pct:
        color, tag = "#e74c3c", "🔴 严重"
    elif pct >= warn_pct:
        color, tag = "#e67e22", "🟠 预警"
    else:
        color, tag = "#27ae60", "🟢 正常"

    # 使用率指标卡按状态着色（重点数据重点标注）
    st.markdown(f'''
    <div style="display:flex;gap:16px;flex-wrap:wrap;margin:4px 0 12px;">
      <div style="flex:1;min-width:170px;border:1px solid {color}55;
                  border-left:5px solid {color};border-radius:10px;
                  padding:10px 16px;background:#ffffff;">
        <div style="color:#64748b;font-size:13.5px;">已用容量</div>
        <div style="color:#0f172a;font-size:24px;font-weight:750;">{fmt_size(used)}</div>
      </div>
      <div style="flex:1;min-width:170px;border:1px solid #e6e8eb;border-radius:10px;
                  padding:10px 16px;background:#ffffff;">
        <div style="color:#64748b;font-size:13.5px;">容量上限（{tag}）</div>
        <div style="color:#334155;font-size:24px;font-weight:700;">{fmt_size(quota)}</div>
      </div>
      <div style="flex:1;min-width:170px;border:1px solid {color}55;
                  border-left:5px solid {color};border-radius:10px;
                  padding:10px 16px;background:{color}0d;">
        <div style="color:#64748b;font-size:13.5px;">使用率</div>
        <div style="color:{color};font-size:24px;font-weight:800;">{pct:.1f} %
            <span style="font-size:13px;font-weight:600;color:#94a3b8;">
            剩余 {fmt_size(free)}</span></div>
      </div>
      <div style="flex:1;min-width:170px;border:1px solid #e6e8eb;border-radius:10px;
                  padding:10px 16px;background:#ffffff;">
        <div style="color:#64748b;font-size:13.5px;">数据库数量 / 最近采样</div>
        <div style="color:#334155;font-size:24px;font-weight:700;">
            {len(df)} 个 · {datetime.now().strftime('%H:%M:%S')}</div>
      </div>
    </div>''', unsafe_allow_html=True)

    # 满盘预测：按近24小时增速外推
    g_total = growth(hist_all, "__total__", 24) if hist_all is not None else None
    if g_total is not None and g_total > 0:
        hours_left = free / g_total
        if hours_left < 24 * 30:
            c1, c2 = st.columns(2)
            c1.warning(f"按近24小时增速 {fmt_size(g_total)}/天，约 "
                       f"{hours_left/24:.0f} 天后满盘，请及时扩容或清理")
        st.caption(f"近24小时增速：{fmt_size(g_total)}/天")

    # 容量使用进度条
    st.progress(min(pct / 100, 1.0), text=f"已用 {fmt_size(used)} / {fmt_size(quota)}（{pct:.1f}%）· 阈值 {warn_pct}%/{crit_pct}%")

    if hist is None:
        hist = hist_all
    g24 = {r["数据库"]: (growth(hist, r["数据库"], 24) if hist is not None else None)
           for _, r in df.iterrows()}
    g1 = {r["数据库"]: (growth(hist, r["数据库"], 1) if hist is not None else None)
          for _, r in df.iterrows()}

    dfv = df.copy()
    dfv["大小(GB)"] = (dfv["bytes"] / 1024**3).round(2)
    dfv["近1小时增量"] = [fmt_size(g1[d]) if g1.get(d) is not None else "—"
                        for d in dfv["数据库"]]
    dfv["近24小时增量"] = [fmt_size(g24[d]) if g24.get(d) is not None else "—"
                         for d in dfv["数据库"]]
    show = dfv[["数据库", "大小(GB)", "近1小时增量", "近24小时增量"]]

    # 重点标注：大小列蓝绿渐变 + 使用占比>50% 标红加粗
    tot = float(show["大小(GB)"].sum()) or 1.0
    sty = show.style.format({"大小(GB)": "{:,.2f}"})
    sty = sty.background_gradient(subset=["大小(GB)"], cmap="GnBu", vmin=0)
    sty = sty.map(lambda v: "color:#d62728;font-weight:700"
                  if isinstance(v, (int, float)) and v / tot > 0.5 else "",
                  subset=["大小(GB)"])
    sty = sty.set_table_styles([
        {"selector": "", "props": "font-size:16px;"},
        {"selector": "th", "props": "font-size:15px;background:#eef2f7;"
                                    "color:#334155;font-weight:700;padding:8px 12px;"},
        {"selector": "td", "props": "padding:8px 12px;"},
    ])
    st.markdown(sty.to_html(), unsafe_allow_html=True)

    fig = px.bar(dfv.head(15), x="大小(GB)", y="数据库", orientation="h",
                 title="各数据库容量 Top 15（GB）", text="大小(GB)")
    fig.update_traces(
        texttemplate="%{x:,.2f}",
        textfont=dict(size=15, family="PingFang SC"),
        textposition="outside",
        # Top1 强调：最大值用深红加粗
    )
    vmax = dfv.head(15)["大小(GB)"].max()
    fig.update_traces(marker_color=["#c0392b" if v == vmax else "#1f6feb"
                                    for v in dfv.head(15)["大小(GB)"]])
    fig.update_layout(
        yaxis=dict(autorange="reversed", tickfont=dict(size=15)),
        xaxis=dict(tickfont=dict(size=14)),
        title=dict(font=dict(size=19)),
        height=520,
        uniformtext=dict(minsize=12, mode="show"),
        margin=dict(l=10, r=30),
    )
    st.plotly_chart(fig, width="stretch")


with tab1:
    st.subheader("实时总览")
    hist_all = load_history()
    live_overview(hist_all)

with tab2:
    st.subheader("表级明细")
    dbs = pg_guard(fetch_db_sizes)["数据库"].tolist()
    dbname = st.selectbox("选择数据库", dbs, index=dbs.index("bopha_china") if "bopha_china" in dbs else 0)
    try:
        tdf = fetch_table_detail(dbname)
        if tdf.empty:
            st.info("该库 public 下没有普通表。")
        else:
            show = tdf[["表名", "总大小(GB)", "数据(GB)", "索引(GB)", "行数估算"]].copy()

            # 重点标注：总大小列蓝紫渐变；>=100 GB 或 Top1 标红加粗
            tot_max = float(show["总大小(GB)"].max()) if len(show) else 0.0
            sty = show.style.format({
                "总大小(GB)": "{:,.2f}", "数据(GB)": "{:,.2f}",
                "索引(GB)": "{:,.2f}", "行数估算": "{:,.0f}"})
            sty = sty.background_gradient(subset=["总大小(GB)"], cmap="PuBu", vmin=0)
            sty = sty.map(
                lambda v: "color:#d62728;font-weight:700"
                if isinstance(v, (int, float)) and (v >= 100 or v == tot_max) else "",
                subset=["总大小(GB)"])
            sty = sty.set_table_styles([
                {"selector": "", "props": "font-size:16px;"},
                {"selector": "th", "props": "font-size:15px;background:#eef2f7;"
                                            "color:#334155;font-weight:700;padding:8px 12px;"},
                {"selector": "td", "props": "padding:8px 12px;"},
            ])
            st.markdown(sty.to_html(), unsafe_allow_html=True)

            fig = px.bar(show.head(20), x="总大小(GB)", y="表名", orientation="h",
                         title=f"{dbname} · Top 20 大表", text="总大小(GB)")
            fig.update_traces(
                texttemplate="%{x:,.2f}",
                textfont=dict(size=15, family="PingFang SC"),
                textposition="outside",
            )
            vmax = float(show.head(20)["总大小(GB)"].max()) if len(show) else 0.0
            fig.update_traces(marker_color=["#c0392b" if v == vmax else "#1f6feb"
                                            for v in show.head(20)["总大小(GB)"]])
            fig.update_layout(
                yaxis=dict(autorange="reversed", tickfont=dict(size=15)),
                xaxis=dict(tickfont=dict(size=14)),
                title=dict(font=dict(size=19)),
                height=600,
                uniformtext=dict(minsize=12, mode="show"),
                margin=dict(l=10, r=30),
            )
            st.plotly_chart(fig, width="stretch")
            st.download_button("导出表级明细 CSV",
                               tdf.to_csv(index=False).encode("utf-8-sig"),
                               f"{dbname}_table_sizes.csv", "text/csv")
    except Exception as e:
        st.error(f"无法连接该库（账号可能无权限）：{e}")

with tab3:
    st.subheader("数据字典")
    dd_dbs = pg_guard(fetch_db_sizes)["数据库"].tolist()
    dd_db = st.selectbox("选择数据库", dd_dbs,
                         index=dd_dbs.index("bopha_china") if "bopha_china" in dd_dbs else 0,
                         key="dd_db")

    if "meta_cache" not in st.session_state:
        st.session_state.meta_cache = {}
    if dd_db not in st.session_state.meta_cache:
        try:
            with st.spinner(f"加载 {dd_db} 表清单…"):
                st.session_state.meta_cache[dd_db] = fetch_tables_meta(dd_db)
        except Exception as e:
            st.error(f"无法读取该库元数据（账号可能无权限）：{e}")
            st.session_state.meta_cache[dd_db] = pd.DataFrame()
    meta = st.session_state.meta_cache[dd_db]

    if meta.empty:
        st.info("该库 public 下没有普通表。")
    else:
        left, right = st.columns([2, 5], gap="medium")

        with left:
            kw = st.text_input("🔍 搜索表名 / 注释", "",
                               placeholder="粘贴表名可直接定位",
                               key="dd_kw")
            m = meta.copy()
            if kw:
                # regex=False：正则特殊字符按字面量处理，避免输入 ( 时崩溃
                mask = m["表名"].str.contains(kw, case=False, na=False, regex=False)
                mask |= m["表注释"].astype(str).str.contains(
                    kw, case=False, na=False, regex=False)
                m = m[mask]
            st.caption(f"共 {len(m)} / {len(meta)} 张表")

            # 排序方式切换
            sortby = st.radio("排序", ["按表名", "按行数"], horizontal=True, key="dd_sort")
            if sortby == "按行数":
                m = m.sort_values("行数估算", ascending=False)
            else:
                m = m.sort_values("表名")

            tables = m["表名"].tolist()
            picks = [t for t in st.session_state.get("dd_tables", []) if t in tables]
            st.multiselect("已选表（可多选）", tables, default=picks, key="dd_tables",
                           placeholder="可在此勾选，或直接点下方表名")

            # 可点击的表清单（点击即选中/取消，选中高亮）
            # 用 on_click 回调修改 dd_tables（回调先于 widget 实例化执行，合法）
            def _toggle_row(t):
                cur = [x for x in st.session_state.get("dd_tables", []) if x != ""]
                if t in cur:
                    cur.remove(t)
                else:
                    cur.append(t)
                st.session_state.dd_tables = cur

            for _, r in m.head(len(m)).iterrows():
                t = r["表名"]
                sel = t in picks
                st.button(("🟦 " if sel else "") + f"📄 {t}", key=f"row_{t}",
                          width="stretch",
                          type="primary" if sel else "secondary",
                          on_click=_toggle_row, args=(t,),
                          help=str(r["表注释"]) if pd.notna(r["表注释"]) else None)

        with right:
            if not picks:
                st.markdown(
                    '<div style="border:2px dashed #e6e8eb; border-radius:12px; '
                    'padding:60px 20px; text-align:center; color:#94a3b8;">'
                    '请在左侧选择一张表查看数据字典</div>', unsafe_allow_html=True)
            else:
                # 大小信息（若目标库可连，取全部表大小做对照）
                sizes = None
                try:
                    sizes = fetch_table_detail(dd_db).set_index("表名")
                except Exception:
                    pass

                for tname in picks:
                    if tname not in meta["表名"].values:
                        continue
                    tcomment = meta.loc[meta["表名"] == tname, "表注释"].iloc[0]
                    size_row = sizes.loc[tname] if sizes is not None and tname in sizes.index \
                        else None
                    with st.spinner(f"加载 {tname} 字段…"):
                        cols, pk = fetch_columns(dd_db, tname)
                    _render_table_card(dd_db, tname, tcomment, size_row, cols, pk)

                    # 导出按钮行
                    b1, b2, _ = st.columns([1, 1, 3])
                    b1.download_button("⬇ 字段 CSV",
                                       cols.to_csv(index=False).encode("utf-8-sig"),
                                       f"{dd_db}.{tname}_columns.csv", "text/csv",
                                       key=f"csv_{tname}")
                    ddl = build_ddl(tname, tcomment, cols, pk)
                    b2.download_button("⬇ DDL .sql", ddl.encode("utf-8"),
                                       f"{dd_db}.{tname}.sql", "text/plain",
                                       key=f"ddl_{tname}")
                    with st.expander("查看建表语句"):
                        st.code(ddl, language="sql")

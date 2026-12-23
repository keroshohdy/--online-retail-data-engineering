"""Simple lab-style pipeline: Excel + API -> bronze/silver/gold -> SQLite star schema -> answers.

Run:
    python pipeline.py --full-refresh     # first time / reload everything
    python pipeline.py                   # next time: only new rows (watermark)
"""
from __future__ import annotations #type hints 

import argparse
import json
import re
import shutil
import sqlite3
import os
import time
import csv
from pathlib import Path

import pandas as pd
import requests
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BASE = Path(__file__).resolve().parent
DATA = BASE / "data"
BRONZE, SILVER, GOLD, QUARANTINE = (DATA / x for x in
                                   ["bronze", "silver", "gold", "quarantine"])
OUT = BASE / "outputs"
XLSX = BASE / "online_retail_II.xlsx"
DB = DATA / "warehouse.db"
WM = DATA / "watermark.json"
API = "https://api.frankfurter.dev/v1"
CHUNKS = [("2009-12-01", "2010-12-31"), ("2011-01-01", "2011-12-09")]

for folder in (BRONZE, SILVER, GOLD, QUARANTINE, OUT):
    folder.mkdir(parents=True, exist_ok=True)


RUN_LOG = OUT / "run_log.csv"


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


class task:
    """Record status + duration of a pipeline step in outputs/run_log.csv."""

    def __init__(self, name: str):
        self.name = name

    def __enter__(self):
        self.t0 = time.time()
        return self

    def __exit__(self, exc_type, exc, tb):
        status = "ok" if exc_type is None else "failed"
        dur = round(time.time() - self.t0, 2)
        new = not RUN_LOG.exists()
        with RUN_LOG.open("a", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            if new:
                w.writerow(["timestamp", "task", "status", "duration_s"])
            w.writerow([time.strftime("%Y-%m-%d %H:%M:%S"), self.name, status, dur])
        log(f"task {self.name}: {status} ({dur}s)")
        return False


# ---------------------------------------------------------------- 1) EXTRACT
def extract(full: bool):
    shutil.copy2(XLSX, BRONZE / "online_retail_II.xlsx")
    sheets = pd.read_excel(XLSX, sheet_name=None)
    df = pd.concat(sheets.values(), ignore_index=True)
    for col in ["Invoice", "StockCode", "Description", "Country"]:
        df[col] = df[col].astype("string")
    # Excel can store numeric stock codes as floats -> "85123.0" would not join to "85123".
    # Normalize first (strip + upper); otherwise " 85123.0 " or "85123a" would bypass both rules.
    df["StockCode"] = (df["StockCode"].astype("string").str.strip().str.upper()
                       .str.replace(r"\.0$", "", regex=True))
    source_rows = len(df)
    max_date = pd.to_datetime(df["InvoiceDate"], errors="coerce").max()

    wm = None
    if not full and WM.exists():
        wm = json.loads(WM.read_text(encoding="utf-8")).get("InvoiceDate")
    if wm:
        before = len(df)
        # Strictly newer than the watermark so a no-op run really keeps 0 rows.
        # Set INCREMENTAL_LOOKBACK_DAYS > 0 only when late-arriving rows are expected.
        lookback = int(os.environ.get("INCREMENTAL_LOOKBACK_DAYS", "0"))
        # keep the time-of-day so an up-to-date source really keeps 0 rows
        cutoff = pd.to_datetime(wm) - pd.Timedelta(days=lookback)
        df = df[pd.to_datetime(df["InvoiceDate"], errors="coerce") > cutoff].copy()
        log(f"Incremental: kept {len(df)}/{before} new rows (watermark={wm})")
    else:
        log(f"Full load: {source_rows} rows")
    if full:
        df.to_parquet(BRONZE / "retail.parquet", index=False)
    elif not df.empty:
        # keep the full bronze file intact; store the incremental batch separately
        stamp = time.strftime("%Y%m%dT%H%M%S")
        df.to_parquet(BRONZE / f"retail_batch_{stamp}.parquet", index=False)
        log(f"Bronze batch saved: bronze/retail_batch_{stamp}.parquet ({len(df)} rows)")

    # Second source: Frankfurter API (JSON). Keep raw responses in bronze.
    rates: dict = {}
    ok = True
    for start, end in CHUNKS:
        try:
            # start a few days early so a weekend/holiday start still yields the previous business day
            r = requests.get(f"{API}/{(pd.to_datetime(start) - pd.Timedelta(days=7)).date()}..{end}",
                             params={"base": "GBP", "symbols": "EUR,USD"}, timeout=30)
            r.raise_for_status()
            payload = r.json()
            (BRONZE / f"fx_{start}_{end}.json").write_text(
                json.dumps(payload, indent=2), encoding="utf-8")
            rates.update(payload.get("rates", {}))
        except Exception as exc:                       # offline -> use saved bronze files
            log(f"API not reachable ({exc}); using saved JSON in bronze")
            ok = False
            break
    if not ok:
        for path in sorted(BRONZE.glob("fx_*.json")):
            rates.update(json.loads(path.read_text(encoding="utf-8")).get("rates", {}))
    fx = pd.DataFrame([
        {"rate_date": d, "rate_EUR": v.get("EUR"), "rate_USD": v.get("USD")}
        for d, v in sorted(rates.items())
    ])
    fx.to_parquet(BRONZE / "fx.parquet", index=False)
    log(f"Bronze ready: {len(df)} retail rows + {len(fx)} FX days")
    return df, fx, source_rows, max_date


# ------------------------------------------------- 2) CLEAN + QUALITY RULES
_fx_end_date = None


def clean(df: pd.DataFrame, fx: pd.DataFrame, full: bool = False):
    if df.empty:
        return df, fx, {}
    df = df.rename(columns={"Customer ID": "CustomerID", "Price": "UnitPrice"})
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"], errors="coerce")
    df["Quantity"] = pd.to_numeric(df["Quantity"], errors="coerce")
    df["UnitPrice"] = pd.to_numeric(df["UnitPrice"], errors="coerce")
    df["CustomerID"] = pd.to_numeric(df["CustomerID"], errors="coerce").astype("Int64")
    df["Description"] = df["Description"].astype("string").str.strip().str.upper().fillna("UNKNOWN")
    df["Country"] = df["Country"].astype("string").str.strip().fillna("UNKNOWN")
    df["IsCancellation"] = df["Invoice"].astype("string").str.startswith("C", na=False)
    # cancellations carry negative Quantity -> keep the signed amount so net revenue is correct
    df["Revenue"] = df["Quantity"] * df["UnitPrice"]
    before = len(df)
    df = df.drop_duplicates().reset_index(drop=True)
    log(f"Duplicates removed: {before - len(df)}")

    rules = {
        "invoice_not_null": df["Invoice"].isna() | (df["Invoice"].astype("string").str.strip() == ""),
        "stockcode_not_null": df["StockCode"].isna() | (df["StockCode"].astype("string").str.strip() == ""),
        "invoice_date_valid": df["InvoiceDate"].isna(),
        "quantity_not_zero": df["Quantity"].isna() | (df["Quantity"] == 0),
        "unit_price_non_negative": df["UnitPrice"].isna() | (df["UnitPrice"] < 0),
        "country_not_null": df["Country"].isna() | (df["Country"] == "UNKNOWN"),
        "customer_id_present": df["CustomerID"].isna(),     # soft rule: reported, not blocking
    }
    hard = ["invoice_not_null", "stockcode_not_null", "invoice_date_valid",
            "quantity_not_zero", "unit_price_non_negative", "country_not_null"]
    reason = pd.Series("", index=df.index)
    for name, mask in rules.items():
        reason = reason.mask(mask & (reason == ""), name)
    failed = sum(bool(mask.any()) for mask in rules.values())
    blocked = df[reason.isin(hard)].copy()
    if not blocked.empty:
        blocked["quarantine_reason"] = reason[reason.isin(hard)]
        # never append blindly: full refresh replaces, incremental merges without duplicating rows
        qpath = QUARANTINE / "bad_rows.csv"
        if not full and qpath.exists():
            old = pd.read_csv(qpath, dtype=str)
            new = blocked.astype(str)
            blocked = (pd.concat([old, new], ignore_index=True)
                       .drop_duplicates(ignore_index=True))
        blocked.to_csv(qpath, index=False)
    clean_df = df[~reason.isin(hard)].copy()
    if full:
        clean_df.to_parquet(SILVER / "retail_clean.parquet", index=False)
    elif not clean_df.empty:
        stamp = time.strftime("%Y%m%dT%H%M%S")
        clean_df.to_parquet(SILVER / f"retail_clean_delta_{stamp}.parquet", index=False)
        log(f"Silver delta saved: silver/retail_clean_delta_{stamp}.parquet ({len(clean_df)} rows)")

    global _fx_end_date
    _max_dt = pd.to_datetime(df["InvoiceDate"], errors="coerce").max()
    if pd.notna(_max_dt):
        _fx_end_date = _max_dt.date()
    fx = fx.copy()
    fx["rate_date"] = pd.to_datetime(fx["rate_date"], errors="coerce").dt.date
    for col in ["rate_EUR", "rate_USD"]:
        fx[col] = pd.to_numeric(fx[col], errors="coerce")
    fx = fx.dropna(subset=["rate_date"]).drop_duplicates("rate_date").sort_values("rate_date")
    # weekends/holidays have no quote -> build a full calendar and carry the last known rate forward
    if not fx.empty:
        end = max(fx["rate_date"].max(), _fx_end_date or fx["rate_date"].max())
        full = pd.date_range(fx["rate_date"].min(), end, freq="D").date
        fx = (fx.set_index("rate_date").reindex(full)
                .rename_axis("rate_date").reset_index())
        fx[["rate_EUR", "rate_USD"]] = fx[["rate_EUR", "rate_USD"]].ffill()
    fx.to_parquet(SILVER / "fx_clean.parquet", index=False)

    counts = {name: int(mask.sum()) for name, mask in rules.items()}
    counts["total_after_dedup"] = len(df)
    counts["fx_days"] = len(fx)
    counts["clean_rows"] = len(clean_df)
    counts["quarantined"] = len(blocked)
    log(f"Quality: {len(clean_df)} clean / {len(blocked)} quarantined / {failed} rules had failures")
    return clean_df, fx, counts


# ---------------------------------------------------------- 3) LOAD (star)
def load(clean_df: pd.DataFrame, fx: pd.DataFrame, full: bool = False):
    con = sqlite3.connect(DB)
    con.executescript("""
    CREATE TABLE IF NOT EXISTS dim_date(date_key INTEGER PRIMARY KEY, full_date TEXT,
        year INTEGER, month INTEGER, month_name TEXT);
    CREATE TABLE IF NOT EXISTS dim_product(product_key INTEGER PRIMARY KEY AUTOINCREMENT,
        stock_code TEXT UNIQUE, description TEXT);
    CREATE TABLE IF NOT EXISTS dim_customer(customer_key INTEGER PRIMARY KEY AUTOINCREMENT,
        customer_id INTEGER UNIQUE, country TEXT);
    CREATE TABLE IF NOT EXISTS dim_country(country_key INTEGER PRIMARY KEY AUTOINCREMENT,
        country_name TEXT UNIQUE);
    CREATE TABLE IF NOT EXISTS fx_rates(rate_date TEXT PRIMARY KEY, rate_eur REAL, rate_usd REAL);
    CREATE TABLE IF NOT EXISTS fact_sales(invoice_no TEXT, invoice_line_no INTEGER,
        date_key INTEGER, product_key INTEGER, customer_key INTEGER, country_key INTEGER,
        quantity REAL, unit_price REAL, total_amount_gbp REAL, total_amount_eur REAL,
        total_amount_usd REAL, is_cancellation INTEGER, invoice_datetime TEXT);
    """)

    con.execute("CREATE INDEX IF NOT EXISTS idx_fact_invoice ON fact_sales(invoice_no)")
    if full:
        # one DELETE instead of N lookups; also drops rows from dates that no longer exist in the source
        con.execute("DELETE FROM fact_sales")
    if not clean_df.empty:
        dates = pd.to_datetime(clean_df["InvoiceDate"]).dt.normalize().dropna().drop_duplicates()
        dim_date = pd.DataFrame({"full_date": dates.dt.date.astype(str)})
        dim_date["date_key"] = dim_date["full_date"].str.replace("-", "").astype(int)
        dim_date["year"] = pd.to_datetime(dim_date["full_date"]).dt.year
        dim_date["month"] = pd.to_datetime(dim_date["full_date"]).dt.month
        dim_date["month_name"] = pd.to_datetime(dim_date["full_date"]).dt.month_name()
        con.executemany(
            "INSERT OR IGNORE INTO dim_date(date_key, full_date, year, month, month_name) VALUES (?,?,?,?,?)",
            [(r.date_key, r.full_date, int(r.year), int(r.month), r.month_name)
             for r in dim_date.itertuples(index=False)])

        # one row per stock code: the most frequent description (ties -> first seen)
        prod = (clean_df.dropna(subset=["Description"])
                .groupby(["StockCode", "Description"], as_index=False).size()
                .sort_values(["StockCode", "size"], ascending=[True, False])
                .drop_duplicates("StockCode", keep="first")
                .drop(columns="size"))
        con.executemany("INSERT OR IGNORE INTO dim_product(stock_code,description) VALUES (?,?)",
                        prod.itertuples(index=False, name=None))
        cust = (clean_df[["CustomerID", "Country"]].dropna(subset=["CustomerID"])
                .drop_duplicates("CustomerID"))
        con.executemany("INSERT OR IGNORE INTO dim_customer(customer_id,country) VALUES (?,?)",
                        [(int(r.CustomerID), r.Country) for r in cust.itertuples()])
        country = clean_df["Country"].dropna().drop_duplicates()
        con.executemany("INSERT OR IGNORE INTO dim_country(country_name) VALUES (?)",
                        [(c,) for c in country])
        if not fx.empty:
            con.executemany("INSERT OR REPLACE INTO fx_rates VALUES (?,?,?)",
                            [(str(r.rate_date), r.rate_EUR, r.rate_USD) for r in fx.itertuples()])

        date_map = pd.read_sql_query("SELECT date_key, full_date FROM dim_date", con)
        prod_map = pd.read_sql_query("SELECT product_key, stock_code FROM dim_product", con)
        cust_map = pd.read_sql_query("SELECT customer_key, customer_id FROM dim_customer", con)
        country_map = pd.read_sql_query("SELECT country_key, country_name FROM dim_country", con)
        fx_map = pd.read_sql_query("SELECT rate_date, rate_eur, rate_usd FROM fx_rates", con)

        f = clean_df.copy()
        f["full_date"] = pd.to_datetime(f["InvoiceDate"]).dt.date.astype(str)
        f = f.merge(date_map, on="full_date", how="left")
        f = f.merge(prod_map, left_on="StockCode", right_on="stock_code", how="left")
        f["CustomerID_int"] = pd.to_numeric(f["CustomerID"], errors="coerce")
        f = f.merge(cust_map, left_on="CustomerID_int", right_on="customer_id", how="left")
        f = f.merge(country_map, left_on="Country", right_on="country_name", how="left")
        f = f.merge(fx_map, left_on="full_date", right_on="rate_date", how="left")

        f["invoice_no_reset"] = f["Invoice"].astype("string")
        fact = pd.DataFrame({
            "invoice_no": f["Invoice"].astype("string"),
            # line number within the invoice (1..n), not a global 1..N batch counter
            "invoice_line_no": f.groupby("invoice_no_reset").cumcount().add(1),
            "date_key": f["date_key"].astype("Int64"),
            "product_key": f["product_key"].astype("Int64"),
            "customer_key": f["customer_key"].astype("Int64"),
            "country_key": f["country_key"].astype("Int64"),
            "quantity": f["Quantity"],
            "unit_price": f["UnitPrice"],
            "total_amount_gbp": f["Revenue"],
            "total_amount_eur": f["Revenue"] * f["rate_eur"],
            "total_amount_usd": f["Revenue"] * f["rate_usd"],
            "is_cancellation": f["IsCancellation"].astype(int),
            "invoice_datetime": f["InvoiceDate"].astype(str),
        })
        # Idempotent per invoice instead of per date: a partial-day incremental batch must not
        # wipe the other invoices already stored for that date.
        invs = 0
        if not full:
            keys = sorted(set(fact["invoice_no"].dropna().astype(str)))
            con.executemany("DELETE FROM fact_sales WHERE invoice_no=?", [(k,) for k in keys])
            invs = len(keys)
        fact.to_sql("fact_sales", con, if_exists="append", index=False, chunksize=10000)
        log(f"Loaded {len(fact)} fact rows"
            + (f" ({invs} invoices reloaded, idempotent)" if invs else " (table cleared once, full refresh)"))

        if full:
            fact.to_csv(GOLD / "fact_sales.csv", index=False)
            for name in ["dim_date", "dim_product", "dim_customer", "dim_country", "fx_rates"]:
                pd.read_sql_query(f"SELECT * FROM {name}", con).to_csv(GOLD / f"{name}.csv", index=False)
        else:
            # incremental: do NOT truncate the complete lake files; keep the batch as a dated delta
            stamp = time.strftime("%Y%m%dT%H%M%S")
            fact.to_csv(GOLD / f"fact_sales_delta_{stamp}.csv", index=False)
            log(f"Incremental delta written to gold/fact_sales_delta_{stamp}.csv (full fact_sales.csv untouched)")

    counts = {}
    for table in ["dim_date", "dim_product", "dim_customer", "dim_country", "fx_rates", "fact_sales"]:
        counts[table] = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    con.close()
    log("Warehouse counts: " + ", ".join(f"{k}={v}" for k, v in counts.items()))
    return counts


# ------------------------------------------------------ 4) SQL + CHARTS
def analytics():
    con = sqlite3.connect(DB)
    text = (BASE / "queries.sql").read_text(encoding="utf-8")
    parts = re.split(r"^--\s*(\w+)\s*$", text, flags=re.M)
    results = {}
    for i in range(1, len(parts), 2):
        name, sql = parts[i], parts[i + 1].strip()
        df = pd.read_sql_query(sql, con)
        df.to_csv(OUT / f"{name}.csv", index=False)
        results[name] = df
        log(f"{name}: {len(df)} rows")

    # q2 must exclude non-product stock codes inside queries.sql, BEFORE LIMIT.
    # Filtering after SQL would silently return fewer than LIMIT rows.
    NON_PRODUCT = {"MANUAL", "POST", "DOT", "M", "D", "C2", "PADS", "BANK CHARGES",
                   "AMAZONFEE", "ADJUST", "ADJUST2", "CRUK", "S"}
    if "q2_top_products" in results:
        q2 = results["q2_top_products"]
        code_col = next((c for c in q2.columns if c.lower() in ("stock_code", "stockcode")), None)
        if code_col and q2[code_col].astype(str).str.upper().str.strip().isin(NON_PRODUCT).any():
            log("WARNING: q2_top_products still contains non-product codes; "
                "add WHERE NOT IN (...) before LIMIT in queries.sql")

    q1 = results["q1_monthly_revenue"]
    q1["period"] = q1["year"].astype(str) + "-" + q1["month"].astype(str).str.zfill(2)
    plt.figure(figsize=(11, 4))
    plt.plot(q1["period"], q1["revenue_gbp"], marker="o", label="GBP")
    if "revenue_eur" in q1.columns:
        plt.plot(q1["period"], q1["revenue_eur"], marker="o", label="EUR")
    plt.plot(q1["period"], q1["revenue_usd"], marker="o", label="USD")
    plt.xticks(rotation=45, ha="right"); plt.legend(); plt.title("Monthly revenue")
    plt.tight_layout(); plt.savefig(OUT / "monthly_revenue.png", dpi=120); plt.close()

    q5 = results["q5_cancellation_trend"]
    q5["period"] = q5["year"].astype(str) + "-" + q5["month"].astype(str).str.zfill(2)
    plt.figure(figsize=(11, 3.5))
    plt.plot(q5["period"], q5["cancellation_rate_pct"], marker="o", color="tomato")
    plt.xticks(rotation=45, ha="right"); plt.title("Cancellation rate by month")
    plt.tight_layout(); plt.savefig(OUT / "cancellation_trend.png", dpi=120); plt.close()
    con.close()
    return results


# ------------------------------------------------------------- 5) REPORT
def write_report(counts, q, wm, full, quality=None):
    q4 = q["q4_cancellation_rate"].iloc[0]
    q3 = q["q3_top_countries"].iloc[0]
    q2 = q["q2_top_products"].iloc[0]
    text = f"""# تقرير المشروع (Keroles Shohdy)

## 1) إيه عملنا؟
خدنا بيانات مبيعات من ملف Excel وأسعار صرف من API، ونظّفناهم، وحطّيناهم في مستودع SQLite على شكل Star Schema، وجاوبنا ٥ أسئلة بـ SQL.

## 2) المصادر
- UCI Online Retail II (Excel، ١٬٠٦٧٬٣٧١ صف).
- Frankfurter API (JSON، أسعار GBP إلى EUR/USD).

## 3) الطبقات
- bronze: نسخة خام من الملف + ردود الـ API + Parquet (+ batch ملفات بتاريخ في الـ incremental).
- silver: بيانات نظيفة Parquet (+ delta بتاريخ في الـ incremental) + ملف bad_rows.csv للصفوف المستبعدة.
- gold: جداول CSV جاهزة (fact + dimensions).

## 4) الجودة
٧ قواعد: ٦ قواعد مانعة (رقم فاتورة، كود صنف، تاريخ، كمية، سعر، دولة) + قاعدة تنبيهية للعميل.
الصفوف الغلط موجودة في `data/quarantine/bad_rows.csv` ومعها سبب الاستبعاد.

## 5) الأرقام من آخر تشغيل ({'full refresh' if full else 'incremental'})
- صفوف المصدر: {quality.get('source_rows', 'n/a') if quality else 'n/a'}
- صفوف بعد إزالة التكرار: {quality.get('total_after_dedup', 'n/a') if quality else 'n/a'}
- صفوف نظيفة: {quality.get('clean_rows', 'n/a') if quality else 'n/a'} | مستبعدة: {quality.get('quarantined', 'n/a') if quality else 'n/a'}
- الصفوف في المستودع: {counts['fact_sales']:,}
- dim_date: {counts['dim_date']:,} | dim_product: {counts['dim_product']:,} | dim_customer: {counts['dim_customer']:,} | dim_country: {counts['dim_country']:,} | fx_rates: {counts['fx_rates']:,}
- نسبة الإلغاء: {q4['cancellation_rate_pct']}% ({int(q4['cancelled_invoices']):,} من {int(q4['total_invoices']):,})
- أعلى دولة: {q3['country_name']} بـ {q3['revenue_gbp']:,.2f} GBP
- أعلى منتج: {q2['description']} بـ {q2['revenue_gbp']:,.2f} GBP
- آخر watermark: {wm}

## 6) الإثبات
- `python pipeline.py --full-refresh` مرتين: عدد fact_sales ثابت (idempotent)، والـ full refresh بيمسح الجدول مرة واحدة
  (`DELETE FROM fact_sales`) بدل مسح كل فاتورة، وفيه index على `invoice_no` لعملية الـ incremental.
- `python pipeline.py` من غير flag والملف من غير تغيير: يطبع `Incremental: kept 0` وعدد fact_sales ثابت.
- `--full-refresh` بيكتب ملفات gold الكاملة؛ الـ incremental بيكتب ملف delta بتاريخ (`gold/fact_sales_delta_*.csv`)
  وما بيمسحش الملف الكامل.
- `data/quarantine/bad_rows.csv` مش بيتكرر: الـ full refresh يستبدله، والـ incremental يدمج بدون تكرار.
- الـ FX weekends/holidays بتتعمل لها forward-fill حتى آخر تاريخ فواتير، فمفيش صفوف بأسعار NULL.
- سجل تشغيل لكل خطوة في `outputs/run_log.csv` (task, status, duration_s).
- q2_top_products يستبعد أكواد غير المنتجات (MANUAL/POST/DOT/ADJUST/CRUK/S ...) جوه `queries.sql` قبل `LIMIT`،
  فالنتيجة ١٠ صفوف كاملة مش أقل.
- bronze و silver: الـ `--full-refresh` بيكتب `retail.parquet` و`retail_clean.parquet`، والـ incremental
  بيكتب batch/delta بتاريخ وما بيمسحش الملفات الكاملة (ولو مفيش صفوف جديدة مش بيكتب حاجة).

## 7) الصور
`outputs/monthly_revenue.png` و `outputs/cancellation_trend.png`.
"""
    (BASE / "report.md").write_text(text, encoding="utf-8")


# ------------------------------------------------------------------- MAIN
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--full-refresh", action="store_true", help="reload all rows")
    args = parser.parse_args()

    t0 = time.time()
    with task("extract"):
        df, fx, source_rows, max_date = extract(args.full_refresh)
    if df.empty:
        log("No new rows. Warehouse unchanged. (This proves the incremental load works.)")
        if not DB.exists():
            log("Run with --full-refresh once first.")
            return
    with task("clean"):
        clean_df, fx, quality = clean(df, fx, full=args.full_refresh)
    quality["source_rows"] = source_rows
    log(f"Source rows: {source_rows} | quality: " + ", ".join(f"{k}={v}" for k, v in (quality or {}).items()))
    with task("load"):
        counts = load(clean_df, fx, full=args.full_refresh)
    with task("analytics"):
        q = analytics()
    wm = None if pd.isna(max_date) else max_date.isoformat()
    if wm:
        WM.write_text(json.dumps({"InvoiceDate": wm}, indent=2), encoding="utf-8")
    with task("report"):
        write_report(counts, q, wm, args.full_refresh, quality)
    log(f"Done in {time.time() - t0:.1f}s. Files: data/, outputs/, report.md")


if __name__ == "__main__":
    main()

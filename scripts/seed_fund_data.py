#!/usr/bin/env python3
"""Mackenzie 基金净值种子库：free/fund-data JSON <-> SQLite。

背景：GitHub Actions 仓库里没有 mackenzie_nav.sqlite3（gitignore），而
07 Mackenzie/净值数据库/download_futurepath.py 要求本地库先存在
（否则 ValueError: Initialize local NAV database first）。本模块让
free/fund-data/*.json 成为可携带的种子：

- seed_database(): 从 fund-data JSON（index.json + 每只 MFC*.json 的 bars）
  建临时 SQLite，表结构与本地全量库一致（funds/import_runs/daily_nav/
  daily_yield/nav_snapshots），下载脚本可直接在其上 INSERT OR REPLACE
  全量官方历史并做 readback 校验。
- merge_database_into_fund_data(): 把 SQLite daily_nav 合并回 fund-data
  JSON 并同步 index.json（去重、排序、complete=true）。已有文件续写；
  index 里有而文件缺失的用 index 元数据 + 库中净值补建；库里新出现的
  净值系列用 funds 表元数据新建。货币基金只有 daily_yield（7 日年化
  收益率）、没有 daily_nav，绝不生成净值文件。

只用标准库。净值一律来自输入 JSON / SQLite，不生成、不填充。
"""
import argparse
import json
import math
import os
import sqlite3
import sys
import time
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "Mackenzie 官方每日净值"
NOTES = "单位净值，非分红再投资总回报；每日盘后自动更新。不填造成立前与非交易日净值。"
FUNDS_NOTE = (
    "Official daily unit NAV; not reinvested total return. "
    "No synthetic pre-inception or non-trading-day records."
)
# 与本地全量库 db/mackenzie_nav.sqlite3 完全一致的表结构；
# download_futurepath.store_fund 对 daily_nav/daily_yield/nav_snapshots
# 用位置参数 INSERT，列序不可改。
SCHEMA = (
    "CREATE TABLE IF NOT EXISTS funds(fund_code TEXT PRIMARY KEY,name TEXT,"
    "series TEXT,currency TEXT,source_url TEXT,stated_inception_date TEXT,notes TEXT)",
    "CREATE TABLE IF NOT EXISTS import_runs(id INTEGER PRIMARY KEY,fetched_at_utc TEXT,"
    "requested_start TEXT,requested_end TEXT,source_url TEXT,raw_file TEXT,sha256 TEXT,"
    "row_count INTEGER,first_date TEXT,last_date TEXT)",
    "CREATE TABLE IF NOT EXISTS daily_nav(fund_code TEXT NOT NULL REFERENCES funds(fund_code),"
    "nav_date TEXT NOT NULL,currency TEXT NOT NULL,nav TEXT NOT NULL,"
    "nav_scaled_10000 INTEGER NOT NULL,daily_change REAL,daily_change_fraction REAL,"
    "import_run_id INTEGER REFERENCES import_runs(id),"
    "PRIMARY KEY(fund_code,nav_date,currency))",
    "CREATE TABLE IF NOT EXISTS daily_yield (fund_code TEXT NOT NULL REFERENCES funds(fund_code),"
    " yield_date TEXT NOT NULL, currency TEXT NOT NULL, yield_fraction TEXT NOT NULL,"
    " yield_change_fraction REAL, import_run_id INTEGER REFERENCES import_runs(id),"
    " PRIMARY KEY(fund_code,yield_date,currency))",
    "CREATE TABLE IF NOT EXISTS nav_snapshots (fund_code TEXT NOT NULL REFERENCES funds(fund_code),"
    " nav_date TEXT NOT NULL, currency TEXT NOT NULL, nav TEXT NOT NULL,"
    " source_url TEXT NOT NULL, fetched_at_utc TEXT NOT NULL,"
    " PRIMARY KEY(fund_code,nav_date,currency))",
)
INDEX_FIELDS = (
    "symbol", "name", "fund_name", "series", "currency", "exchange",
    "asset_type", "source", "timezone", "source_url",
    "first_date", "last_date", "count",
)


def _read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _write_json(path, doc):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    tmp.replace(path)


def load_index(fund_dir):
    path = Path(fund_dir) / "index.json"
    if not path.is_file():
        return []
    index = _read_json(path)
    if not isinstance(index, list):
        raise ValueError("fund-data/index.json 不是数组")
    return index


def validate_bars(bars, symbol):
    """校验并规范化 bars：日期合法、close 为正有限数、按日期去重排序。"""
    by_date = {}
    for bar in bars or []:
        day = bar.get("time")
        if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
            raise ValueError(f"{symbol} 净值日期无效: {day!r}")
        close = float(bar.get("close"))
        if not math.isfinite(close) or close <= 0:
            raise ValueError(f"{symbol} {day} 净值不是有效正数: {bar.get('close')!r}")
        if day in by_date and by_date[day] != close:
            raise ValueError(f"{symbol} {day} 重复日期净值冲突")
        by_date[day] = close
    return [
        {"time": day, "close": by_date[day], "complete": True}
        for day in sorted(by_date)
    ]


def nav_text(close):
    """JSON float -> 官方净值文本（如 10.0 -> '10'，18.4452 -> '18.4452'）。"""
    try:
        value = Decimal(str(close))
    except InvalidOperation as exc:
        raise ValueError(f"净值无法解析: {close!r}") from exc
    scaled = value * 10000
    if scaled != scaled.to_integral_value():
        raise ValueError(f"净值精度超出官方 4 位小数: {close!r}")
    return format(value.normalize(), "f"), int(scaled)


def collect_fund_docs(fund_dir):
    """index 条目与 MFC*.json 文件取并集，返回 ({symbol: doc}, index, errors)。"""
    fund_dir = Path(fund_dir)
    index = load_index(fund_dir)
    docs, errors = {}, []
    symbols = [row["symbol"] for row in index if row.get("symbol")]
    symbols += sorted(
        p.stem for p in fund_dir.glob("MFC*.json") if p.stem not in symbols
    )
    for symbol in symbols:
        path = fund_dir / f"{symbol}.json"
        if not path.is_file():
            continue  # index 有、文件缺：合并时可由库补建，种子时跳过并记录
        try:
            doc = _read_json(path)
            if doc.get("symbol") not in (None, symbol):
                raise ValueError(f"文件 symbol={doc.get('symbol')} 与文件名不一致")
            doc["symbol"] = symbol
            docs[symbol] = doc
        except Exception as exc:  # noqa: BLE001 - 单只损坏不拖垮整轮
            errors.append(f"{symbol}.json 读取失败: {exc}")
    return docs, index, errors


def ensure_schema(con):
    for statement in SCHEMA:
        con.execute(statement)


def database_status(db_path):
    """返回 (usable, reason, nav_rows)。usable = 下载脚本可直接在其上跑。"""
    db_path = Path(db_path)
    if not db_path.is_file():
        return False, "数据库文件不存在", 0
    try:
        con = sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10)
        try:
            tables = {
                r[0] for r in con.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            missing = {"funds", "import_runs", "daily_nav"} - tables
            if missing:
                return False, f"缺少表 {sorted(missing)}", 0
            rows = con.execute("SELECT COUNT(*) FROM daily_nav").fetchone()[0]
        finally:
            con.close()
    except sqlite3.Error as exc:
        return False, f"数据库不可读: {exc}", 0
    if not rows:
        return False, "daily_nav 为空", 0
    return True, "ok", rows


def seed_database(fund_dir, db_path, overwrite=False):
    """从 fund-data JSON 建种子 SQLite（先写临时文件再原子替换）。"""
    fund_dir, db_path = Path(fund_dir), Path(db_path)
    if db_path.exists() and not overwrite:
        raise FileExistsError(f"种子库目标已存在: {db_path}")
    docs, index, errors = collect_fund_docs(fund_dir)
    index_by_symbol = {row["symbol"]: row for row in index if row.get("symbol")}
    missing_files = [s for s in index_by_symbol if s not in docs]
    if missing_files:
        errors.append(f"index 中 {len(missing_files)} 只缺文件、未灌入种子: {missing_files}")
    if not docs:
        raise ValueError(f"{fund_dir} 没有可用的 MFC*.json 种子文件")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = db_path.with_name(db_path.name + ".seed-tmp")
    tmp.unlink(missing_ok=True)
    seeded_funds = seeded_bars = 0
    try:
        con = sqlite3.connect(tmp, timeout=30)
        try:
            con.execute("PRAGMA foreign_keys=ON")
            ensure_schema(con)
            with con:
                for symbol in sorted(docs):
                    doc = docs[symbol]
                    meta = {**index_by_symbol.get(symbol, {}), **doc}
                    currency = meta.get("currency")
                    if currency not in ("CAD", "USD"):
                        errors.append(f"{symbol} currency 无效 ({currency!r})，跳过种子")
                        continue
                    try:
                        bars = validate_bars(doc.get("bars"), symbol)
                        rows = []
                        for bar in bars:
                            text, scaled = nav_text(bar["close"])
                            rows.append((symbol, bar["time"], currency, text, scaled,
                                         None, None, None))
                    except Exception as exc:  # noqa: BLE001
                        errors.append(f"{symbol} 种子灌入失败: {exc}")
                        continue
                    if not rows:
                        errors.append(f"{symbol} bars 为空，跳过种子")
                        continue
                    con.execute(
                        "INSERT INTO funds(fund_code,name,series,currency,source_url,"
                        "stated_inception_date,notes) VALUES (?,?,?,?,?,NULL,?)",
                        (symbol, meta.get("fund_name") or meta.get("name"),
                         meta.get("series"), currency, meta.get("source_url"),
                         FUNDS_NOTE),
                    )
                    con.executemany("INSERT INTO daily_nav VALUES (?,?,?,?,?,?,?,?)", rows)
                    seeded_funds += 1
                    seeded_bars += len(rows)
            integrity = con.execute("PRAGMA integrity_check").fetchone()[0]
            if integrity != "ok":
                raise ValueError(f"种子库 integrity_check={integrity}")
        finally:
            con.close()
        if not seeded_funds:
            raise ValueError("种子灌入 0 只基金")
        os.replace(tmp, db_path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return {
        "seededFunds": seeded_funds,
        "seededBars": seeded_bars,
        "errors": errors,
    }


def _new_doc(symbol, index_row, fund_row):
    """文件缺失时建 doc：优先 index 元数据，其次 funds 表（口径同 funds.py catalog）。"""
    if index_row:
        doc = {field: index_row.get(field) for field in INDEX_FIELDS}
    else:
        name = fund_row["name"] or symbol
        title = name + (" · 全球核心基金" if symbol in ("MFC13654", "MFC13657") else "")
        doc = {
            "symbol": symbol,
            "name": title,
            "fund_name": name,
            "series": fund_row["series"],
            "currency": fund_row["currency"],
            "exchange": f"Mackenzie · {fund_row['series']} 系列",
            "asset_type": "fund",
            "source": SOURCE,
            "timezone": "America/Toronto",
            "source_url": fund_row["source_url"],
            "first_date": None,
            "last_date": None,
            "count": 0,
        }
    doc.update(
        bars=[], status="cached", error=None, notes=NOTES, fetched_at=None,
        history_scope="max", history_mode="local", history_bars=0,
        source_latest_date=None, excluded_dates=[], quality="complete", weekStart=1,
    )
    return doc


def merge_database_into_fund_data(db_path, fund_dir, fetched_at=None):
    """SQLite daily_nav -> fund-data JSON + index。无变化的文件不重写。"""
    db_path, fund_dir = Path(db_path), Path(fund_dir)
    fund_dir.mkdir(parents=True, exist_ok=True)
    if fetched_at is None:
        fetched_at = db_path.stat().st_mtime if db_path.is_file() else time.time()
    docs, index, errors = collect_fund_docs(fund_dir)
    index_by_symbol = {row["symbol"]: row for row in index if row.get("symbol")}
    result = {"updated": [], "created": [], "unchanged": 0,
              "missingInDb": [], "errors": list(errors)}
    con = sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        funds = {r["fund_code"]: dict(r) for r in con.execute("SELECT * FROM funds")}
        codes = [r[0] for r in con.execute(
            "SELECT DISTINCT fund_code FROM daily_nav ORDER BY fund_code")]
        for code in codes:
            try:
                doc = docs.get(code)
                created = doc is None
                if created:
                    doc = _new_doc(code, index_by_symbol.get(code), funds.get(code, {}))
                currency = doc.get("currency")
                currencies = [r[0] for r in con.execute(
                    "SELECT DISTINCT currency FROM daily_nav WHERE fund_code=?", (code,))]
                if currency not in currencies:
                    if len(currencies) == 1:
                        currency = doc["currency"] = currencies[0]
                    else:
                        raise ValueError(f"currency 不匹配 doc={currency} db={currencies}")
                rows = con.execute(
                    "SELECT nav_date, nav FROM daily_nav "
                    "WHERE fund_code=? AND currency=? ORDER BY nav_date",
                    (code, currency),
                ).fetchall()
                if not rows:
                    continue
                bars = {b["time"]: b["close"] for b in validate_bars(doc.get("bars"), code)}
                added = revised = 0
                for day, nav in rows:
                    value = float(nav)
                    if day not in bars:
                        added += 1
                    elif bars[day] != value:
                        revised += 1
                    bars[day] = value  # 库中官方值覆盖同日旧值（官方修订）
                merged = validate_bars(
                    [{"time": d, "close": bars[d]} for d in bars], code)
                new_doc = dict(doc)
                new_doc.update(
                    bars=merged,
                    count=len(merged),
                    history_bars=len(merged),
                    first_date=merged[0]["time"],
                    last_date=merged[-1]["time"],
                    source_latest_date=merged[-1]["time"],
                    source=SOURCE,
                    notes=NOTES,
                    error=None,
                )
                entry = {field: new_doc.get(field) for field in INDEX_FIELDS}
                old_entry = index_by_symbol.get(code)
                doc_changed = created or any(
                    new_doc.get(k) != doc.get(k)
                    for k in new_doc if k not in ("fetched_at", "status")
                )
                if doc_changed:
                    new_doc["status"] = "updated"
                    new_doc["fetched_at"] = fetched_at
                    _write_json(fund_dir / f"{code}.json", new_doc)
                    result["updated"].append({
                        "symbol": code, "added": added, "revised": revised,
                        "created": created,
                        "lastDate": new_doc["last_date"], "count": new_doc["count"],
                    })
                    if created:
                        result["created"].append(code)
                else:
                    result["unchanged"] += 1
                if old_entry is None:
                    index.append(entry)
                    index_by_symbol[code] = entry
                elif old_entry != entry:
                    old_entry.update(entry)
            except Exception as exc:  # noqa: BLE001 - 单只失败不拖垮整轮
                result["errors"].append(f"{code} 合并失败: {exc}")
        result["missingInDb"] = sorted(
            set(index_by_symbol) - set(codes) - {u["symbol"] for u in result["updated"]}
        )
    finally:
        con.close()
    # index 只在内容变化时重写，避免无净值变化时天天产生 git diff
    index_path = fund_dir / "index.json"
    current = _read_json(index_path) if index_path.is_file() else None
    if current != index:
        _write_json(index_path, index)
    result["totalFunds"] = len(index)
    return result


def check_fund_data(fund_dir):
    """index 与每只文件的一致性检查，返回问题清单（空=通过）。"""
    fund_dir = Path(fund_dir)
    docs, index, errors = collect_fund_docs(fund_dir)
    problems = list(errors)
    for row in index:
        symbol = row.get("symbol")
        doc = docs.get(symbol)
        if doc is None:
            problems.append(f"{symbol} index 有条目但文件缺失/损坏")
            continue
        try:
            bars = validate_bars(doc.get("bars"), symbol)
        except Exception as exc:  # noqa: BLE001
            problems.append(str(exc))
            continue
        expect = {
            "count": len(bars),
            "first_date": bars[0]["time"] if bars else None,
            "last_date": bars[-1]["time"] if bars else None,
        }
        for field, value in expect.items():
            if doc.get(field) != value:
                problems.append(f"{symbol} 文件 {field}={doc.get(field)} 应为 {value}")
            if row.get(field) != value:
                problems.append(f"{symbol} index {field}={row.get(field)} 应为 {value}")
        if doc.get("history_bars") != len(bars):
            problems.append(f"{symbol} history_bars={doc.get('history_bars')} 应为 {len(bars)}")
        if doc.get("source_latest_date") != expect["last_date"]:
            problems.append(f"{symbol} source_latest_date 与 last_date 不一致")
    extra = sorted(set(docs) - {r.get("symbol") for r in index})
    if extra:
        problems.append(f"文件存在但 index 无条目: {extra}")
    return problems


def main(argv=None):
    parser = argparse.ArgumentParser(description="基金净值种子库工具")
    parser.add_argument("--fund-dir", default=str(ROOT / "free" / "fund-data"))
    parser.add_argument("--db", default=str(ROOT / "db" / "mackenzie_nav.sqlite3"),
                        help="本地全量库（--merge-db 时读它）")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--merge-db", action="store_true",
                        help="把 --db 的 daily_nav 合并进 fund-data（种子续写）")
    action.add_argument("--seed-db", metavar="PATH",
                        help="从 fund-data JSON 在 PATH 建种子 SQLite")
    action.add_argument("--check", action="store_true",
                        help="检查 fund-data index 与文件一致性")
    parser.add_argument("--overwrite", action="store_true",
                        help="--seed-db 时覆盖已有文件")
    args = parser.parse_args(argv)
    if args.check:
        problems = check_fund_data(args.fund_dir)
        print(json.dumps({"ok": not problems, "problems": problems},
                         ensure_ascii=False, indent=1))
        return 0 if not problems else 1
    if args.seed_db:
        result = seed_database(args.fund_dir, args.seed_db, overwrite=args.overwrite)
    else:
        result = merge_database_into_fund_data(args.db, args.fund_dir)
    print(json.dumps(result, ensure_ascii=False, indent=1))
    return 0 if not result.get("errors") else 1


if __name__ == "__main__":
    raise SystemExit(main())

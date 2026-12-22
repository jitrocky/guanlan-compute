#!/usr/bin/env python3
"""观澜每日盘后全量计算（GitHub Actions 入口，第一阶段）。

复用完整版模块逻辑：
- screener.universe / screener.summarize（选股扫描汇总指标）
- sector_strength.calculate_strength（行业强弱 5/21/63/126/252 日）
- triple-screen breadth.breadth_rows（市场广度）
- market.normalize（Yahoo 日线校验，拒绝编造/不完整数据）

输出 JSON 到 free/data/（前端后续阶段读取）：
- scan-<pool>.json   每池扫描结果 + 覆盖率 + 失败清单
- sectors.json       US/CA 行业强弱（ETF 代理 + 池内个股排名）
- breadth.json       SP500/TSX60 池代理广度（近 60 日）
- meta.json          本轮运行元信息（时间、池、覆盖率、耗时、错误）
基金净值增量：--funds 时调用 07 Mackenzie/download_futurepath.py 更新
SQLite，再把 daily_nav 合并进 free/fund-data/*.json 并刷新 index.json。
Actions 仓库无预存 NAV 库时，先用 scripts/seed_fund_data.py 从
free/fund-data JSON 种子初始化临时 SQLite 再下载合并；下载部分失败
不拖垮整轮，已成功与种子数据照样写回，失败如实记入 meta.funds。

数据源为 Yahoo 非官方接口：并发上限 + 请求间隔 + 429 退避重试一次，
失败跳过并如实记录，绝不用生成价格填充。
"""
import argparse
import json
import math
import os
import sqlite3
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from urllib.parse import quote
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "02 自制计算工具" / "global-market-terminal"
TRIPLE = ROOT / "02 自制计算工具" / "triple-screen"
# APP 必须排在 scripts 之前：scripts/history_store.py（历史库建库）与
# APP/history_store.py（完整版存储）同名，screener 依赖后者；scripts
# 自有模块（fund_yahoo/seed_fund_data）APP 无同名，排第二仍可导入。
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(APP))

import fund_yahoo  # noqa: E402
import seed_fund_data  # noqa: E402

from market import fetch_json, normalize, validate_symbol  # noqa: E402
import screener  # noqa: E402
import sector_strength  # noqa: E402

# triple-screen 与 global-market-terminal 都有 markets.py，按文件路径加载 breadth 避免冲突
import importlib.util  # noqa: E402

_spec = importlib.util.spec_from_file_location("triple_breadth", TRIPLE / "breadth.py")
_breadth_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_breadth_mod)
breadth_rows = _breadth_mod.breadth_rows

TORONTO = ZoneInfo("America/Toronto")
HOSTS = ("query1.finance.yahoo.com", "query2.finance.yahoo.com")


# ---- TMX Money 兜底：Yahoo 日线缺最新根（如 2026-12-15 收盘全空）时补 close ----
# 代码映射：加股 .TO/.V 去后缀用裸代码；美股加 :US，类别股 BRK-B -> BRK.B:US；
# 指数/外汇/加密/其他市场后缀不兜底。裸美股代码在 TMX 是加元 CDR，绝不能用。
def tmx_symbol(symbol):
    if symbol.endswith((".TO", ".V")):
        return symbol.rsplit(".", 1)[0]
    if symbol.isalpha() and len(symbol) <= 5:
        return symbol + ":US"
    parts = symbol.split("-")
    if len(parts) == 2 and parts[0].isalpha() and len(parts[1]) == 1 and parts[1].isalpha():
        return f"{parts[0]}.{parts[1]}:US"
    return None


_tmx_lock = threading.Lock()
_tmx_next_at = [0.0]


def tmx_closes(symbol, from_date, to_date):
    """TMX 日线 close 字典 {date: close}；失败/无映射返回 {}。全局限速。"""
    mapped = tmx_symbol(symbol)
    if not mapped:
        return {}
    with _tmx_lock:
        wait = max(0.0, _tmx_next_at[0] - time.monotonic())
        _tmx_next_at[0] = max(time.monotonic(), _tmx_next_at[0]) + 0.2
    if wait:
        time.sleep(wait)
    query = ("query($s:String!,$f:String!,$t:String!){getChartDataBySymbol"
             "(symbol:$s,freq:\"day\",fromDate:$f,toDate:$t){dateTime close}}")
    body = json.dumps({"query": query, "variables": {
        "s": mapped, "f": from_date, "t": to_date}}).encode()
    req = Request("https://app-money.tmx.com/graphql", data=body, headers={
        "Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
    try:
        with urlopen(req, timeout=20) as resp:
            payload = json.loads(resp.read(2 * 1024 * 1024))
        rows = (payload.get("data") or {}).get("getChartDataBySymbol") or []
        return {r["dateTime"][:10]: float(r["close"]) for r in rows
                if r.get("dateTime") and isinstance(r.get("close"), (int, float))
                and r["close"] > 0}
    except Exception:  # noqa: BLE001 - 兜底失败保持 Yahoo 原样
        return {}


def expected_latest_session(now=None):
    """多伦多时间预期的最新已收盘交易日（不含节假日判断，TMX 无数据则不补）。"""
    now = now or datetime.now(TORONTO)
    day = now.date()
    if day.weekday() >= 5 or now.hour < 17:
        day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day.isoformat()


def tmx_fill(data, symbol):
    """Yahoo 缺最新根时用 TMX 补 close（只补缺失日期，不覆盖已有 bar）。

    触发：被排除日期或 source_latest_date 晚于最后一根，或最后一根
    落后于预期交易日。补入 bar 只有 close 可信，OHLC 同值、volume 为
    None，并标记 source='TMX'；与 Yahoo 最后一根 close 交叉核对，
    偏差 >1% 视为代码映射错误，放弃兜底。
    """
    bars = data.get("bars") or []
    if not bars or not tmx_symbol(symbol):
        return data
    last = bars[-1]["time"]
    missing_hint = max([last, data.get("source_latest_date") or last]
                       + list(data.get("excluded_dates") or []))
    if missing_hint <= last and last >= expected_latest_session():
        return data
    from_date = (datetime.fromisoformat(last) - timedelta(days=7)).date().isoformat()
    to_date = (datetime.now(TORONTO).date() + timedelta(days=1)).isoformat()
    closes = tmx_closes(symbol, from_date, to_date)
    ref = closes.get(last)
    if not ref or abs(ref / bars[-1]["close"] - 1) > 0.01:
        return data
    now = datetime.now(TORONTO)
    today = now.date().isoformat()
    filled = []
    for day in sorted(closes):
        # 当天未收盘（多伦多 17 点前）不补，避免把盘中价当收盘价
        if day <= last or day > today or (day == today and now.hour < 17):
            continue
        close = closes[day]
        bars.append({"time": day, "open": close, "high": close, "low": close,
                     "close": close, "volume": None,
                     "complete": True,
                     "source": "TMX"})
        filled.append(day)
    if filled:
        data["tmx_filled_dates"] = filled
        data["source_latest_date"] = max(data.get("source_latest_date") or last,
                                         filled[-1])
        data["basis"] = (data.get("basis") or "") + \
            f"；{','.join(filled)} Yahoo 缺根，close 由 TMX Money 兜底补入（OHLC 同值）。"
    return data



class Fetcher:
    """Yahoo 日线抓取：全局节流、429 退避、双 host 轮换、进程内缓存。"""

    def __init__(self, min_interval=0.12, range_="2y"):
        self.min_interval = min_interval
        self.range = range_
        self._lock = threading.Lock()
        self._next_at = 0.0
        self.cache = {}
        self.requests = 0
        self.rate_limited = 0

    def _throttle(self):
        with self._lock:
            now = time.monotonic()
            wait = max(0.0, self._next_at - now)
            self._next_at = max(now, self._next_at) + self.min_interval
        if wait:
            time.sleep(wait)

    def history(self, symbol):
        symbol = validate_symbol(symbol)
        if symbol in self.cache:
            return self.cache[symbol]
        errors = []
        for attempt in range(3):
            host = HOSTS[attempt % len(HOSTS)]
            self._throttle()
            with self._lock:
                self.requests += 1
            try:
                payload = fetch_json(
                    f"https://{host}/v8/finance/chart/{quote(symbol, safe='')}"
                    f"?range={self.range}&interval=1d&events=div%2Csplits"
                )
                data = tmx_fill(normalize(payload, symbol, allow_partial=True), symbol)
                data.update(fetched_at=time.time(), status="updated", error=None)
                self.cache[symbol] = data
                return data
            except HTTPError as exc:
                errors.append(f"HTTP {exc.code}")
                if exc.code == 429:
                    with self._lock:
                        self.rate_limited += 1
                    time.sleep(5 * (attempt + 1))
                    continue
                if exc.code in (404, 400):
                    break
            except Exception as exc:  # noqa: BLE001 - 记录后跳过
                errors.append(str(exc)[:160])
                time.sleep(1.5 * (attempt + 1))
        raise ValueError("; ".join(errors) or "fetch failed")

    def profile(self, symbol):
        """行业分类（Yahoo search），失败返回缺失标记，不编造。"""
        from profiles import normalize_profile

        self._throttle()
        with self._lock:
            self.requests += 1
        try:
            payload = fetch_json(
                "https://query1.finance.yahoo.com/v1/finance/search?q="
                + quote(symbol, safe="")
                + "&quotesCount=15&newsCount=0"
            )
            row = normalize_profile(payload, symbol)
        except Exception as exc:  # noqa: BLE001
            row = {
                "symbol": symbol, "sector": None, "industry": None,
                "industryLabel": "行业未知", "profileStatus": "missing",
                "profileIssue": str(exc)[:160],
            }
        row["profileFetchedAt"] = time.time()
        return row


def fetch_many(fetcher, symbols, workers=4, deadline=None):
    """并发抓取，返回 (history dict, failures list)。超 deadline 的未抓记失败。"""
    history, failures = {}, []
    todo = [s for s in symbols if s not in fetcher.cache]
    for s in symbols:
        if s in fetcher.cache:
            history[s] = fetcher.cache[s]
    if not todo:
        return history, failures
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(fetcher.history, s): s for s in todo}
        for fut in as_completed(futures):
            symbol = futures[fut]
            if deadline and time.monotonic() > deadline:
                failures.append({"symbol": symbol, "error": "超出本轮时间预算，未抓取"})
                continue
            try:
                history[symbol] = fut.result()
            except Exception as exc:  # noqa: BLE001
                failures.append({"symbol": symbol, "error": str(exc)[:200]})
    failures.sort(key=lambda r: r["symbol"])
    return history, failures


def fix_volume_averages(row, data):
    """avgVolume20/avgTurnover20 跳过无成交量日重算，避免整字段变空。

    screener.summarize 的 _ma 遇到 None 会重置窗口：TMX 补根的 bar 无
    volume 时，最后一根 turnover 为 None，20 日均值整字段变 None
    （2026-12-15 TSX60 有 55 只因此缺失，热力图权重被压没）。
    这里取最近 20 个有成交量的交易日求均值；有量天数不足 10 天
    不硬凑，保持 None。
    """
    if row.get("avgVolume20") is not None and row.get("avgTurnover20") is not None:
        return row
    bars = [b for b in data.get("bars") or []
            if b.get("complete") is True and b.get("volume") is not None]
    recent = bars[-20:]
    if len(recent) < 10:
        return row
    if row.get("avgVolume20") is None:
        row["avgVolume20"] = sum(b["volume"] for b in recent) / len(recent)
    if row.get("avgTurnover20") is None:
        row["avgTurnover20"] = (sum(b["close"] * b["volume"] for b in recent)
                                 / len(recent))
    return row


FULL_POOLS = ("all_us", "all_ca")
CORE_POOLS = ["sp500", "tsx60", "russell1000", "russell2000", "tsxcomposite", "us", "ca"]


def shard_of(symbol, shard_count):
    return sum(symbol.encode()) % shard_count


def slim_record(row):
    """全市场池记录瘦身：浮点四舍五入、去掉抓取元数据，控制文件体积。"""
    out = {}
    for k, v in row.items():
        if k in ("fetched_at", "status", "issue", "dataIssue", "source"):
            continue
        out[k] = round(v, 4) if isinstance(v, float) else v
    return out


def scan_pool(fetcher, kind, workers, deadline, max_symbols=None,
              shard_count=1, shard_index=0, existing=None):
    scope = screener.universe(kind)
    members = scope["members"]
    if kind == "all_us":  # 全市场只扫普通股，ETF 另有指数池覆盖
        members = [m for m in members if not m.get("etf")]
    pool_total = len(members)
    if shard_count > 1:
        members = [m for m in members
                   if shard_of(m["symbol"], shard_count) == shard_index]
    truncated = False
    if max_symbols and len(members) > max_symbols:
        members = members[:max_symbols]
        truncated = True
    symbols = [m["symbol"] for m in members]
    names = {m["symbol"]: m.get("name", m["symbol"]) for m in members}
    member_sector = {m["symbol"]: m.get("sector") for m in members}
    history, failures = fetch_many(fetcher, symbols, workers, deadline)
    records, summarize_failures = [], []
    for symbol in symbols:
        data = history.get(symbol)
        if not data:
            continue
        try:
            row = screener.summarize(data)
            row.pop("_previous", None)
            fix_volume_averages(row, data)
            if row.get("name") in (None, symbol) and names.get(symbol):
                row["name"] = names[symbol]
            if member_sector.get(symbol) and not row.get("sector"):
                row["sector"] = member_sector[symbol]
            records.append(slim_record(row) if kind in FULL_POOLS or kind == "russell2000" else row)
        except Exception as exc:  # noqa: BLE001
            summarize_failures.append({"symbol": symbol, "error": str(exc)[:200]})
    fresh = len(records)
    if existing:  # 分片轮换：保留其他分片旧记录（各自 date 如实标注）
        seen = {r["symbol"] for r in records}
        for r in existing:
            if r.get("symbol") not in seen:
                records.append(r)
    dates = [r["date"] for r in records if r.get("date")]
    return {
        "pool": kind,
        "scope": {k: v for k, v in scope.items() if k != "members"},
        "planned": len(symbols),
        "poolTotal": pool_total,
        "shard": {"count": shard_count, "index": shard_index,
                  "freshRecords": fresh} if shard_count > 1 else None,
        "truncated": truncated,
        "loaded": len(history),
        "records": records,
        "failures": failures + summarize_failures,
        "coverage": round(len(records) / pool_total, 4) if pool_total else 0,
        "freshCoverage": round(fresh / len(symbols), 4) if symbols else 0,
        "dataDate": max(dates) if dates else None,
        "basis": "Yahoo 源 OHLC 日线（不使用 Adj Close）；指标口径同完整版 screener.summarize。失败标的如实列入 failures，不填充。"
                 + ("全市场分片轮换：每轮只刷新一个分片，其余记录为此前轮次数据（看每条 date）；all_us 不含 ETF。" if shard_count > 1 else ""),
    }, history


def load_profiles(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def ensure_profiles(fetcher, members, profiles_path, workers, deadline,
                    profile_ttl_days=7):
    """补齐池内 profiles（热力图板块分组用），不参与行业强弱计算。

    罗素2000 成分源只有代码+权重，板块靠 Yahoo 搜索分类逐只维护；
    缺失或超过 TTL 的才重查，失败如实记 missing，不编造。
    """
    profiles = load_profiles(profiles_path)
    now = time.time()
    need = sorted({m["symbol"] for m in members
                   if not profiles.get(m["symbol"])
                   or now - profiles[m["symbol"]].get("profileFetchedAt", 0)
                   > profile_ttl_days * 86400})
    if need and (not deadline or time.monotonic() < deadline):
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for row in pool.map(fetcher.profile, need):
                profiles[row["symbol"]] = row
        profiles_path.parent.mkdir(parents=True, exist_ok=True)
        profiles_path.write_text(
            json.dumps(profiles, ensure_ascii=False, sort_keys=True),
            encoding="utf-8")
    return len(need), len(profiles)


def sectors(fetcher, histories, members_by_market, profiles_path, workers, deadline, profile_ttl_days=7):
    """行业强弱：ETF 代理排名 + 池内个股行业内排名（profiles 带缓存文件）。"""
    profiles = load_profiles(profiles_path)
    now = time.time()
    for members in members_by_market.values():
        for m in members:  # 成分表自带 GICS 板块（罗素1000/XIC）直接种子，免 Yahoo 逐只查
            if m.get("sector") and m["symbol"] not in profiles:
                profiles[m["symbol"]] = {
                    "symbol": m["symbol"], "sector": m["sector"], "industry": None,
                    "industryLabel": m["sector"], "profileStatus": "ok",
                    "profileSource": "成分表 GICS 板块（Wikipedia 罗素1000 / XIC 持仓）",
                    "profileFetchedAt": now,
                }
    need = []
    for members in members_by_market.values():
        for m in members:
            saved = profiles.get(m["symbol"])
            if not saved or now - saved.get("profileFetchedAt", 0) > profile_ttl_days * 86400:
                need.append(m["symbol"])
    need = sorted(set(need))
    if need and (not deadline or time.monotonic() < deadline):
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for row in pool.map(fetcher.profile, need):
                profiles[row["symbol"]] = row
    profiles_path.parent.mkdir(parents=True, exist_ok=True)
    profiles_path.write_text(
        json.dumps(profiles, ensure_ascii=False, sort_keys=True), encoding="utf-8"
    )
    out = {"windows": list(sector_strength.WINDOWS), "markets": {}}
    for market, members in members_by_market.items():
        symbols = {sector_strength.BENCHMARKS[market]}
        symbols.update(sector_strength.PROXIES[market].values())
        symbols.update(m["symbol"] for m in members)
        missing = [s for s in sorted(symbols) if s not in histories]
        extra, failures = fetch_many(fetcher, missing, workers, deadline)
        histories.update(extra)
        today = datetime.now(TORONTO).date().isoformat()
        out["markets"][market] = {
            "benchmark": sector_strength.BENCHMARKS[market],
            "memberPool": "sp500" if market == "US" else "tsx60",
            "members": len(members),
            "fetchFailures": failures,
            "byWindow": {
                str(w): sector_strength.calculate_strength(
                    market, w, members, histories, profiles, today=today
                )
                for w in sector_strength.WINDOWS
            },
        }
    out["basis"] = "板块 ETF 代理相对基准收益 + 池内个股行业内排名；口径同完整版 sector_strength。行业分类来自 Yahoo search，缓存 7 天。"
    return out


def breadth(histories, pools):
    """SP500/TSX60 池代理广度，复用 triple-screen breadth_rows。"""
    out = {"groups": {}}
    for group, pool_kind in (("SP500", "sp500"), ("TSX60", "tsx60")):
        members = pools.get(pool_kind, {}).get("members", [])
        series, excluded = [], []
        for m in members:
            data = histories.get(m["symbol"])
            if not data:
                excluded.append({"symbol": m["symbol"], "error": "行情未载入"})
                continue
            bars = [
                {
                    "date": b["time"], "open": b["open"], "high": b["high"],
                    "low": b["low"], "close": b["close"],
                    "volume": b.get("volume") or 0,
                }
                for b in data["bars"] if b.get("complete") is True
            ]
            if len(bars) < 2:
                excluded.append({"symbol": m["symbol"], "error": "已收盘日线不足"})
                continue
            series.append(bars)
        rows = breadth_rows(series, days=60) if series else []
        out["groups"][group] = {
            "planned": len(members),
            "loaded": len(series),
            "excluded": excluded,
            "coverage": round(len(series) / len(members), 4) if members else 0,
            "dataDate": rows[-1]["date"] if rows else None,
            "rows": rows,
        }
    out["note"] = (
        "股票池代理广度，非交易所官方广度；固定采用本轮股票池回算，存在成分选择及幸存者偏差；"
        "52 周新高低按此前 252 根有效日线近似；A/D 在所示窗口前归零。"
    )
    return out


HISTORY_SCHEMA = "guanlan-history-v1"


def _write_json_compact(path, doc):
    """紧凑 JSON 原子写（历史库分片/index 用，避免半截文件被部署读到）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, allow_nan=False,
                              separators=(",", ":")), encoding="utf-8")
    tmp.replace(path)
    return path.stat().st_size


def _ymd_int(day):
    return int(day.replace("-", ""))


def _ymd_text(value):
    s = str(value)
    return f"{s[:4]}-{s[4:6]}-{s[6:8]}" if len(s) == 8 and s.isdigit() else None


def merge_history_db(histories, history_dir=None):
    """每日增量更新本地历史日线库（free/history/，格式见其中 README.md）。

    本轮抓到的 history 只把晚于库内末根的新根追加进对应分片（只补新根，
    不回改旧价；拆股后旧价标度问题须全量重建该只，见 README）。入库
    口径：complete is True、非 TMX close-only 补根、OHLC 有限为正且
    高低关系成立；分红只追加晚于库内末笔除息日的。库里没有的 symbol
    跳过（不拿本轮 2 年抓取范围冒充全历史建库）；index.json 不存在
    （全量建库未完成）整步跳过。无变更不写文件，避免无谓提交。
    返回统计 dict，单只/单片失败记入 errors 不拖垮整轮。
    """
    history_dir = Path(history_dir) if history_dir else ROOT / "free" / "history"
    stats = {"ran": False, "symbols": len(histories), "updatedSymbols": 0,
             "appendedBars": 0, "appendedDividends": 0, "skippedUnknown": 0,
             "skippedBars": 0, "errors": []}
    index_path = history_dir / "index.json"
    if not index_path.is_file():
        stats["reason"] = "free/history/index.json 不存在（全量建库未完成），跳过"
        return stats
    try:
        index = json.loads(index_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        stats["errors"].append(f"history index 读取失败: {exc}")
        return stats
    # 两种格式都认（待主级整合定版，见 free/history/README.md 兼容节）：
    # 数组列式 schema=guanlan-history-v1；子任务 A varint 紧凑格式 v=1。
    varint_format = index.get("v") == 1 and index.get("schema") != HISTORY_SCHEMA
    if (index.get("schema") != HISTORY_SCHEMA and not varint_format) \
            or not isinstance(index.get("symbols"), dict):
        stats["errors"].append("history index schema 不合法，跳过增量")
        return stats
    stats["ran"] = True
    stats["format"] = "varint-v1" if varint_format else HISTORY_SCHEMA
    default_scale = index.get("priceScale")
    today = datetime.now(TORONTO).date().isoformat()
    shards, shard_files, dirty = {}, {}, set()
    named_files = {s.get("shard"): s.get("file")
                   for s in index.get("shards") or [] if isinstance(s, dict)}

    def load_shard(number):
        if number not in shards:
            candidates = [named_files.get(number),
                          f"shard-{number:03d}.json" if varint_format
                          else f"shard-{number:02d}.json",
                          f"shard-{number:02d}.json",
                          f"shard-{number:03d}.json"]
            path = next((history_dir / name for name in dict.fromkeys(candidates)
                         if name and (history_dir / name).is_file()), None)
            if path is None:
                raise OSError(f"分片 {number} 文件不存在")
            doc = json.loads(path.read_text(encoding="utf-8"))
            if (doc.get("schema") != HISTORY_SCHEMA and doc.get("v") != 1) \
                    or not isinstance(doc.get("symbols"), dict):
                raise ValueError(f"{path.name} schema 不合法")
            shards[number] = doc
            shard_files[number] = path
        return shards[number]

    def varint_module():
        """按文件路径加载 scripts/history_store.py（与 APP 同名模块冲突，
        不能普通 import）；其 encode/decode 与建库方同源，保证往返一致。"""
        if not hasattr(varint_module, "mod"):
            spec = importlib.util.spec_from_file_location(
                "guanlan_history_store",
                Path(__file__).resolve().parent / "history_store.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            varint_module.mod = mod
        return varint_module.mod

    for symbol, data in sorted(histories.items()):
        meta = index["symbols"].get(symbol)
        if not isinstance(meta, dict) or not isinstance(meta.get("shard"), int):
            stats["skippedUnknown"] += 1
            continue
        scale = meta.get("scale", default_scale)
        if not isinstance(scale, (int, float)) or isinstance(scale, bool) \
                or not math.isfinite(scale) or scale <= 0:
            stats["errors"].append(f"{symbol}: priceScale 不合法")
            continue
        try:
            shard = load_shard(meta["shard"])
        except (OSError, ValueError) as exc:
            stats["errors"].append(f"{symbol}: 分片读取失败: {exc}")
            continue
        entry = shard["symbols"].get(symbol)
        if isinstance(entry, dict) and isinstance(entry.get("d"), str):
            # varint 格式：借建库方模块解码整只、只补新根、整只重编码
            # （scale 沿用已有、只允许变细，与建库方增量同口径；不存分红）。
            try:
                store = varint_module()
                existing = store.decode_record(entry)
            except Exception as exc:  # noqa: BLE001
                stats["errors"].append(f"{symbol}: varint 解码失败: {exc}")
                continue
            last = meta.get("last") or entry.get("last")
            new_bars = []
            for bar in data.get("bars") or []:
                day = bar.get("time")
                if not isinstance(day, str) or (last and day <= last):
                    continue
                prices = [bar.get(k) for k in ("open", "high", "low", "close")]
                volume = bar.get("volume")
                if day > today or bar.get("complete") is not True \
                        or bar.get("source") == "TMX" \
                        or not all(isinstance(p, (int, float))
                                   and not isinstance(p, bool)
                                   and math.isfinite(p) and p > 0 for p in prices) \
                        or prices[2] > min(prices[0], prices[3]) \
                        or prices[1] < max(prices[0], prices[3]) \
                        or (volume is not None
                            and (not isinstance(volume, (int, float))
                                 or not math.isfinite(volume) or volume < 0)):
                    stats["skippedBars"] += 1
                    continue
                new_bars.append((date.fromisoformat(day), *prices, volume))
                last = day
            if new_bars:
                merged = store.encode_record(
                    existing + new_bars,
                    data.get("currency") or entry.get("currency"),
                    scale=entry.get("scale"))
                shard["symbols"][symbol] = merged
                meta.update(n=merged["n"], first=merged["first"],
                            last=merged["last"], scale=merged["scale"],
                            currency=merged.get("currency"))
                dirty.add(meta["shard"])
                stats["updatedSymbols"] += 1
                stats["appendedBars"] += len(new_bars)
            continue
        if not isinstance(entry, dict) or not all(
                isinstance(entry.get(k), list) for k in "dohlcv") \
                or len({len(entry[k]) for k in "dohlcv"}) != 1:
            stats["errors"].append(f"{symbol}: 分片条目结构不合法")
            continue
        last = meta.get("last") or (_ymd_text(entry["d"][-1]) if entry["d"] else None)
        appended = 0
        for bar in data.get("bars") or []:
            day = bar.get("time")
            if not isinstance(day, str) or (last and day <= last):
                continue
            prices = [bar.get(k) for k in ("open", "high", "low", "close")]
            volume = bar.get("volume")
            if day > today or bar.get("complete") is not True \
                    or bar.get("source") == "TMX" \
                    or not all(isinstance(p, (int, float))
                               and not isinstance(p, bool)
                               and math.isfinite(p) and p > 0 for p in prices) \
                    or prices[2] > min(prices[0], prices[3]) \
                    or prices[1] < max(prices[0], prices[3]) \
                    or (volume is not None and (not isinstance(volume, (int, float))
                        or not math.isfinite(volume) or volume < 0)):
                stats["skippedBars"] += 1
                continue
            entry["d"].append(_ymd_int(day))
            for key, price in zip("ohlc", prices):
                entry[key].append(round(price * scale))
            entry["v"].append(None if volume is None else round(volume))
            last = day
            appended += 1
        # 分红：Yahoo actions.dividends {epoch:{amount,date}}，只补新除息日
        divs = entry.get("div") if isinstance(entry.get("div"), list) else []
        div_last = _ymd_text(divs[-1][0]) if divs and isinstance(divs[-1], list) \
            and divs[-1] else None
        try:
            zone = ZoneInfo(data.get("timezone") or "America/Toronto")
        except Exception:  # noqa: BLE001 - 时区名异常回落多伦多
            zone = TORONTO
        new_divs = []
        for row in ((data.get("actions") or {}).get("dividends") or {}).values():
            amount, stamp = row.get("amount"), row.get("date")
            if not isinstance(amount, (int, float)) or amount <= 0 \
                    or not isinstance(stamp, (int, float)):
                continue
            ex_date = datetime.fromtimestamp(stamp, zone).date().isoformat()
            if div_last and ex_date <= div_last:
                continue
            new_divs.append([_ymd_int(ex_date), amount])
        if new_divs:
            entry["div"] = sorted(divs + new_divs)
            stats["appendedDividends"] += len(new_divs)
        if appended or new_divs:
            dirty.add(meta["shard"])
            stats["updatedSymbols"] += 1
            stats["appendedBars"] += appended
            if entry["d"]:
                meta["first"] = _ymd_text(entry["d"][0])
                meta["last"] = _ymd_text(entry["d"][-1])
                meta["count"] = len(entry["d"])
            for key in ("name", "currency", "exchange", "timezone", "instrument"):
                if data.get(key):
                    meta[key] = data[key]
    if dirty:
        for number in sorted(dirty):
            path = shard_files[number]
            if varint_format:
                # 保持建库方分片文本格式（逐行一股、字节稳定）
                text = varint_module().shard_text(number, shards[number]["symbols"])
                tmp = path.with_suffix(".tmp")
                tmp.write_text(text, encoding="utf-8")
                tmp.replace(path)
            else:
                _write_json_compact(path, shards[number])
        if varint_format and isinstance(index.get("totals"), dict):
            # 同步建库方 verify() 核对的 totals/shards 元数据
            import hashlib
            total_bytes = 0
            for meta_row in index.get("shards") or []:
                shard_path = history_dir / meta_row.get("file", "")
                if not shard_path.is_file():
                    continue
                raw = shard_path.read_bytes()
                total_bytes += len(raw)
                if meta_row.get("shard") in dirty:
                    members = shards[meta_row["shard"]]["symbols"]
                    meta_row.update(
                        symbols=len(members),
                        bars=sum(r["n"] for r in members.values()),
                        bytes=len(raw),
                        sha256=hashlib.sha256(raw).hexdigest()[:16])
            index["totals"]["bars"] = sum(
                m.get("n", 0) for m in index["symbols"].values())
            index["totals"]["shardBytes"] = total_bytes
        index["generatedAt"] = datetime.now(timezone.utc).isoformat() \
            .replace("+00:00", "Z")
        _write_json_compact(index_path, index)
    return stats


def update_funds(root, run_downloader=True, fund_dir=None, nav_root=None,
                 downloader_timeout=1800, end_date=None, keep_seeded_db=False,
                 funds_source="auto"):
    """基金净值增量：种子初始化（如需）-> 官方下载 -> 合并回 fund-data。

    Actions 环境仓库无 mackenzie_nav.sqlite3 时，先从 free/fund-data
    JSON 种子建临时 SQLite（表结构与本地全量库一致），下载脚本才能跑；
    下载失败/部分失败不早退：已入库的成功系列与种子数据照样合并写回，
    失败记入 errors/failedFunds。种子库在合并成功后删除，JSON 是真源；
    预先存在的本地全量库永不删除。
    """
    root = Path(root)
    fund_dir = Path(fund_dir) if fund_dir else root / "free" / "fund-data"
    nav_root = Path(nav_root) if nav_root else root / "07 Mackenzie" / "净值数据库"
    db_path = nav_root / "mackenzie_nav.sqlite3"
    result = {
        "ranDownloader": False, "downloaderReturnCode": None,
        "seeded": False, "seed": None, "seededDbRemoved": False,
        "updated": [], "updatedCount": 0, "created": [],
        "unchangedCount": 0, "failedFunds": [], "errors": [],
        "fundsSource": funds_source, "yahoo": None,
    }
    if not fund_dir.is_dir():
        result["errors"].append(f"fund-data 目录不存在: {fund_dir}")
        return result

    usable, reason, _rows = seed_fund_data.database_status(db_path)
    if not usable and db_path.is_file():
        # 文件在但缺表/为空/损坏：先尝试补齐缺表（保住已有行），仍不可用
        # 才用 JSON 种子重建（种子 bars 即其内容来源，不丢净值）。
        try:
            con = sqlite3.connect(db_path, timeout=30)
            try:
                with con:
                    seed_fund_data.ensure_schema(con)
            finally:
                con.close()
            usable, reason, _rows = seed_fund_data.database_status(db_path)
        except sqlite3.Error as exc:
            result["errors"].append(f"已有 NAV 库补表失败 ({reason}): {exc}")
    if not usable:
        try:
            seed = seed_fund_data.seed_database(
                fund_dir, db_path, overwrite=db_path.exists())
            result["seeded"] = True
            result["seed"] = {
                "funds": seed["seededFunds"], "bars": seed["seededBars"],
                "reason": reason,
            }
            result["errors"].extend(seed["errors"])
        except Exception as exc:  # noqa: BLE001 - 记录后跳过下载与合并
            result["errors"].append(f"种子库初始化失败 ({reason}): {exc}")
            return result

    if run_downloader:
        end = end_date or datetime.now(TORONTO).date().isoformat()
        result["ranDownloader"] = True
        try:
            proc = subprocess.run(
                [sys.executable, str(nav_root / "download_futurepath.py"),
                 "--end", end],
                cwd=nav_root, capture_output=True, text=True,
                timeout=downloader_timeout,
            )
            result["downloaderReturnCode"] = proc.returncode
            for line in (proc.stdout or "").splitlines():
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if isinstance(row, dict) and row.get("error") and row.get("fund_code"):
                    result["failedFunds"].append(
                        {"symbol": row["fund_code"], "error": str(row["error"])[:300]})
            if proc.returncode:
                tail = (proc.stderr or proc.stdout or "").strip()[-700:]
                result["errors"].append(
                    f"下载脚本退出码 {proc.returncode}"
                    f"（失败 {len(result['failedFunds'])} 只，其余照常合并）: {tail}")
        except subprocess.TimeoutExpired:
            result["errors"].append(
                f"下载脚本超时 {downloader_timeout}s，已入库部分照常合并")
        except OSError as exc:
            result["errors"].append(f"下载脚本无法启动: {exc}")

    # 官网对数据中心 IP 返回 Cloudflare 人机挑战 403（Actions 实测），
    # 官网失败/部分失败时用 Yahoo 基金代码兜底（映射与校验见 fund_yahoo）。
    official_failed = bool(
        result["downloaderReturnCode"] or result["failedFunds"])
    if funds_source == "yahoo" or (
            funds_source == "auto" and run_downloader and official_failed):
        try:
            yahoo = fund_yahoo.update_from_yahoo(db_path)
            result["yahoo"] = yahoo
            if yahoo["errors"]:
                result["errors"].append(
                    f"Yahoo 兜底 {len(yahoo['errors'])} 只失败: "
                    f"{yahoo['errors'][:5]}")
        except Exception as exc:  # noqa: BLE001 - 兜底失败不拖垮整轮
            result["errors"].append(f"Yahoo 兜底失败: {exc}")

    try:
        merged = seed_fund_data.merge_database_into_fund_data(db_path, fund_dir)
        result["updated"] = merged["updated"]
        result["updatedCount"] = len(merged["updated"])
        result["created"] = merged["created"]
        result["unchangedCount"] = merged["unchanged"]
        if merged["missingInDb"]:
            result["errors"].append(
                f"index 中 {len(merged['missingInDb'])} 只库里无净值、保持原样: "
                f"{merged['missingInDb']}")
        result["errors"].extend(merged["errors"])
        merge_errors = merged["errors"]
    except Exception as exc:  # noqa: BLE001
        result["errors"].append(f"合并回 fund-data 失败: {exc}")
        merge_errors = [str(exc)]

    if result["seeded"] and not keep_seeded_db and not merge_errors:
        for suffix in ("", "-wal", "-shm", "-journal"):
            Path(str(db_path) + suffix).unlink(missing_ok=True)
        result["seededDbRemoved"] = not db_path.exists()
    return result

def write_json(path, doc):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    tmp.replace(path)
    return path.stat().st_size


def main(argv=None):
    parser = argparse.ArgumentParser(description="观澜每日盘后计算")
    parser.add_argument("--pools", default="sp500,tsx60,russell1000,russell2000,tsxcomposite,us,ca,all_us,all_ca",
                        help="逗号分隔股票池：sp500,tsx60,russell1000,russell2000,tsxcomposite,us,ca,hk,cn,global,all_us,all_ca")
    parser.add_argument("--shard-count", type=int, default=5,
                        help="全市场池分片数（按多伦多星期轮换，1=不分片）")
    parser.add_argument("--shard-index", type=int, default=-1,
                        help="全市场分片序号（-1=按多伦多星期自动）")
    parser.add_argument("--out", default=str(ROOT / "free" / "data"))
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--min-interval", type=float, default=0.05,
                        help="Yahoo 请求全局最小间隔秒")
    parser.add_argument("--time-budget-min", type=float, default=25,
                        help="本轮时间预算（分钟），超限未抓标的记失败")
    parser.add_argument("--max-symbols-per-pool", type=int, default=0,
                        help="每池最多扫描数（0=不限，本地测试用）")
    parser.add_argument("--skip-sectors", action="store_true")
    parser.add_argument("--skip-breadth", action="store_true")
    parser.add_argument("--no-history-db", action="store_true",
                        help="不做本地历史日线库每日增量（free/history/）")
    parser.add_argument("--history-dir", default="",
                        help="本地历史日线库目录（默认 free/history）")
    parser.add_argument("--funds", action="store_true", help="更新 Mackenzie 基金净值")
    parser.add_argument("--funds-no-download", action="store_true",
                        help="不跑下载脚本：无库时从 fund-data 种子初始化，再合并写回")
    parser.add_argument("--funds-source", choices=("auto", "official", "yahoo"),
                        default="auto",
                        help="基金净值来源：auto=官网优先、失败切 Yahoo 兜底")
    parser.add_argument("--funds-only", action="store_true",
                        help="只跑基金净值更新（跳过股票池/行业/广度），测试与补跑用")
    args = parser.parse_args(argv)

    started = time.monotonic()
    deadline = started + args.time_budget_min * 60
    out_dir = Path(args.out)
    fetcher = Fetcher(min_interval=args.min_interval)
    pools = [p.strip() for p in args.pools.split(",") if p.strip()]
    # 旧 workflow 仍传 sp500,tsx60,us,ca：自动补上扩池与全市场分片，
    # 免改 workflow；显式传其他组合则按传入执行。
    if set(pools) == {"sp500", "tsx60", "us", "ca"}:
        pools = CORE_POOLS + list(FULL_POOLS)
    # 核心池先跑，全市场最后：时间预算不足时先保核心数据新鲜
    pools.sort(key=lambda k: (k in FULL_POOLS, CORE_POOLS.index(k)
                              if k in CORE_POOLS else 99))
    shard_index = args.shard_index
    if shard_index < 0:
        shard_index = min(datetime.now(TORONTO).weekday(), args.shard_count - 1)
    meta = {
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "generatedAtToronto": datetime.now(TORONTO).isoformat(),
        "pools": pools,
        "files": {},
        "poolSummary": {},
        "errors": [],
    }
    histories, pool_members = {}, {}
    for kind in [] if args.funds_only else pools:
        try:
            scope_members = screener.universe(kind)["members"]
            pool_members[kind] = {"members": scope_members}
            existing = None
            if kind in FULL_POOLS and args.shard_count > 1:
                old_path = out_dir / f"scan-{kind}.json"
                if old_path.exists():
                    try:
                        existing = json.loads(
                            old_path.read_text(encoding="utf-8")).get("records")
                    except ValueError:
                        existing = None
            doc, history = scan_pool(
                fetcher, kind, args.workers, deadline,
                max_symbols=args.max_symbols_per_pool or None,
                shard_count=args.shard_count if kind in FULL_POOLS else 1,
                shard_index=shard_index, existing=existing,
            )
            histories.update(history)
            size = write_json(out_dir / f"scan-{kind}.json", doc)
            meta["files"][f"scan-{kind}.json"] = size
            meta["poolSummary"][kind] = {
                "planned": doc["planned"], "poolTotal": doc["poolTotal"],
                "records": len(doc["records"]), "failures": len(doc["failures"]),
                "coverage": doc["coverage"], "dataDate": doc["dataDate"],
                "truncated": doc["truncated"],
                "freshCoverage": doc.get("freshCoverage"),
                "shard": doc.get("shard"),
            }
            print(f"[scan] {kind}: {len(doc['records'])}/{doc['planned']} "
                  f"coverage={doc['coverage']} date={doc['dataDate']}", flush=True)
        except Exception as exc:  # noqa: BLE001 - 单池失败不拖垮整轮
            meta["errors"].append({"step": f"scan-{kind}", "error": str(exc)[:300]})
            print(f"[scan] {kind} FAILED: {exc}", flush=True)

    if not args.funds_only and "russell2000" in pool_members:
        try:
            need_n, total_n = ensure_profiles(
                fetcher, pool_members["russell2000"]["members"],
                out_dir / "profiles.json", args.workers, deadline)
            print(f"[profiles] russell2000 refreshed={need_n} total={total_n}",
                  flush=True)
        except Exception as exc:  # noqa: BLE001
            meta["errors"].append({"step": "profiles-russell2000",
                                   "error": str(exc)[:300]})
            print(f"[profiles] FAILED: {exc}", flush=True)

    if not args.skip_sectors and not args.funds_only:
        try:
            members_by_market = {}
            for market, kinds in (("US", ("sp500", "russell1000")),
                                  ("CA", ("tsx60", "tsxcomposite"))):
                merged = {}
                for kind in kinds:
                    for m in pool_members.get(kind, {}).get("members", []):
                        merged.setdefault(m["symbol"], m)
                if merged:
                    members_by_market[market] = list(merged.values())
            if members_by_market:
                doc = sectors(fetcher, histories, members_by_market,
                              out_dir / "profiles.json", args.workers, deadline)
                meta["files"]["sectors.json"] = write_json(out_dir / "sectors.json", doc)
                print("[sectors] done", flush=True)
        except Exception as exc:  # noqa: BLE001
            meta["errors"].append({"step": "sectors", "error": str(exc)[:300]})
            print(f"[sectors] FAILED: {exc}", flush=True)

    if not args.skip_breadth and not args.funds_only:
        try:
            doc = breadth(histories, pool_members)
            meta["files"]["breadth.json"] = write_json(out_dir / "breadth.json", doc)
            print("[breadth] done", flush=True)
        except Exception as exc:  # noqa: BLE001
            meta["errors"].append({"step": "breadth", "error": str(exc)[:300]})
            print(f"[breadth] FAILED: {exc}", flush=True)

    if not args.no_history_db and not args.funds_only:
        try:
            meta["historyDb"] = merge_history_db(
                histories, args.history_dir or None)
            print(f"[history-db] ran={meta['historyDb']['ran']} "
                  f"updated={meta['historyDb']['updatedSymbols']} "
                  f"appended={meta['historyDb']['appendedBars']} "
                  f"skippedUnknown={meta['historyDb']['skippedUnknown']}",
                  flush=True)
        except Exception as exc:  # noqa: BLE001 - 增量失败不拖垮整轮
            meta["errors"].append({"step": "history-db", "error": str(exc)[:300]})
            print(f"[history-db] FAILED: {exc}", flush=True)

    if args.funds or args.funds_no_download or args.funds_only:
        try:
            meta["funds"] = update_funds(
                ROOT, run_downloader=not args.funds_no_download,
                funds_source=args.funds_source)
            print(f"[funds] seeded={meta['funds']['seeded']} "
                  f"updated={meta['funds']['updatedCount']} "
                  f"unchanged={meta['funds']['unchangedCount']} "
                  f"errors={meta['funds']['errors']}", flush=True)
        except Exception as exc:  # noqa: BLE001
            meta["errors"].append({"step": "funds", "error": str(exc)[:300]})
            print(f"[funds] FAILED: {exc}", flush=True)

    meta["requests"] = fetcher.requests
    meta["rateLimited"] = fetcher.rate_limited
    meta["elapsedSeconds"] = round(time.monotonic() - started, 1)
    write_json(out_dir / "meta.json", meta)
    print(json.dumps(meta, ensure_ascii=False, indent=1))
    if args.funds_only:
        funds = meta.get("funds") or {}
        processed = funds.get("updatedCount", 0) + funds.get("unchangedCount", 0)
        # 下载部分失败已记入 meta.funds.errors，不算整轮失败；
        # 一只都没合并处理才算失败。
        return 0 if processed else 1
    # 全部池都失败才算整轮失败；部分失败已在 meta 如实记录
    return 0 if meta["poolSummary"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

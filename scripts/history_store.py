#!/usr/bin/env python3
"""观澜历史日线库建库/增量：核心池 5 年日线 OHLCV（varint 紧凑格式）。

体积定版（2026-12-16 主级决定）：array 列式全历史约 640MB 推不动，
改用 varint 紧凑格式 + 5 年深度（range=5y），实测约 12.6 字节/根、
核心池总积约 48MB。读取端 worker/daily 钩子双格式都解，格式见
free/history/README.md 兼容节：
- free/history/index.json：{"v":1,"generatedAt":…,"shardCount":128,
  "years":5,"shards":[{file,shard,symbols,bars,bytes,sha256}],
  "symbols":{SYM:{shard,pools,currency,n,first,last,scale}},
  另附 pools/coverage/totals/failures/run 汇总}
- free/history/shard-NNN.json（三位填充）：{"v":1,"shard":N,"symbols":
  {SYM:{scale,currency,n,first,last,d,c,o,h,l,v}}}，列为 varint 字符串
  （64 字符字母表、低 5 bit 数据、序号 >=32 续接、小端，有符号 zigzag）：
  d 日期增量天、c 收盘缩放整数（首根绝对、其后增量）、o=open-close、
  h=high-close、l=close-low、v 0=缺失其余 volume+1；scale 按最低收盘
  自适应 100/1000/10000。不存分红（对比含分红口径纯本地时退化为价格
  口径，在线合并由 Yahoo actions 补，见 README 兼容节）。
- 只存已收盘完整根：当日未收盘、OHLC 缺失/非法根排除不填充；
  不使用 TMX 补根。OHLC 为 Yahoo 拆股调整价、非 Adj Close。

抓取：Yahoo chart range=5y&interval=1d。代码清单以
free/data/scan-<pool>.json 为准（sp500/russell1000/russell2000/
tsx60/tsxcomposite/us/ca 的 records+failures 唯一代码），本地 scan
数据日期可能旧，index 逐池注明。全局限速默认间隔 0.12s、并发 4、
双 host 轮换、429 全局退避，404/400 不重试。失败且无已有数据的
代码不进 index（读取端回落 Yahoo），失败清单记入 index.failures。

增量：已有只补新根（1mo/6mo），同日期新抓覆盖、已有日期不删，
合并后截断 years 年窗口；重叠区系统性偏离 >0.2%（疑似拆股）
全量重抓该只。不在池但库里已有的保留不删、不再抓（退市保留）。
已有 array 列式分片（guanlan-history-v1）会被离线截断转 varint
复用，不重抓；--reuse-fresh-existing 时末根够新的已有记录直接
复用跳过抓取。逐分片落盘 + .checkpoint.jsonl 断点续跑（成功后
删除，勿推送 checkpoint）。全市场扩展保留同一分片机制（hash 分片，
shardCount 可调）。本脚本不推送、不改 scan 数据。
"""
import argparse
import hashlib
import json
import math
import os
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "free" / "data"
DEFAULT_OUT = ROOT / "free" / "history"
CORE_POOLS = ["sp500", "russell1000", "russell2000", "tsx60",
              "tsxcomposite", "us", "ca"]
HOSTS = ("query1.finance.yahoo.com", "query2.finance.yahoo.com")
TORONTO = ZoneInfo("America/Toronto")
SCHEMA = "guanlan-history-v1"
PRICE_SCALE = 10000
LOW_PRICE_SCALE = 1000000
LOW_PRICE_THRESHOLD = 0.05
SHARD_COUNT = 128
CHECKPOINT_NAME = ".checkpoint.jsonl"


def shard_of(symbol, shard_count=SHARD_COUNT):
    """FNV-1a 32 位分片（index 的 shard 为准，读取端不假设算法）。"""
    h = 0x811C9DC5
    for byte in symbol.encode("utf-8"):
        h ^= byte
        h = (h * 0x01000193) & 0xFFFFFFFF
    return h % shard_count


def ymd_int(day):
    return day.year * 10000 + day.month * 100 + day.day


def ymd_text(value):
    s = str(value)
    return f"{s[:4]}-{s[4:6]}-{s[6:8]}"


# ---------------------------------------------------------------- 代码池

ALL_POOLS = CORE_POOLS + ["all_us", "all_ca"]


def load_universe(data_dir=DATA_DIR, pools=CORE_POOLS):
    """从 scan 文件取池唯一代码。records 与 failures 都算池成员。

    all_us/all_ca 的 scan 文件只有分片轮换记录，完整清单走
    screener.universe（与 daily_compute 同口径，all_us 剔 ETF）。
    """
    universe = {}
    pool_meta = {}
    for pool in pools:
        if pool in ("all_us", "all_ca"):
            # 按路径加载 market_universes，避免与本模块同名 history_store 冲突
            import importlib.util as _ilu
            import sys as _sys
            _app = str(ROOT / "02 自制计算工具" / "global-market-terminal")
            if _app not in _sys.path:
                _sys.path.append(_app)
            _spec = _ilu.spec_from_file_location(
                "guanlan_market_universes",
                ROOT / "02 自制计算工具" / "global-market-terminal"
                / "market_universes.py")
            _mod = _ilu.module_from_spec(_spec)
            _spec.loader.exec_module(_mod)
            scope = _mod.full_universe(pool)
            members = scope["members"]
            if pool == "all_us":
                members = [m for m in members if not m.get("etf")]
            pool_meta[pool] = {
                "source": "screener.universe",
                "scopeAsOf": scope.get("asOf"),
                "planned": len(members),
                "records": len(members),
                "failures": 0,
            }
            for row in members:
                symbol = row.get("symbol")
                if not symbol:
                    continue
                entry = universe.setdefault(
                    symbol, {"pools": [], "currency": None})
                if pool not in entry["pools"]:
                    entry["pools"].append(pool)
                if row.get("currency"):
                    entry["currency"] = row["currency"]
            continue
        path = data_dir / f"scan-{pool}.json"
        doc = json.loads(path.read_text(encoding="utf-8"))
        records = doc.get("records") or []
        failures = doc.get("failures") or []
        pool_meta[pool] = {
            "file": path.name,
            "dataDate": doc.get("dataDate"),
            "scopeAsOf": (doc.get("scope") or {}).get("asOf"),
            "planned": doc.get("planned"),
            "records": len(records),
            "failures": len(failures),
        }
        for row in records:
            symbol = row.get("symbol")
            if not symbol:
                continue
            entry = universe.setdefault(symbol, {"pools": [], "currency": None})
            if pool not in entry["pools"]:
                entry["pools"].append(pool)
            if row.get("currency"):
                entry["currency"] = row["currency"]
        for row in failures:
            symbol = row.get("symbol") if isinstance(row, dict) else None
            if not symbol:
                continue
            entry = universe.setdefault(symbol, {"pools": [], "currency": None})
            if pool not in entry["pools"]:
                entry["pools"].append(pool)
    for entry in universe.values():
        entry["pools"].sort(key=ALL_POOLS.index)
    return universe, pool_meta


# ---------------------------------------------------------------- 抓取

class YahooFetcher:
    """全局限速 + 429 全局退避；并发由调用方控制，404/400 不重试。"""

    def __init__(self, min_interval=0.12, timeout=30):
        self.min_interval = min_interval
        self.timeout = timeout
        self._lock = threading.Lock()
        self._next_at = 0.0
        self.requests = 0
        self.rate_limited = 0
        self.bytes_downloaded = 0

    def _throttle(self):
        with self._lock:
            now = time.monotonic()
            wait = max(0.0, self._next_at - now)
            self._next_at = max(now, self._next_at) + self.min_interval
        if wait:
            time.sleep(wait)

    def _cooldown(self, seconds):
        with self._lock:
            self._next_at = max(self._next_at, time.monotonic() + seconds)

    def chart(self, symbol, scope):
        """scope: 'max' 全历史，或 Yahoo range 值如 '1mo'/'6mo'。"""
        if scope == "max":
            period = f"period1=-2208988800&period2={int(time.time())}"
        else:
            period = f"range={scope}"
        errors = []
        for attempt in range(4):
            host = HOSTS[attempt % len(HOSTS)]
            self._throttle()
            with self._lock:
                self.requests += 1
            url = (f"https://{host}/v8/finance/chart/{quote(symbol, safe='')}"
                   f"?{period}&interval=1d&events=div%2Csplits")
            req = Request(url, headers={"User-Agent": "Mozilla/5.0",
                                        "Accept": "application/json"})
            try:
                with urlopen(req, timeout=self.timeout) as resp:
                    raw = resp.read(32 * 1024 * 1024 + 1)
                if len(raw) > 32 * 1024 * 1024:
                    raise ValueError("来源响应过大")
                with self._lock:
                    self.bytes_downloaded += len(raw)
                return parse_chart(json.loads(raw), symbol)
            except HTTPError as exc:
                errors.append(f"HTTP {exc.code}")
                if exc.code == 429:
                    with self._lock:
                        self.rate_limited += 1
                    backoff = 5 * (2 ** attempt)
                    self._cooldown(backoff)
                    time.sleep(backoff)
                    continue
                if exc.code in (400, 404):
                    break
                time.sleep(1.5 * (attempt + 1))
            except (URLError, TimeoutError, ConnectionError) as exc:
                errors.append(f"{type(exc).__name__}: {exc}"[:160])
                time.sleep(1.5 * (attempt + 1))
            except ValueError as exc:  # 解析/校验失败：换 host 再试一次
                errors.append(str(exc)[:160])
                if attempt >= 1:
                    break
                time.sleep(1.0)
        raise ValueError("; ".join(errors) or "fetch failed")


def parse_chart(payload, symbol, now=None):
    """Yahoo chart payload -> 已收盘完整日线 + 分红 + meta。

    校验口径与 market.normalize 一致：代码匹配、日线粒度、OHLC 有限
    为正且高低关系成立、日期不重复不未来、当日未收盘排除。
    bars: [(date, open, high, low, close, volume|None), ...]
    divs: [(date, amount), ...] 除息日升序。
    """
    now = time.time() if now is None else now
    try:
        chart = payload["chart"]
        if chart.get("error"):
            raise ValueError(str(chart["error"])[:160])
        result = chart["result"][0]
        meta = result["meta"]
        if str(meta.get("symbol", "")).upper() != symbol.upper():
            raise ValueError("来源证券代码不匹配")
        if meta.get("dataGranularity", "1d") != "1d":
            raise ValueError("来源返回非日线")
        zone = ZoneInfo(meta["exchangeTimezoneName"])
        stamps = result["timestamp"]
        quote_ = result["indicators"]["quote"][0]
        if not stamps or any(len(quote_[k]) != len(stamps)
                             for k in ("open", "high", "low", "close")):
            raise ValueError("来源价格字段不完整")
    except (KeyError, IndexError, TypeError) as exc:
        raise ValueError("行情响应结构不完整") from exc
    session = (meta.get("currentTradingPeriod") or {}).get("regular") or {}
    session_start, session_end = session.get("start"), session.get("end")
    today = datetime.fromtimestamp(now, zone).date()
    bars, seen = [], set()
    excluded = 0
    for i, stamp in enumerate(stamps):
        day = datetime.fromtimestamp(stamp, zone).date()
        prices = [quote_[k][i] for k in ("open", "high", "low", "close")]
        if any(not isinstance(x, (int, float)) or isinstance(x, bool)
               or not math.isfinite(x) or x <= 0 for x in prices):
            excluded += 1
            continue
        o, h, l, c = (float(x) for x in prices)
        if l > min(o, c) or h < max(o, c) or h < l:
            excluded += 1
            continue
        if day in seen or day > today:
            excluded += 1
            continue
        if day == today:  # 未过收盘+15 分钟视为未完成，不入库
            complete = bool(session_start and session_end
                            and datetime.fromtimestamp(session_start, zone).date() == day
                            and now >= session_end + 900)
            if not complete:
                excluded += 1
                continue
        volumes = quote_.get("volume") or []
        v = volumes[i] if i < len(volumes) else None
        if v is not None and (isinstance(v, bool)
                              or not isinstance(v, (int, float))
                              or not math.isfinite(v) or v < 0):
            v = None
        seen.add(day)
        bars.append((day, o, h, l, c, None if v is None else int(round(v))))
    if not bars:
        raise ValueError("来源没有可用行情")
    bars.sort(key=lambda b: b[0])
    divs = []
    for row in ((result.get("events") or {}).get("dividends") or {}).values():
        amount, stamp = row.get("amount"), row.get("date")
        if (isinstance(amount, (int, float)) and not isinstance(amount, bool)
                and math.isfinite(amount) and amount > 0
                and isinstance(stamp, (int, float))):
            divs.append((datetime.fromtimestamp(stamp, zone).date(),
                         float(amount)))
    divs.sort()
    return {
        "bars": bars,
        "divs": divs,
        "excluded": excluded,
        "name": meta.get("longName") or meta.get("shortName") or symbol,
        "currency": meta.get("currency"),
        "exchange": meta.get("fullExchangeName") or meta.get("exchangeName") or "",
        "timezone": meta.get("exchangeTimezoneName"),
        "instrument": meta.get("instrumentType") or "",
    }


# ---------------------------------------------------------------- 编解码/合并

def choose_scale(bars, existing_scale=None):
    needed = (LOW_PRICE_SCALE
              if min(min(b[1:5]) for b in bars) < LOW_PRICE_THRESHOLD
              else PRICE_SCALE)
    return max(existing_scale or PRICE_SCALE, needed)


def encode_entry(bars, divs, scale):
    entry = {
        "d": [ymd_int(b[0]) for b in bars],
        "o": [round(b[1] * scale) for b in bars],
        "h": [round(b[2] * scale) for b in bars],
        "l": [round(b[3] * scale) for b in bars],
        "c": [round(b[4] * scale) for b in bars],
        "v": [b[5] for b in bars],
    }
    if divs:
        entry["div"] = [[ymd_int(d), amount] for d, amount in divs]
    return entry


def decode_entry(entry, scale):
    bars = []
    for i, ymd in enumerate(entry["d"]):
        bars.append((date.fromisoformat(ymd_text(ymd)),
                     entry["o"][i] / scale, entry["h"][i] / scale,
                     entry["l"][i] / scale, entry["c"][i] / scale,
                     entry["v"][i]))
    divs = [(date.fromisoformat(ymd_text(row[0])), float(row[1]))
            for row in entry.get("div") or []]
    return bars, divs


def merge_bars(existing, incoming, price_eps=0.0):
    """按日期合并：新抓覆盖同日期，已有日期永不删除。返回 (merged, 新增, 改动)。"""
    by_day = {b[0]: b for b in existing}
    added = changed = 0
    for bar in incoming:
        old = by_day.get(bar[0])
        if old is None:
            added += 1
        elif (any(abs(old[i] - bar[i]) > price_eps for i in range(1, 5))
              or old[5] != bar[5]):
            changed += 1
        by_day[bar[0]] = bar
    return [by_day[d] for d in sorted(by_day)], added, changed


def merge_divs(existing, incoming):
    by_day = {d: amount for d, amount in existing}
    for day, amount in incoming:
        by_day[day] = amount
    return sorted(by_day.items())


def overlap_ratio(existing, incoming):
    old = {b[0]: b[4] for b in existing}
    ratios = [b[4] / old[b[0]] for b in incoming
              if b[0] in old and old[b[0]] > 0]
    return statistics.median(ratios) if len(ratios) >= 5 else None


def incremental_scope(last_day, today):
    gap = (today - last_day).days
    if gap <= 25:
        return "1mo"
    if gap <= 150:
        return "6mo"
    return "max"


def truncate_bars(bars, years):
    """只保留末根往前 years 个日历年（与 worker standard 切片同口径）。"""
    if not bars or not years:
        return bars
    last = bars[-1][0]
    try:
        cutoff = last.replace(year=last.year - years)
    except ValueError:  # 2 月 29 日
        cutoff = last.replace(year=last.year - years, day=28)
    return [b for b in bars if b[0] >= cutoff]


def expected_latest_session(now=None):
    """多伦多时间预期最新已收盘交易日（不含节假日判断）。"""
    now = now or datetime.now(TORONTO)
    day = now.date()
    if day.weekday() >= 5 or now.hour < 17:
        day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


def fetch_and_merge(fetcher, symbol, existing_record, universe_entry,
                    full=False, years=5, today=None):
    """抓一只并与已有 varint 记录合并，返回 (record, meta, stats)。

    无已有/--full 用 range=<years>y；已有只补新根（1mo/6mo），重叠区
    收盘价系统性偏离 >0.2%（疑似拆股重调整）全量重抓该只。合并后
    截断到 years 年窗口。失败抛 ValueError。
    """
    today = today or datetime.now(TORONTO).date()
    existing_bars = decode_record(existing_record) if existing_record else []
    if full or not existing_bars:
        scope = f"{years}y"
    else:
        gap = (today - existing_bars[-1][0]).days
        scope = "1mo" if gap <= 25 else "6mo" if gap <= 150 else f"{years}y"
    got = fetcher.chart(symbol, scope)
    ratio = overlap_ratio(existing_bars, got["bars"]) if existing_bars else None
    refetched_full = False
    if ratio is not None and abs(ratio - 1) > 0.002 and scope != f"{years}y":
        full_got = fetcher.chart(symbol, f"{years}y")
        first_new = full_got["bars"][0][0]
        scaled_old = [(day, o * ratio, h * ratio, l * ratio, c * ratio,
                       None if v is None else round(v / ratio))
                      for day, o, h, l, c, v in existing_bars if day < first_new]
        merged, added, changed = merge_bars(scaled_old, full_got["bars"])
        got, refetched_full = full_got, True
    else:
        eps = 0.6 / existing_record["scale"] if existing_record else 0.0
        merged, added, changed = merge_bars(existing_bars, got["bars"],
                                            price_eps=eps)
    merged = truncate_bars(merged, years)
    currency = (got["currency"] or (existing_record or {}).get("currency")
                or universe_entry.get("currency"))
    record = encode_record(merged, currency,
                           scale=(existing_record or {}).get("scale"))
    meta = {"pools": universe_entry["pools"], "currency": currency,
            "n": record["n"], "first": record["first"],
            "last": record["last"], "scale": record["scale"]}
    stats = {"scope": scope, "added": added, "changed": changed,
             "excluded": got["excluded"], "refetchedFull": refetched_full}
    return record, meta, stats


# ---------------------------------------------------------------- 落盘

def _atomic_write_text(path, text):
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)
    return len(text.encode("utf-8"))


def _normalize_meta(symbol, meta):
    """两种格式的 index meta 统一为 varint 口径字段。"""
    if not isinstance(meta, dict) or not isinstance(meta.get("shard"), int):
        return None
    return {"shard": meta["shard"], "pools": meta.get("pools") or [],
            "currency": meta.get("currency"),
            "n": meta.get("n", meta.get("count")),
            "first": meta.get("first"), "last": meta.get("last"),
            "scale": meta.get("scale", PRICE_SCALE)}


def load_existing_meta(out_dir):
    """已有 index（任一格式）+ 未完成建库的 checkpoint meta（array 格式
    中断时 index 未写，checkpoint 里有 currency/scale，转换时需要）。"""
    metas = {}
    index_path = out_dir / "index.json"
    if index_path.is_file():
        try:
            doc = json.loads(index_path.read_text(encoding="utf-8"))
            for symbol, meta in (doc.get("symbols") or {}).items():
                normalized = _normalize_meta(symbol, meta)
                if normalized:
                    metas[symbol] = normalized
        except (OSError, ValueError):
            pass
    checkpoint_path = out_dir / CHECKPOINT_NAME
    if checkpoint_path.is_file():
        for line in checkpoint_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except ValueError:
                continue
            for symbol, meta in (row.get("metas") or {}).items():
                if symbol not in metas:
                    normalized = _normalize_meta(symbol, meta)
                    if normalized:
                        metas[symbol] = normalized
    return metas


def load_shard_records(out_dir, number, existing_meta, universe, years):
    """读一分片已有记录并统一为 varint record。

    array 列式（guanlan-history-v1）条目离线截断 years 年后转 varint，
    不重抓；varint 条目超出 years 窗口的同样截断重编码。
    返回 ({symbol: record}, converted_count)。
    """
    records = {}
    converted = 0
    for name in (f"shard-{number:03d}.json", f"shard-{number:02d}.json"):
        path = out_dir / name
        if not path.is_file():
            continue
        doc = json.loads(path.read_text(encoding="utf-8"))
        for symbol, entry in (doc.get("symbols") or {}).items():
            if symbol in records:
                continue
            meta = existing_meta.get(symbol) or {}
            if isinstance(entry.get("d"), str):  # varint
                last = date.fromisoformat(entry["last"])
                first = date.fromisoformat(entry["first"])
                try:
                    cutoff = last.replace(year=last.year - years)
                except ValueError:
                    cutoff = last.replace(year=last.year - years, day=28)
                if first >= cutoff:
                    records[symbol] = entry
                else:
                    bars = truncate_bars(decode_record(entry), years)
                    records[symbol] = encode_record(
                        bars, entry.get("currency"), scale=entry.get("scale"))
                    converted += 1
            elif isinstance(entry.get("d"), list):  # array 列式 -> varint
                bars, _divs = decode_entry(entry, meta.get("scale",
                                                           PRICE_SCALE))
                bars = truncate_bars(bars, years)
                currency = (meta.get("currency")
                            or (universe.get(symbol) or {}).get("currency"))
                records[symbol] = encode_record(bars, currency)
                converted += 1
        break  # 三位名优先，只读一个
    return records, converted


def run(out_dir=DEFAULT_OUT, pools=CORE_POOLS, full=False, workers=4,
        interval=0.12, limit=None, only_symbols=None, resume=True,
        years=5, reuse_fresh_existing=False):
    started = time.monotonic()
    universe, pool_meta = load_universe(pools=pools)
    full_universe = universe
    if only_symbols:
        universe = {s: universe.get(s, {"pools": [], "currency": None})
                    for s in only_symbols}
    todo = sorted(universe)
    if limit:
        todo = todo[:limit]
    if limit or only_symbols:
        print("警告：--limit/--symbols 为部分抓取，index 覆盖率只反映本次范围",
              flush=True)
    existing_meta = load_existing_meta(out_dir)
    shard_of_symbol = {
        s: (existing_meta[s]["shard"] if s in existing_meta else shard_of(s))
        for s in todo
    }
    by_shard = {}
    for symbol in todo:
        by_shard.setdefault(shard_of_symbol[symbol], []).append(symbol)

    out_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_path = out_dir / CHECKPOINT_NAME
    done_shards = {}
    if resume and checkpoint_path.exists():
        for line in checkpoint_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("format") != "varint-v1":
                continue  # 旧 array 建库 checkpoint 只作 meta 来源，不算完成
            if not row.get("metas") or \
                    (out_dir / f"shard-{row['shard']:03d}.json").is_file():
                done_shards[row["shard"]] = row
        if done_shards:
            print(f"checkpoint 恢复已完成分片 {sorted(done_shards)}", flush=True)
    # checkpoint 追加写：先清掉旧格式行，避免与新行混杂
    if checkpoint_path.exists():
        kept = [json.dumps(row, ensure_ascii=False)
                for row in done_shards.values()]
        checkpoint_path.write_text("\n".join(kept) + ("\n" if kept else ""),
                                   encoding="utf-8")

    fetcher = YahooFetcher(min_interval=interval)
    metas, failures = {}, []
    stats_tot = {"added": 0, "changed": 0, "excluded": 0,
                 "refetchedFull": 0, "reused": 0, "converted": 0}
    succeeded = completed_symbols = 0
    fresh_cutoff = expected_latest_session() - timedelta(days=4)

    touched_shards = set(by_shard)
    for symbol, meta in existing_meta.items():
        if symbol not in todo and meta["shard"] not in touched_shards:
            metas[symbol] = meta

    ckpt = open(checkpoint_path, "a", encoding="utf-8")
    try:
        for number in sorted(by_shard):
            symbols = by_shard[number]
            if number in done_shards:
                row = done_shards[number]
                metas.update(row["metas"])
                failures.extend(row["failures"])
                for key in stats_tot:
                    stats_tot[key] += row["stats"].get(key, 0)
                succeeded += row["succeeded"]
                completed_symbols += len(symbols)
                continue
            existing_records, converted = load_shard_records(
                out_dir, number, existing_meta, full_universe, years)
            records = {}
            shard_metas, shard_failures = {}, []
            shard_stats = {key: 0 for key in stats_tot}
            shard_stats["converted"] = converted
            shard_ok = 0
            for symbol, record in existing_records.items():
                if symbol not in symbols:  # 退市保留
                    records[symbol] = record
                    shard_metas[symbol] = {
                        "shard": number,
                        "pools": (existing_meta.get(symbol) or {}).get(
                            "pools", []),
                        "currency": record.get("currency"),
                        "n": record["n"], "first": record["first"],
                        "last": record["last"], "scale": record["scale"]}
            to_fetch = []
            for symbol in symbols:
                record = existing_records.get(symbol)
                if (reuse_fresh_existing and record and not full
                        and date.fromisoformat(record["last"]) >= fresh_cutoff):
                    records[symbol] = record
                    shard_metas[symbol] = {
                        "shard": number, "pools": universe[symbol]["pools"],
                        "currency": record.get("currency"),
                        "n": record["n"], "first": record["first"],
                        "last": record["last"], "scale": record["scale"]}
                    shard_ok += 1
                    shard_stats["reused"] += 1
                else:
                    to_fetch.append(symbol)
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = {
                    pool.submit(fetch_and_merge, fetcher, symbol,
                                existing_records.get(symbol),
                                universe[symbol], full, years): symbol
                    for symbol in to_fetch
                }
                for fut in as_completed(futures):
                    symbol = futures[fut]
                    try:
                        record, meta, stats = fut.result()
                    except Exception as exc:  # noqa: BLE001 - 逐只记录失败
                        shard_failures.append({
                            "symbol": symbol,
                            "pools": universe[symbol]["pools"],
                            "error": str(exc)[:200],
                            "hasExisting": symbol in existing_records,
                        })
                        if symbol in existing_records:
                            old = existing_records[symbol]
                            records[symbol] = old
                            shard_metas[symbol] = {
                                "shard": number,
                                "pools": universe[symbol]["pools"],
                                "currency": old.get("currency"),
                                "n": old["n"], "first": old["first"],
                                "last": old["last"], "scale": old["scale"]}
                        continue
                    records[symbol] = record
                    shard_metas[symbol] = {"shard": number, **meta}
                    shard_ok += 1
                    for key in ("added", "changed", "excluded",
                                "refetchedFull"):
                        shard_stats[key] += int(stats.get(key) or 0)
            shard_path = out_dir / f"shard-{number:03d}.json"
            if records:
                size = _atomic_write_text(shard_path,
                                          shard_text(number, records))
            else:
                shard_path.unlink(missing_ok=True)
                size = 0
            array_path = out_dir / f"shard-{number:02d}.json"
            if array_path != shard_path:
                array_path.unlink(missing_ok=True)  # 清理 array 格式旧分片
            metas.update(shard_metas)
            failures.extend(shard_failures)
            for key in stats_tot:
                stats_tot[key] += shard_stats[key]
            succeeded += shard_ok
            completed_symbols += len(symbols)
            ckpt.write(json.dumps(
                {"format": "varint-v1", "shard": number,
                 "metas": shard_metas, "failures": shard_failures,
                 "stats": shard_stats, "succeeded": shard_ok},
                ensure_ascii=False) + "\n")
            ckpt.flush()
            elapsed = time.monotonic() - started
            eta = (elapsed / max(completed_symbols, 1)
                   * (len(todo) - completed_symbols))
            print(f"shard-{number:03d} {completed_symbols}/{len(todo)} "
                  f"ok={succeeded} fail={len(failures)} "
                  f"reused={stats_tot['reused']} shardBytes={size} "
                  f"req={fetcher.requests} 429={fetcher.rate_limited} "
                  f"elapsed={elapsed:.0f}s eta~{eta:.0f}s", flush=True)
    finally:
        ckpt.close()

    failures.sort(key=lambda f: f["symbol"])
    shard_meta = []
    for path in sorted(out_dir.glob("shard-*.json")):
        number = int(path.stem.split("-")[1])
        members = [s for s, m in metas.items() if m["shard"] == number]
        shard_meta.append({
            "file": path.name, "shard": number, "symbols": len(members),
            "bars": sum(metas[s]["n"] for s in members),
            "bytes": path.stat().st_size,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest()[:16],
        })
    total_bars = sum(m["n"] for m in metas.values())
    total_bytes = sum(m["bytes"] for m in shard_meta)
    index = {
        "v": 1,
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "shardCount": max([SHARD_COUNT]
                          + [m["shard"] + 1 for m in metas.values()]),
        "years": years,
        "shards": shard_meta,
        "symbols": {s: metas[s] for s in sorted(metas)},
        # 以下为建库汇总（读取端忽略，daily 钩子保留）
        "pools": pool_meta,
        "universe": {
            "symbols": len(full_universe),
            "note": "代码清单以 free/data/scan-<pool>.json 为准"
                    "（records+failures）；本地 scan 数据日期可能旧，见 pools",
        },
        "coverage": {
            "stored": len(metas),
            "inUniverseStored": sum(1 for s in metas if s in full_universe),
            "retainedNotInUniverse": sum(1 for s in metas
                                         if s not in full_universe),
            "failedNoData": sum(1 for f in failures if not f["hasExisting"]),
            "failedKeptExisting": sum(1 for f in failures if f["hasExisting"]),
            "underTwoYears": sum(1 for m in metas.values() if m["n"] < 504),
        },
        "totals": {
            "bars": total_bars,
            "shards": len(shard_meta),
            "shardBytes": total_bytes,
            "maxShardBytes": max((m["bytes"] for m in shard_meta), default=0),
            "bytesPerBar": round(total_bytes / total_bars, 2)
            if total_bars else None,
        },
        "run": {
            "mode": "full" if full else "incremental",
            "years": years,
            "attempted": len(todo),
            "succeeded": succeeded,
            "failed": len(failures),
            "requests": fetcher.requests,
            "rateLimited": fetcher.rate_limited,
            "downloadedBytes": fetcher.bytes_downloaded,
            "elapsedSeconds": round(time.monotonic() - started, 1),
            "workers": workers, "intervalSeconds": interval,
            **stats_tot,
        },
        "failures": failures,
    }
    index_bytes = _atomic_write_text(
        out_dir / "index.json",
        json.dumps(index, ensure_ascii=False, allow_nan=False,
                   separators=(",", ":")) + "\n")
    index["totals"]["indexBytes"] = index_bytes
    checkpoint_path.unlink(missing_ok=True)
    return index


def verify(out_dir=DEFAULT_OUT):
    """逐分片解码 varint 记录并与 index 对照，返回汇总。"""
    index = json.loads((out_dir / "index.json").read_text(encoding="utf-8"))
    problems = []
    if index.get("v") != 1:
        problems.append("index v 不合法（应为 varint v1）")
    seen = {}
    total_bars = 0
    for path in sorted(out_dir.glob("shard-*.json")):
        doc = json.loads(path.read_text(encoding="utf-8"))
        if doc.get("v") != 1:
            problems.append(f"{path.name} 不是 varint v1 分片")
            continue
        for symbol, record in (doc.get("symbols") or {}).items():
            if symbol in seen:
                problems.append(f"{symbol} 出现在多个分片")
            seen[symbol] = doc.get("shard")
            try:
                bars = decode_record(record)
            except (ValueError, KeyError) as exc:
                problems.append(f"{symbol}: {exc}")
                continue
            total_bars += len(bars)
            meta = (index.get("symbols") or {}).get(symbol)
            if not meta or meta.get("shard") != doc.get("shard") \
                    or meta.get("n") != record["n"] \
                    or meta.get("first") != record["first"] \
                    or meta.get("last") != record["last"] \
                    or meta.get("scale") != record["scale"]:
                problems.append(f"{symbol} index 元数据与分片不一致")
            eps = 1.5 / record["scale"]
            for day, o, h, l, c, v in bars:
                if h + eps < max(o, c) or l - eps > min(o, c) \
                        or min(o, h, l, c) <= 0 \
                        or (v is not None and v < 0):
                    problems.append(f"{symbol} {day} OHLCV 不合法")
                    break
    if set(index.get("symbols") or {}) != set(seen):
        problems.append("index symbols 与分片 symbols 不一致")
    if total_bars != (index.get("totals") or {}).get("bars"):
        problems.append(f"总根数不一致 {total_bars}")
    shard_bytes = sum(p.stat().st_size for p in out_dir.glob("shard-*.json"))
    if shard_bytes != (index.get("totals") or {}).get("shardBytes"):
        problems.append("分片总字节与 index 不一致")
    return {"symbols": len(seen), "bars": total_bars,
            "shards": len(list(out_dir.glob("shard-*.json"))),
            "shardBytes": shard_bytes,
            "maxShardBytes": max((p.stat().st_size
                                  for p in out_dir.glob("shard-*.json")),
                                 default=0),
            "problems": problems[:50], "problemCount": len(problems)}


# ------------------------------------------------- varint 编解码（定版）
# README 兼容节的 varint 紧凑格式即本脚本产出格式；daily 钩子按文件
# 路径加载本模块借用 encode_record/decode_record 只补新根。

_VARINT_ALPHABET = ("ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                    "abcdefghijklmnopqrstuvwxyz0123456789-_")
_VARINT_INDEX = {ch: i for i, ch in enumerate(_VARINT_ALPHABET)}


def _enc_u(n, out):
    while True:
        digit = n & 31
        n >>= 5
        if n:
            out.append(_VARINT_ALPHABET[digit + 32])
        else:
            out.append(_VARINT_ALPHABET[digit])
            return


def _enc_s(n, out):
    _enc_u((n << 1) if n >= 0 else ((-n << 1) - 1), out)


def _dec_all(text, signed=False):
    values, acc, shift = [], 0, 0
    for ch in text:
        idx = _VARINT_INDEX.get(ch)
        if idx is None:
            raise ValueError(f"非法编码字符 {ch!r}")
        acc |= (idx & 31) << shift
        if idx >= 32:
            shift += 5
            continue
        if signed:
            values.append((acc >> 1) if acc % 2 == 0 else -((acc + 1) >> 1))
        else:
            values.append(acc)
        acc = shift = 0
    if shift:
        raise ValueError("varint 字符串截断")
    return values


def encode_record(bars, currency, scale=None):
    """varint 兼容记录：scale 按最低收盘自适应 100/1000/10000，只变细。"""
    if not bars:
        raise ValueError("无 bar 不能编码")
    min_close = min(b[4] for b in bars)
    needed = 100 if min_close >= 5 else 1000 if min_close >= 0.5 else 10000
    scale = max(scale or 0, needed)
    cols = {k: [] for k in "dcohlv"}
    prev_day = prev_close_i = None
    for day, o, h, l, c, v in bars:
        ordinal = day.toordinal()
        if prev_day is not None:
            _enc_u(ordinal - prev_day, cols["d"])
        ci, oi, hi, li = (max(round(x * scale), 1) for x in (c, o, h, l))
        _enc_s(ci if prev_close_i is None else ci - prev_close_i, cols["c"])
        _enc_s(oi - ci, cols["o"])
        _enc_u(max(hi - ci, 0), cols["h"])
        _enc_u(max(ci - li, 0), cols["l"])
        _enc_u(0 if v is None else int(v) + 1, cols["v"])
        prev_day, prev_close_i = ordinal, ci
    return {"scale": scale, "currency": currency, "n": len(bars),
            "first": bars[0][0].isoformat(), "last": bars[-1][0].isoformat(),
            **{k: "".join(cols[k]) for k in "dcohlv"}}


def decode_record(record):
    scale, n = record["scale"], record["n"]
    deltas = _dec_all(record["d"])
    closes = _dec_all(record["c"], signed=True)
    opens = _dec_all(record["o"], signed=True)
    highs, lows = _dec_all(record["h"]), _dec_all(record["l"])
    volumes = _dec_all(record["v"])
    if not (len(deltas) == n - 1 and len(closes) == len(opens)
            == len(highs) == len(lows) == len(volumes) == n):
        raise ValueError("varint 记录列长度与 n 不一致")
    bars = []
    ordinal = date.fromisoformat(record["first"]).toordinal()
    close_i = 0
    for i in range(n):
        if i:
            ordinal += deltas[i - 1]
            close_i += closes[i]
        else:
            close_i = closes[0]
        bars.append((date.fromordinal(ordinal),
                     (close_i + opens[i]) / scale,
                     (close_i + highs[i]) / scale,
                     (close_i - lows[i]) / scale,
                     close_i / scale,
                     None if volumes[i] == 0 else volumes[i] - 1))
    if bars and bars[-1][0].isoformat() != record["last"]:
        raise ValueError("varint 末根日期与 last 不一致")
    return bars


def shard_text(shard_idx, symbols_records):
    """varint 兼容分片文本（一只一行，仍为合法 JSON）。"""
    lines = [f'{{"v":1,"shard":{shard_idx},"symbols":{{']
    items = sorted(symbols_records.items())
    for i, (symbol, record) in enumerate(items):
        comma = "," if i < len(items) - 1 else ""
        lines.append(json.dumps(symbol, ensure_ascii=False) + ":"
                     + json.dumps(record, ensure_ascii=False,
                                  separators=(",", ":")) + comma)
    lines.append("}}")
    return "\n".join(lines) + "\n"


def self_test():
    bars = [
        (date(2026, 12, 10), 100.01, 101.5, 99.9, 101.0, 1234567),
        (date(2026, 12, 11), 101.0, 102.0, 100.5, 100.75, None),
        (date(2026, 12, 14), 0.04321, 0.045, 0.042, 0.04444, 999),
    ]
    scale = choose_scale(bars)
    assert scale == LOW_PRICE_SCALE
    entry = encode_entry(bars, [(date(2026, 11, 13), 0.26)], scale)
    assert entry["d"] == [20261210, 20261211, 20261214]
    assert entry["v"][1] is None and entry["div"] == [[20261113, 0.26]]
    back, divs = decode_entry(entry, scale)
    assert [b[0] for b in back] == [b[0] for b in bars]
    assert abs(back[2][4] - 0.04444) < 1e-9 and divs[0][1] == 0.26
    assert choose_scale(bars[:2]) == PRICE_SCALE
    merged, added, changed = merge_bars(
        bars[:2], [(date(2026, 12, 11), 101.0, 102.0, 100.5, 100.8, 5),
                   bars[2]])
    assert (added, changed, len(merged)) == (1, 1, 3)
    assert merge_divs([(date(2026, 8, 14), 0.26)],
                      [(date(2026, 8, 14), 0.27),
                       (date(2026, 11, 13), 0.27)]) == [
        (date(2026, 8, 14), 0.27), (date(2026, 11, 13), 0.27)]
    assert truncate_bars(bars, 5) == bars
    old = [(date(2020, 1, 2), 1.0, 1.0, 1.0, 1.0, 1)] + bars
    assert truncate_bars(old, 5) == bars
    rec = encode_record(bars, "USD")
    assert decode_record(rec)[1][5] is None
    assert 0 <= shard_of("RY.TO") < SHARD_COUNT
    print("self-test ok")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--full", action="store_true",
                        help="全部 range=<years>y 重抓（默认增量补新根）")
    parser.add_argument("--years", type=int, default=5,
                        help="历史深度年数（默认 5）")
    parser.add_argument("--reuse-fresh-existing", action="store_true",
                        help="已有记录末根够新时直接复用跳过抓取"
                             "（array 分片离线转换复用）")
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--interval", type=float, default=0.05,
                        help="全局请求最小间隔秒")
    parser.add_argument("--limit", type=int, default=None,
                        help="只抓前 N 只（冒烟测试）")
    parser.add_argument("--symbols", default=None,
                        help="逗号分隔代码，只抓这些")
    parser.add_argument("--pools", default=None,
                        help="逗号分隔池名（默认核心池；全市场加 all_us,all_ca）")
    parser.add_argument("--no-resume", action="store_true",
                        help="忽略 checkpoint")
    parser.add_argument("--verify", action="store_true",
                        help="只按 README 校验已有分片与 index")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)
    if args.self_test:
        self_test()
        return 0
    if args.verify:
        result = verify(args.out)
        print(json.dumps(result, ensure_ascii=False, indent=1))
        return 1 if result["problems"] else 0
    only = ([s.strip().upper() for s in args.symbols.split(",") if s.strip()]
            if args.symbols else None)
    pools = ([p.strip() for p in args.pools.split(",") if p.strip()]
             if args.pools else CORE_POOLS)
    index = run(out_dir=args.out, pools=pools, full=args.full,
                workers=args.workers,
                interval=args.interval, limit=args.limit, only_symbols=only,
                resume=not args.no_resume, years=args.years,
                reuse_fresh_existing=args.reuse_fresh_existing)
    print(json.dumps({"coverage": index["coverage"], "totals": index["totals"],
                      "run": index["run"], "failures": index["failures"]},
                     ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())

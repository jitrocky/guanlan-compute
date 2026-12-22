#!/usr/bin/env python3
"""Mackenzie FuturePath 净值 Yahoo 备用源。

官网 mackenzieinvestments.com 对数据中心 IP 返回 Cloudflare 人机挑战
（403 + Cf-Mitigated: challenge + "Just a moment..."），GitHub Actions 与
本机均被拦，换 UA/Referer 无效。Yahoo Finance 收录全部 58 个
FuturePath 系列（PA/PH），净值与官网种子逐日吻合（2026-12-12 实测
58/58 映射验证通过）。本模块在官网下载失败时兜底：

- 只写入 chart 接口带明确时间戳的净值点，不用 meta.regularMarketPrice
  （其对应日期不明确，实测滞后约 1 个交易日，猜日期会写错日）。
- 写入前与库中已有净值做重叠校验：近 6 个月重叠点须 >=5 且全部
  4 位小数吻合，否则整只跳过并记录，防止映射漂移写错基金。
- INSERT OR IGNORE：官网已入库的值永不被 Yahoo 覆盖。
- Yahoo 图表偶有缺日（None，如 2026-11-23~25、12-08/10/11），
  缺日不补造，下一轮有数据再续；新鲜度通常滞后官网 1~2 个交易日。
"""
import json
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

# MFC 代码 -> Yahoo 基金代码（Series PA/PH，FE 购买选项）。
# 2026-12-12 以 fund-data 种子近 60 日净值逐只验证：重叠点全部吻合。
YAHOO_SYMBOLS = {
    "MFC13600": "MHZSX", "MFC13603": "MHZTX", "MFC13606": "MHZWX",
    "MFC13609": "MHZYX", "MFC13612": "MIAMX", "MFC13615": "MIANX",
    "MFC13618": "MIBHX", "MFC13621": "MIBJX", "MFC13624": "MFKRX",
    "MFC13627": "MFKTX", "MFC13630": "MFKNX", "MFC13633": "MFKPX",
    "MFC13636": "MFKVX", "MFC13639": "MIEEX", "MFC13642": "MICNX",
    "MFC13645": "MICQX", "MFC13648": "MICWX", "MFC13651": "MICZX",
    "MFC13654": "MIBOX", "MFC13657": "MIBPX", "MFC13660": "MIBQX",
    "MFC13663": "MIBSX", "MFC13666": "MHZUX", "MFC13669": "MHZVX",
    "MFC13672": "MHZQX", "MFC13675": "MHZRX", "MFC13678": "MHZZX",
    "MFC13681": "MIADX", "MFC13684": "MIBMX", "MFC13687": "MIBNX",
    "MFC13690": "MIBUX", "MFC13693": "MIBVX", "MFC13696": "MIAEX",
    "MFC13699": "MIAFX", "MFC13702": "MICLX", "MFC13705": "MICMX",
    "MFC13708": "MICUX", "MFC13711": "MICVX", "MFC13714": "MIBWX",
    "MFC13717": "MIBZX", "MFC13720": "MICEX", "MFC13723": "MICJX",
    "MFC13726": "MIDDX", "MFC13729": "MIDEX", "MFC13732": "MFKBX",
    "MFC13735": "MFKDX", "MFC13738": "MIDPX", "MFC13741": "MFKHX",
    "MFC13754": "MIFEX", "MFC13757": "MIFFX", "MFC13760": "MIFGX",
    "MFC13763": "MIFHX", "MFC13774": "MIJSX", "MFC13777": "MIJVX",
    "MFC13800": "MRZRX", "MFC13803": "MLKWX", "MFC13807": "MUPDX",
    "MFC13810": "MLLDX",
}

HOSTS = ("query1.finance.yahoo.com", "query2.finance.yahoo.com")
HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) "
                   "Chrome/131.0.0.0 Safari/537.36"),
    "Accept": "application/json",
}
_lock = threading.Lock()
_last_request = 0.0


def _throttle(min_interval=0.12):
    global _last_request
    with _lock:
        wait = _last_request + min_interval - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        _last_request = time.monotonic()


def fetch_chart(symbol, range_="6mo", timeout=25):
    """返回 {date: nav(4dp)}；失败抛异常（调用方记录）。"""
    last_exc = None
    for attempt, host in enumerate(HOSTS):
        _throttle()
        url = (f"https://{host}/v8/finance/chart/{symbol}"
               f"?range={range_}&interval=1d")
        try:
            req = Request(url, headers=HEADERS)
            with urlopen(req, timeout=timeout) as resp:
                data = json.load(resp)
            result = (data.get("chart") or {}).get("result")
            if not result:
                err = (data.get("chart") or {}).get("error") or {}
                raise ValueError(f"Yahoo chart 无数据 {symbol}: {err}")
            res = result[0]
            closes = res["indicators"]["quote"][0]["close"]
            points = {}
            for ts, close in zip(res.get("timestamp") or [], closes):
                if close is None:
                    continue
                day = datetime.fromtimestamp(
                    ts, timezone.utc).date().isoformat()
                value = round(float(close), 4)
                if value <= 0:
                    raise ValueError(f"Yahoo 净值非正 {symbol} {day} {close}")
                points[day] = value
            if not points:
                raise ValueError(f"Yahoo chart 全为空 {symbol}")
            return points
        except (HTTPError, URLError, TimeoutError, ValueError,
                KeyError, IndexError, TypeError) as exc:
            last_exc = exc
            if attempt == 0:
                time.sleep(1.0)
    raise last_exc


def update_from_yahoo(db_path, codes=None, workers=4, fetch=fetch_chart):
    """把 Yahoo 净值增量写入 daily_nav。返回汇总 dict，单只失败不中断。"""
    db_path = Path(db_path)
    codes = sorted(codes or YAHOO_SYMBOLS)
    con = sqlite3.connect(db_path, timeout=30)
    con.execute("PRAGMA foreign_keys=ON")
    existing = {}
    currencies = {}
    try:
        for code, day, currency, nav in con.execute(
                "SELECT fund_code, nav_date, currency, nav FROM daily_nav"):
            existing.setdefault(code, {})[day] = float(nav)
            currencies[code] = currency
        fund_rows = {r[0] for r in con.execute("SELECT fund_code FROM funds")}
    finally:
        con.close()

    def work(code):
        symbol = YAHOO_SYMBOLS.get(code)
        if not symbol:
            return code, None, f"{code} 无 Yahoo 映射"
        if code not in fund_rows or code not in currencies:
            return code, None, f"{code} 库中无基金记录，跳过 Yahoo 兜底"
        try:
            points = fetch(symbol)
        except Exception as exc:  # noqa: BLE001
            return code, None, f"{code}({symbol}) Yahoo 抓取失败: {exc}"
        seed = existing.get(code, {})
        common = [d for d in points if d in seed]
        matched = sum(1 for d in common
                      if abs(points[d] - seed[d]) < 0.00005)
        if len(common) < 5 or matched != len(common):
            return code, None, (
                f"{code}({symbol}) 重叠校验未过: common={len(common)} "
                f"match={matched}，整只跳过")
        new_points = {d: v for d, v in points.items() if d not in seed}
        return code, {
            "symbol": symbol, "points": new_points,
            "latest": max(points), "latestNav": points[max(points)],
            "overlap": len(common),
        }, None

    summary = {"source": "yahoo", "checked": 0, "updated": [],
               "addedBars": 0, "errors": [], "latestDate": None}
    results = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(work, c): c for c in codes}
        for future in as_completed(futures):
            code, info, error = future.result()
            summary["checked"] += 1
            if error:
                summary["errors"].append(error)
            elif info:
                results[code] = info

    con = sqlite3.connect(db_path, timeout=30)
    try:
        with con:
            for code, info in sorted(results.items()):
                currency = currencies[code]
                added = 0
                for day, value in sorted(info["points"].items()):
                    cur = con.execute(
                        "INSERT OR IGNORE INTO daily_nav VALUES "
                        "(?,?,?,?,?,NULL,NULL,NULL)",
                        (code, day, currency, f"{value:.4f}",
                         int(round(value * 10000))))
                    added += cur.rowcount
                if added:
                    summary["updated"].append(code)
                    summary["addedBars"] += added
                if (summary["latestDate"] is None
                        or info["latest"] > summary["latestDate"]):
                    summary["latestDate"] = info["latest"]
    finally:
        con.close()
    summary["updatedCount"] = len(summary["updated"])
    return summary


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser(description="Yahoo 备用源更新基金净值")
    p.add_argument("db", help="mackenzie_nav.sqlite3 路径")
    p.add_argument("--codes", help="逗号分隔 MFC 代码，默认全部 58 只")
    a = p.parse_args()
    codes = a.codes.split(",") if a.codes else None
    print(json.dumps(update_from_yahoo(a.db, codes),
                     ensure_ascii=False, indent=2))

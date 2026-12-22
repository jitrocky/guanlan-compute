#!/usr/bin/env python3
"""基金净值增量更新（TMX Money）：历史文件冻结，只写增量文件。

存储结构（free/fund-data/）：
- <SYM>.json        历史文件，冻结不动（base_last_date 之前的净值）
- incremental.json  增量文件：每只基金 base_last_date 之后的新 bars
                    （含对历史日期的修正覆盖），页面读取时合并
- index.json        基金目录，last_date/count 为合并后口径

防漏：以全部基金日期的并集为交易日历，核对每只基金在
(base_last_date, last_date] 内每个交易日都有净值；缺日先扩大
窗口补抓一次，仍缺则整批不写、退出码非零（核对不过不推）。

用法：python3 scripts/fund_incremental.py [--today YYYY-MM-DD]
成功输出 JSON 摘要；推送只需 incremental.json + index.json 两个小文件。
"""
import argparse
import datetime
import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FUND_DIR = ROOT / "free" / "fund-data"
INC_PATH = FUND_DIR / "incremental.json"
INDEX_PATH = FUND_DIR / "index.json"
TMX = "https://app-money.tmx.com/graphql"


def tmx_query(query):
    req = urllib.request.Request(
        TMX,
        data=json.dumps({"query": query}).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"},
    )
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def fetch_bars(sym, frm, to):
    q = ('query{getChartDataBySymbol(symbol:"%s",freq:"day",'
         'fromDate:"%s",toDate:"%s"){dateTime close}}' % (sym, frm, to))
    rows = tmx_query(q)["data"]["getChartDataBySymbol"]
    if rows is None:
        raise ValueError("TMX 返回 null")
    return {row["dateTime"][:10]: row["close"]
            for row in rows if row.get("close") is not None}


def fetch_distributions(sym):
    q = ('query{getDividendsForSymbol(symbol:"%s")'
         '{dividends{exDate payableDate amount currency}}}' % sym)
    data = tmx_query(q)["data"]["getDividendsForSymbol"]
    divs = (data or {}).get("dividends") or []
    return [{"exDate": d["exDate"][:10],
             "payableDate": (d.get("payableDate") or "")[:10],
             "amount": d["amount"], "currency": d.get("currency") or "CAD"}
            for d in divs if d.get("exDate")]


def load_state():
    index = json.loads(INDEX_PATH.read_text(encoding="utf-8"))
    if INC_PATH.exists():
        inc = json.loads(INC_PATH.read_text(encoding="utf-8"))
    else:
        inc = {"funds": {}}
    return index, inc


def fund_state(entry, inc):
    """返回 (base_last_date, 已有增量 bars dict, 当前 last_date)。"""
    sym = entry["symbol"]
    rec = inc["funds"].get(sym) or {}
    bars = {b["time"]: b["close"] for b in rec.get("bars", [])}
    base = rec.get("base_last_date")
    if base is None:
        # 首次建增量：历史文件当前 last_date 即冻结基线
        hist = json.loads((FUND_DIR / f"{sym}.json").read_text(encoding="utf-8"))
        base = hist["last_date"]
    last = max([base] + list(bars))
    return base, bars, last


def verify(index, inc):
    """并集交易日历连续性核对，返回缺口列表 [(symbol, [dates])]。"""
    states = {}
    calendar = set()
    for entry in index:
        base, bars, last = fund_state(entry, inc)
        states[entry["symbol"]] = (base, bars, last)
        calendar.update(d for d in bars if d > base)
    gaps = []
    for sym, (base, bars, last) in states.items():
        missing = sorted(d for d in calendar if base < d <= last and d not in bars)
        if missing:
            gaps.append((sym, missing))
    return gaps


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--today", default=datetime.date.today().isoformat())
    ap.add_argument("--verify-only", action="store_true")
    args = ap.parse_args()
    today = datetime.date.fromisoformat(args.today)
    index, inc = load_state()

    if args.verify_only:
        gaps = verify(index, inc)
        print(json.dumps({"gaps": gaps, "funds": len(index)}, ensure_ascii=False))
        return 1 if gaps else 0

    # 抓取：每只从其当前 last_date 前 14 天起（重叠区用于修正覆盖）
    fetched, failures = {}, []
    for i, entry in enumerate(index):
        sym = entry["symbol"]
        _, _, last = fund_state(entry, inc)
        frm = (datetime.date.fromisoformat(last) - datetime.timedelta(days=14)).isoformat()
        for attempt in range(2):
            try:
                fetched[sym] = fetch_bars(sym, frm, args.today)
                break
            except Exception as exc:  # noqa: BLE001
                if attempt == 0:
                    time.sleep(2)
                else:
                    failures.append([sym, str(exc)[:200]])
        if i < len(index) - 1:
            time.sleep(2.1)
    if failures:
        print(json.dumps({"error": "抓取失败，整批不写", "failures": failures},
                         ensure_ascii=False))
        return 1

    # 合并进增量（只收 base 之后的新日 + 重叠区修正）
    changed = []
    for entry in index:
        sym = entry["symbol"]
        base, bars, _ = fund_state(entry, inc)
        rec = inc["funds"].setdefault(sym, {"base_last_date": base, "bars": []})
        new_bars = dict(bars)
        for d, close in fetched[sym].items():
            if d > base and new_bars.get(d) != close:
                new_bars[d] = close
            elif d <= base:
                # 历史日期修正：与历史文件比对，不同才存覆盖
                hist = json.loads((FUND_DIR / f"{sym}.json").read_text(encoding="utf-8"))
                hist_map = {b["time"]: b["close"] for b in hist["bars"]}
                if d in hist_map and hist_map[d] != close and new_bars.get(d) != close:
                    new_bars[d] = close
        if new_bars != bars:
            changed.append(sym)
        rec["base_last_date"] = base
        rec["bars"] = [{"time": d, "close": new_bars[d], "complete": True}
                       for d in sorted(new_bars)]
        rec["last_date"] = max([base] + list(new_bars))

    # 防漏核对：缺日扩大窗口补抓一次，仍缺整批不写
    gaps = verify(index, inc)
    if gaps:
        for sym, missing in gaps:
            try:
                frm = (datetime.date.fromisoformat(missing[0])
                       - datetime.timedelta(days=7)).isoformat()
                extra = fetch_bars(sym, frm, args.today)
            except Exception:  # noqa: BLE001
                extra = {}
            rec = inc["funds"][sym]
            bars = {b["time"]: b["close"] for b in rec["bars"]}
            for d in missing:
                if d in extra:
                    bars[d] = extra[d]
            rec["bars"] = [{"time": d, "close": bars[d], "complete": True}
                           for d in sorted(bars)]
            rec["last_date"] = max([rec["base_last_date"]] + list(bars))
            time.sleep(2.1)
        gaps = verify(index, inc)
        if gaps:
            print(json.dumps({"error": "日期不连续，整批不写", "gaps": gaps},
                             ensure_ascii=False))
            return 1

    # 周一刷新分红：与历史文件不同才存进增量
    if today.weekday() == 0:
        for entry in index:
            sym = entry["symbol"]
            try:
                divs = fetch_distributions(sym)
            except Exception:  # noqa: BLE001
                divs = None
            if divs:
                hist = json.loads((FUND_DIR / f"{sym}.json").read_text(encoding="utf-8"))
                if divs != hist.get("distributions"):
                    inc["funds"][sym]["distributions"] = divs
                    if sym not in changed:
                        changed.append(sym)
            time.sleep(2.1)

    # index 同步合并后 last_date/count
    for entry in index:
        sym = entry["symbol"]
        rec = inc["funds"][sym]
        hist = json.loads((FUND_DIR / f"{sym}.json").read_text(encoding="utf-8"))
        merged_dates = {b["time"] for b in hist["bars"]} | {b["time"] for b in rec["bars"]}
        entry["last_date"] = max(merged_dates)
        entry["count"] = len(merged_dates)
        entry["first_date"] = min(merged_dates)

    inc["generatedAt"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    inc["note"] = "增量净值：历史文件冻结于各基金 base_last_date，页面合并历史+增量；防漏核对通过才写入。"
    INC_PATH.write_text(json.dumps(inc, ensure_ascii=False), encoding="utf-8")
    INDEX_PATH.write_text(json.dumps(index, ensure_ascii=False), encoding="utf-8")
    latest = {}
    for entry in index:
        fam = "MFC" if entry["symbol"].startswith("MFC") else "AGF"
        latest[fam] = max(latest.get(fam, ""), entry["last_date"])
    print(json.dumps({"changed": changed, "latest": latest,
                      "incrementalBytes": INC_PATH.stat().st_size,
                      "indexBytes": INDEX_PATH.stat().st_size},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())

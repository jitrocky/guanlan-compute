"""Free-source market adapter; never substitutes generated prices for real data."""
import copy
from datetime import datetime, timezone, timedelta
import json
import math
from pathlib import Path
import re
import threading
import time
from urllib.parse import quote
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo
from markets import MARKET_LIST, market_for_symbol, exchange_symbol
from canada_search import canadian_search

ROOT = Path(__file__).resolve().parent
LOCK = threading.Lock()
SYMBOL_RE = re.compile(r'[A-Z0-9^][A-Z0-9.^=\-]{0,39}\Z')
# Directory examples, not assertions about upstream availability.
EXAMPLES = [
    ('AAPL','Apple · 苹果','美国'),('MSFT','Microsoft · 微软','美国'),
    ('NVDA','NVIDIA · 英伟达','美国'),('TSLA','Tesla · 特斯拉','美国'),
    ('SPY','SPDR 标普 500 ETF','美国'),('QQQ','Invesco 纳斯达克 100 ETF','美国'),
    ('VOO','Vanguard 标普 500 ETF','美国'),('RY.TO','Royal Bank · 加拿大皇家银行','加拿大'),
    ('SHOP.TO','Shopify','加拿大'),('0700.HK','腾讯 Tencent','香港'),
    ('9988.HK','阿里巴巴 Alibaba','香港'),('600519.SS','贵州茅台','上海'),
    ('000001.SZ','平安银行','深圳'),('7203.T','丰田 Toyota','日本'),
    ('SAP.DE','SAP','德国'),('ASML.AS','ASML 阿斯麦','荷兰'),
    ('^GSPC','S&P 500 标普 500 指数','指数'),('^IXIC','Nasdaq 纳斯达克综合指数','指数'),
    ('BTC-USD','Bitcoin 比特币','加密货币'),('ETH-USD','Ethereum 以太坊','加密货币'),
    ('EURUSD=X','欧元 / 美元','外汇'),('CAD=X','美元 / 加元','外汇'),
    ('GC=F','Gold 黄金期货近月','商品期货'),('CL=F','WTI 原油期货近月','商品期货'),
]
for m in MARKET_LIST:
    if not any(x[0] == m['example'] for x in EXAMPLES):
        EXAMPLES.append((m['example'], m['name']+'市场示例', m['name']))


def validate_symbol(symbol):
    symbol = exchange_symbol(symbol)
    if not SYMBOL_RE.fullmatch(symbol):
        raise ValueError('代码不合法，例如 AAPL、0700.HK、BTC-USD、EURUSD=X')
    return symbol


def fetch_json(url):
    req = Request(url, headers={'User-Agent': 'Mozilla/5.0', 'Accept': 'application/json'})
    with urlopen(req, timeout=18) as r:
        raw = r.read(12 * 1024 * 1024 + 1)
    if len(raw) > 12 * 1024 * 1024: raise ValueError('来源响应过大')
    return json.loads(raw)


def epoch_datetime(stamp,zone=timezone.utc):
    return (datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(seconds=stamp)).astimezone(zone)

def normalize(payload, symbol, allow_partial=False, snapshot_at=None):
    try:
        chart = payload['chart']
        if chart.get('error'): raise ValueError(str(chart['error']))
        r = chart['result'][0]
        meta = r['meta']
        if str(meta.get('symbol','')).upper() != symbol: raise ValueError('来源证券代码不匹配')
        if meta.get('dataGranularity','1d')!='1d':raise ValueError('来源返回非日线，拒绝用于交易日研究')
        zone_name = meta['exchangeTimezoneName']
        zone = ZoneInfo(zone_name)
        stamps = r['timestamp']
        q = r['indicators']['quote'][0]
        if not stamps or any(len(q[k]) != len(stamps) for k in ('open','high','low','close')):
            raise ValueError('来源价格字段不完整')
        now = time.time()
        snapshot_at = now if snapshot_at is None else snapshot_at
        session_end = meta.get('currentTradingPeriod',{}).get('regular',{}).get('end')
        session_start = meta.get('currentTradingPeriod',{}).get('regular',{}).get('start')
        bars, seen, excluded = [], set(), []
        source_latest_date=max(epoch_datetime(t,zone).date().isoformat() for t in stamps)
        for i, stamp in enumerate(stamps):
            dt = epoch_datetime(stamp, zone)
            day = dt.date().isoformat()
            prices = [q[k][i] for k in ('open','high','low','close')]
            if all(x is None for x in prices):
                excluded.append(day)
                continue
            if any(not isinstance(x,(int,float)) or isinstance(x,bool) or not math.isfinite(x) for x in prices):
                if allow_partial:
                    excluded.append(day)
                    continue
                raise ValueError('来源存在缺失或非有限 OHLC 价格')
            o,h,l,c = prices
            if l > min(o,c) or h < max(o,c) or h < l:
                if allow_partial:
                    excluded.append(day)
                    continue
                raise ValueError('来源 OHLC 高低范围不合法')
            if day in seen: raise ValueError('来源存在重复交易日期')
            if stamp > now + 86400: raise ValueError('来源存在未来行情')
            seen.add(day)
            volumes = q.get('volume',[])
            v = volumes[i] if i < len(volumes) else None
            if v is not None and (not isinstance(v,(float,int)) or not math.isfinite(v) or v < 0):
                raise ValueError('来源成交量不合法')
            today = datetime.fromtimestamp(snapshot_at,zone).date().isoformat()
            # Never infer a final close for today's bar from wall-clock alone.
            complete = True if day < today else None
            if day == today and session_start and session_end:
                session_day = datetime.fromtimestamp(session_start,zone).date().isoformat()
                if session_day == day: complete = snapshot_at >= session_end + 900
            if day > datetime.fromtimestamp(now,zone).date().isoformat(): raise ValueError('来源存在未来交易日')
            bars.append(dict(time=day,open=o,high=h,low=l,close=c,volume=v,complete=complete))
        if not bars: raise ValueError('来源没有可用行情')
        bars.sort(key=lambda b:b['time'])
        market = market_for_symbol(symbol)
        return dict(symbol=symbol, name=meta.get('longName') or meta.get('shortName') or symbol,
                    exchange=meta.get('fullExchangeName') or meta.get('exchangeName') or market['name'],
                    currency=meta.get('currency','—'), timezone=zone_name,
                    weekStart=market.get('weekStartDay',1), bars=bars, source='Yahoo Finance',
                    basis='源 OHLC（不使用 Adj Close；非总回报序列）',
                    quality='incomplete' if excluded else 'valid',excluded_dates=excluded,
                    source_latest_date=source_latest_date,
                    actions=(r.get('events') or {}),
                    delay=meta.get('exchangeDataDelayedBy'), instrument=meta.get('instrumentType',''))
    except (KeyError,IndexError,TypeError,OverflowError) as exc:
        raise ValueError('行情响应结构不完整') from exc


def cached_history(symbol, fetch, path, force=False, now=None, allow_partial=False):
    now = time.time() if now is None else now
    cached = None
    try:
        old = json.loads(path.read_text(encoding='utf-8'))
        age = now - old['fetched_at']
        if not 0 <= age: raise ValueError('缓存时间不合法')
        cached = normalize(old['payload'],symbol,allow_partial,snapshot_at=old['fetched_at'])
        cached.update(fetched_at=old['fetched_at'], status='cached', error=None)
        if age < (60 if force else 300): return cached
    except (OSError, ValueError, KeyError, TypeError): pass
    try:
        payload = fetch()
        data = normalize(payload,symbol,allow_partial,snapshot_at=now)
        if cached:
            incoming={b['time'] for b in data['bars']}
            first=data['bars'][0]['time']
            # Allow the normal rolling five-year start to advance, but never
            # lose valid overlapping dates or regress the last valid session.
            missing=[b['time'] for b in cached['bars'] if b['time']>=first and b['time'] not in incoming]
            if data['bars'][-1]['time']<cached['bars'][-1]['time'] or missing:
                raise ValueError('新响应缺少原缓存中的有效交易日，保留较完整的原快照')
        path.parent.mkdir(parents=True,exist_ok=True)
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(dict(payload=payload,fetched_at=now),allow_nan=False),encoding='utf-8')
        tmp.replace(path)
        data.update(fetched_at=now,status='updated',error=None)
        return data
    except Exception as exc:
        if cached:
            cached.update(status='fallback',error=str(exc))
            return cached
        raise ValueError('获取行情失败：'+str(exc)) from exc


def get_history(symbol, force=False, full_history=False):
    symbol = validate_symbol(symbol)
    def fetch(start):
        errors=[]
        for host in ('query1.finance.yahoo.com','query2.finance.yahoo.com'):
            try:
                if start==0:
                    discovery=fetch_json(f'https://{host}/v8/finance/chart/{quote(symbol,safe="")}?range=1d&interval=1d')
                    metadata=discovery['chart']['result'][0]['meta']
                    if str(metadata.get('symbol','')).upper()!=symbol:raise ValueError('源端上市日期证券代码不匹配')
                    first=metadata.get('firstTradeDate')
                    start=int(first)-86400 if isinstance(first,(int,float)) and math.isfinite(first) else -2208988800
                period='range=5y' if start is None else f'period1={int(start)}&period2={int(time.time())+1}'
                p=fetch_json(f'https://{host}/v8/finance/chart/{quote(symbol,safe="")}?{period}&interval=1d&events=div%2Csplits')
                normalize(p,symbol,True)
                return p
            except Exception as exc: errors.append(str(exc))
        raise ValueError('; '.join(errors))
    # Per-symbol locks avoid rate storms without blocking unrelated symbols.
    with LOCK:
        lock = SYMBOL_LOCKS.setdefault(symbol,threading.Lock())
    filename = quote(symbol,safe='') + '.json'
    with lock:
        from history_store import update_history
        return update_history(symbol,fetch,normalize,ROOT/'cache'/filename,force=force,expand=full_history)


SYMBOL_LOCKS = {}


def search(query):
    query = query.strip()[:100]
    if not query: return dict(results=[],status='local',error=None)
    key=query.casefold()
    local=[dict(symbol=s,name=n,exchange=e) for s,n,e in EXAMPLES
           if key in (s+' '+n+' '+e).casefold()]
    canada=canadian_search(query)
    results=list(canada['results'])
    for row in local:
        if not any(x['symbol']==row['symbol'] for x in results):results.append(row)
    error=None
    try:
        try:online_query=exchange_symbol(query)
        except ValueError:online_query=query
        p=fetch_json('https://query1.finance.yahoo.com/v1/finance/search?q='+quote(online_query)+'&quotesCount=15&newsCount=0')
        for row in p.get('quotes',[]):
            try: symbol=validate_symbol(row['symbol'])
            except (KeyError,ValueError): continue
            if not any(x['symbol']==symbol for x in results):
                results.append(dict(symbol=symbol,name=row.get('longname') or row.get('shortname') or symbol,
                                    exchange=row.get('exchDisp') or row.get('exchange','')))
    except Exception as exc: error=str(exc)
    # Allow exact symbols even if source search is unavailable.
    try:
        exact=validate_symbol(query)
        canadian_exact=any(x['symbol'].rsplit('.',1)[0]==exact for x in canada['results'])
        if not canadian_exact and not any(x['symbol']==exact for x in results):
            results.append(dict(symbol=exact,name='按完整代码获取（未验证）',exchange='直接输入'))
    except ValueError: pass
    try:exact=exchange_symbol(query)
    except ValueError:exact=query.upper()
    results.sort(key=lambda row:3 if row.get('exchange')=='直接输入' else 0 if row['symbol']==exact else 1 if row['symbol'].rsplit('.',1)[0]==exact else 2)
    return dict(results=results[:25],status='fallback' if error else 'updated',error=error,canadaDirectory=canada['directory'])

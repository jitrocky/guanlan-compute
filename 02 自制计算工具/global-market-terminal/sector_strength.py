"""Price-relative sector proxies and within-sector equity ranks. No network."""
from datetime import date,datetime,timezone
import json
import math
import re
from profiles import SECTORS

WINDOWS=(5,21,63,126,252)
US_ETFS={'Technology':'XLK','Communication Services':'XLC','Consumer Cyclical':'XLY','Consumer Defensive':'XLP','Energy':'XLE','Financial Services':'XLF','Healthcare':'XLV','Industrials':'XLI','Basic Materials':'XLB','Real Estate':'XLRE','Utilities':'XLU'}
CA_ETFS={'Technology':'XIT.TO','Financial Services':'XFN.TO','Energy':'XEG.TO','Basic Materials':'XMA.TO','Real Estate':'XRE.TO','Utilities':'XUT.TO'}
BENCHMARKS={'US':'^GSPC','CA':'^GSPTSE'}
PROXIES={'US':US_ETFS,'CA':CA_ETFS}

def validate_options(market,window):
    if market not in BENCHMARKS:raise ValueError('仅支持美国和加拿大')
    if type(window) is not int or window not in WINDOWS:raise ValueError('回看窗口须为5/21/63/126/252交易日')

def market_of(data):
    exchange=str(data.get('exchange','')).upper()
    if exchange in {'TORONTO','TOR','TSX','TSXV','VANCOUVER','VAN','CSE','CANADIAN SECURITIES EXCHANGE'}:return 'CA'
    if exchange.startswith(('NASDAQ','NYSE')) or exchange in {'NMS','NGM','NCM','NYQ','ASE','PCX','BATS','CBOE US','TXSE'}:return 'US'
    return None

def closed(data,today):
    return sorted((b for b in data.get('bars',[]) if b.get('complete') is True and b.get('time','')<=today),key=lambda b:b['time'])

def relative(growth,benchmark):return (growth/benchmark-1)*100

def window_growth(data,dates):
    bars={b['time']:b for b in data.get('bars',[])}
    if any(dates[0]<=d<=dates[-1] for d in data.get('excluded_dates',[])):return None,'窗口跨无效日期'
    for day in dates:
        b=bars.get(day)
        if not b or b.get('complete') is not True:return None,'缺少共同区间已收盘日线'
        price=b.get('close')
        if isinstance(price,bool) or not isinstance(price,(int,float)) or not math.isfinite(price) or price<=0:return None,'收盘价无效或不为正'
    return bars[dates[-1]]['close']/bars[dates[0]]['close'],None

def calculate_strength(market,window,members,history,profiles,today=None):
    validate_options(market,window);today=today or datetime.now(timezone.utc).date().isoformat();benchmark=BENCHMARKS[market]
    members=list({m['symbol']:m for m in members}.values())
    out=dict(market=market,window=window,benchmark=benchmark,start=None,end=None,benchmarkReturn=None,sectors=[],stocks=[],issues=[],error=None,
             coverage=dict(requested=len(members),eligible=0,ranked=0,excluded=0),priceWarnings=[dict(symbol=s,reason=d.get('error'),fetched_at=d.get('fetched_at')) for s,d in history.items() if d.get('status')=='fallback'],basis='源收盘价收益，非含分红总回报；当前行业标签/股票池，不代表历史时点成分。')
    base=history.get(benchmark,{})
    baseline=closed(base,today)
    if len(baseline)<=window:out['error']='大盘已收盘日线不足，请更新/补齐';return out
    dates=[b['time'] for b in baseline[-window-1:]]
    if (date.fromisoformat(today)-date.fromisoformat(dates[-1])).days>7:out['error']='大盘日线超过7个自然日未更新，暂停排名';return out
    growth,error=window_growth(base,dates)
    if error:out['error']='大盘'+error;return out
    out.update(start=dates[0],end=dates[-1],benchmarkReturn=(growth-1)*100)
    sector_by_key={}
    for sector,label in SECTORS.items():
        symbol=PROXIES[market].get(sector);proxy=history.get(symbol,{}) if symbol else {}
        g,issue=window_growth(proxy,dates) if symbol else (None,'暂无本国板块ETF代理')
        if symbol and not proxy:issue='代理日线未载入，请更新/补齐'
        row=dict(key=sector,label=label,proxy=symbol,change=None if g is None else (g-1)*100,relative=None if g is None else relative(g,growth),issue=issue,count=0,growth=g)
        if market=='CA' and sector=='Real Estate':row['note']='XRE仅代表REIT，非整个房地产板块'
        out['sectors'].append(row);sector_by_key[sector]=row
    for member in members:
        symbol=member['symbol'];data=history.get(symbol,{});profile=profiles.get(symbol,{})
        def reject(reason):out['issues'].append(dict(symbol=symbol,reason=reason))
        if not data:reject('本地行情待补齐');continue
        actual=market_of(data)
        if actual!=market:reject('不属于所选市场或交易所未知');continue
        if data.get('instrument')!='EQUITY' or profile.get('quoteType') not in (None,'EQUITY'):reject('非普通股票类别');continue
        sector=profile.get('sector')
        if not sector or sector not in SECTORS:reject('行业分类待补齐或无法映射');continue
        out['coverage']['eligible']+=1
        g,issue=window_growth(data,dates)
        if issue:reject(issue);continue
        p=sector_by_key[sector];p['count']+=1
        out['stocks'].append(dict(symbol=symbol,name=data.get('name') or member.get('name') or symbol,sector=sector,industry=profile.get('industry') or '行业未知',change=(g-1)*100,
            relative=relative(g,growth),vsSector=None if p['growth'] is None else relative(g,p['growth']),profileStatus=profile.get('profileStatus','missing'),profileFetchedAt=profile.get('profileFetchedAt'),fetched_at=data.get('fetched_at'),priceStatus=data.get('status'),rank=None))
    out['stocks'].sort(key=lambda r:(r['sector'],-r['relative'],r['symbol']))
    for sector in SECTORS:
        group=[r for r in out['stocks'] if r['sector']==sector];last=None;rank=0
        for i,row in enumerate(group,1):
            score=round(row['relative'],10)
            if score!=last:rank=i;last=score
            row['rank']=rank;row['sectorCount']=len(group)
    out['sectors'].sort(key=lambda r:(r['relative'] is None,-(r['relative'] or 0),r['label']))
    for row in out['sectors']:row.pop('growth')
    out['coverage'].update(ranked=len(out['stocks']),excluded=len(out['issues']))
    return out

def metadata(db,connection=None):
    def read(c):
        result={}
        for symbol,raw in c.execute('SELECT symbol,document FROM history_meta'):
            doc=json.loads(raw);result[symbol]={**doc['data'],'fetched_at':doc.get('fetched_at'),'status':'fallback' if doc.get('last_error') else 'cached','error':doc.get('last_error')}
        return result
    if connection is not None:return read(connection)
    with db.connection() as c:return read(c)

def filter_equity_members(db,market,members):
    # Provider instrument=EQUITY also covers warrants, rights and listed debt.
    # Use saved official descriptions; never guess from the last ticker letter.
    try:directory={m['symbol']:m for m in db.read_cache('universe/all_us' if market=='US' else 'universe/all_ca').get('members',[])}
    except FileNotFoundError:directory={}
    allowed=[];excluded=[]
    pattern=re.compile(r'\b(?:warrants?|rights?|debentures?)\b|\bpreferred (?:stock|shares?|securities)\b|\b(?:senior|subordinated|junior)[^;]*?\b(?:notes|bonds)\b',re.I)
    for member in members:
        official=directory.get(member['symbol'],member);name=official.get('name','');description=name.split(' - ',1)[-1]
        depositary='depositary shares' in description.lower() and 'american depositary' not in description.lower()
        unit=bool(re.search(r'\bunits?\b.*\b(?:consisting|comprised)\b',description,re.I))
        if member.get('etf') or official.get('etf') or pattern.search(description) or depositary or unit:
            excluded.append(dict(symbol=member['symbol'],reason='特殊证券/ETF，不参与公司板块排名',securityName=name));continue
        allowed.append({**member,'securityName':name})
    return allowed,excluded

def local_members(db,market):
    return [dict(symbol=s,name=d.get('name',s)) for s,d in metadata(db).items() if market_of(d)==market and d.get('instrument')=='EQUITY']

def read_strength(db,market,window,members,today=None):
    validate_options(market,window)
    with db.connection() as c:
        c.execute('BEGIN');meta=metadata(db,c);benchmark=BENCHMARKS[market]
        benchmark_bars=db.bars(benchmark,db=c);days=closed({'bars':benchmark_bars},today or datetime.now(timezone.utc).date().isoformat())
        start=days[-window-1]['time'] if len(days)>window else '0001-01-01';end=days[-1]['time'] if days else '9999-12-31'
        history={};profiles={};symbols={m['symbol'] for m in members}|set(PROXIES[market].values())|{benchmark}
        for symbol in symbols:
            if symbol in meta:history[symbol]={**meta[symbol],'bars':db.bars(symbol,start,end,db=c)}
            row=c.execute('SELECT document FROM source_cache WHERE key=?',('company-profile:'+symbol,)).fetchone()
            if row:profiles[symbol]=json.loads(row[0])
    return calculate_strength(market,window,members,history,profiles,today)

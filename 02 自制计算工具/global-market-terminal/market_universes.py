"""Exchange directories, cached transactionally in SQLite. Never substitute an index pool."""
import csv
from datetime import datetime,timezone
import io
import json
import re
import threading
import time
from urllib.request import Request,urlopen
from concurrent.futures import ThreadPoolExecutor
from zoneinfo import ZoneInfo
from database import get_database

NASDAQ='https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt'
OTHER='https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt'
TMX='https://www.tsx.com/json/company-directory/search/'
CSE='https://website-data-api-v2.thecse.com/api/companies/all'
CBOE='https://www-api.cboe.com/ca/equities/listing-directory-data/'
CANADA_COVERAGE_VERSION=2
_locks={'all_us':threading.Lock(),'all_ca':threading.Lock()}

def fetch_text(url):
    with urlopen(Request(url,headers={'User-Agent':'Mozilla/5.0','Accept':'application/json,text/plain,*/*'}),timeout=20) as response:
        raw=response.read(12_000_001)
        if len(raw)>12_000_000:raise ValueError('交易所目录过大')
    return raw.decode('utf-8-sig')

def symbol_of(raw,suffix=''):
    raw=str(raw).strip()
    if not re.fullmatch(r'[A-Z][A-Z0-9.-]{0,24}',raw):return None
    return raw.replace('.','-')+suffix

def parse_us(text,other=False):
    rows=list(csv.DictReader(io.StringIO(text),delimiter='|'));members=[];excluded=0
    field='ACT Symbol' if other else 'Symbol'
    if not rows or field not in rows[0] or 'Test Issue' not in rows[0]:raise ValueError('美国目录表头异常')
    if 'File Creation Time:' not in text:raise ValueError('美国目录缺少完整文件标记')
    for row in rows:
        raw=row.get(field,'')
        if raw.startswith('File Creation Time:'):continue
        if row.get('Test Issue')!='N':continue
        symbol=symbol_of(raw)
        if not symbol:excluded+=1;continue
        members.append(dict(symbol=symbol,name=row.get('Security Name') or symbol,exchange=row.get('Exchange','NASDAQ'),etf=row.get('ETF')=='Y'))
    return members,excluded

def parse_tmx(value,exchange):
    if not isinstance(value,dict) or not isinstance(value.get('results'),list) or value.get('length')!=len(value['results']):raise ValueError('加拿大目录响应不完整')
    rows=[];excluded=0
    for issuer in value['results']:
        instruments=issuer.get('instruments')
        if not isinstance(instruments,list):raise ValueError('加拿大目录缺少证券列表')
        for item in instruments:
            symbol=symbol_of(item.get('symbol',''),'.TO' if exchange=='tsx' else '.V')
            if not symbol:excluded+=1;continue
            rows.append(dict(symbol=symbol,name=item.get('name') or issuer.get('name') or symbol,exchange=exchange.upper()))
    return rows,excluded

def parse_cse(value):
    if not isinstance(value,list):raise ValueError('CSE目录格式异常')
    rows=[];excluded=0
    for item in value:
        if item.get('status') not in ('Active','Suspended'):continue
        symbol=symbol_of(item.get('symbol',''),'.CN')
        if not symbol:excluded+=1;continue
        rows.append(dict(symbol=symbol,name=item.get('securityName') or symbol,exchange='CSE',listingStatus=item['status']))
    return rows,excluded

def parse_cboe(value):
    if not isinstance(value,dict) or not isinstance(value.get('data'),list):raise ValueError('Cboe Canada目录格式异常')
    rows=[];excluded=0
    for item in value['data']:
        if not isinstance(item,dict):raise ValueError('Cboe Canada证券记录格式异常')
        symbol=symbol_of(item.get('symbol',''),'.NE')
        if not symbol:excluded+=1;continue
        rows.append(dict(symbol=symbol,name=item.get('name') or symbol,exchange='CBOE',listingSymbol=item['symbol'],currency=item.get('currency'),securityType=item.get('security')))
    return rows,excluded

def load_directory(kind,fetch=fetch_text,cancel=None):
    def check():
        if cancel is not None and cancel.is_set():raise InterruptedError('股票池准备已停止')
    def get(url):check();return fetch(url)
    members=[];excluded=0;counts={};dates=[]
    if kind=='all_us':
        for label,url,other in [('NASDAQ',NASDAQ,False),('其他美国交易所',OTHER,True)]:
            text=get(url);rows,skip=parse_us(text,other)
            if len(rows)<1000:raise ValueError(label+'目录数量异常，不能作为完整市场')
            stamp=re.search(r'File Creation Time: (\d{8})\d{2}:\d{2}',text)
            if not stamp:raise ValueError('美国目录缺少有效日期')
            source_date=datetime.strptime(stamp[1],'%m%d%Y').date()
            if not 0<=(datetime.now(timezone.utc).date()-source_date).days<=14:raise ValueError('美国目录日期过旧或异常')
            dates.append(source_date.isoformat());members.extend(rows);excluded+=skip;counts[label]=len(rows)
        basis='Nasdaq及其他美国上市交易所证券目录（含股票/ETF等）；不含OTC；不支持的特殊代码单独计数，行情源不保证全部可取'
        source=NASDAQ+' ; '+OTHER
    elif kind=='all_ca':
        requests=[(exchange,letter) for exchange in ('tsx','tsxv') for letter in ['0-9',*'ABCDEFGHIJKLMNOPQRSTUVWXYZ']]
        def part(request):
            exchange,letter=request;value=json.loads(get(TMX+exchange+'/'+letter));rows,skip=parse_tmx(value,exchange)
            return exchange,rows,skip,value.get('last_updated')
        with ThreadPoolExecutor(max_workers=3) as pool:
            for exchange,rows,skip,stamp in pool.map(part,requests):
                members.extend(rows);excluded+=skip;counts[exchange.upper()]=counts.get(exchange.upper(),0)+len(rows)
                if stamp:dates.append(datetime.fromtimestamp(stamp,timezone.utc).date().isoformat())
        rows,skip=parse_cse(json.loads(get(CSE)));members.extend(rows);excluded+=skip;counts['CSE']=len(rows)
        rows,skip=parse_cboe(json.loads(get(CBOE)));members.extend(rows);excluded+=skip;counts['CBOE']=len(rows)
        if counts.get('TSX',0)<1000 or counts.get('TSXV',0)<500 or counts['CSE']<100 or counts['CBOE']<100:raise ValueError('加拿大交易所目录不完整，暂停全市场扫描')
        basis='TSX、TSXV、CSE及Cboe Canada上市证券目录（含股票/ETF/CDR等）；含停牌证券，行情源不保证全部可取，特殊代码映射排除另计'
        source='https://www.tsx.com/en/listings/listing-with-us/listed-company-directory ; '+CSE+' ; '+CBOE
    else:raise ValueError('未知全市场目录')
    check();unique={m['symbol']:m for m in members}
    if not 1000<=len(unique)<=30000:raise ValueError('全市场目录数量异常，暂停扫描，不以部分名单替代')
    if kind=='all_ca':
        counts={exchange:sum(m['exchange']==exchange for m in unique.values()) for exchange in ('TSX','TSXV','CSE','CBOE')}
        if counts['TSX']<1000 or counts['TSXV']<500 or counts['CSE']<100 or counts['CBOE']<100:raise ValueError('加拿大交易所去重目录不完整')
    return dict(members=list(unique.values()),source=source,basis=basis,counts=counts,excludedSymbols=excluded,coverageVersion=CANADA_COVERAGE_VERSION if kind=='all_ca' else 1,
                asOf=datetime.now(ZoneInfo('America/Toronto') if kind=='all_ca' else timezone.utc).date().isoformat(),asOfLabel='目录获取日期（多伦多）' if kind=='all_ca' else '目录获取日期',sourceDates=sorted(set(dates)))

def full_universe(kind,cancel=None,store=None,fetch=fetch_text,now=None):
    now=time.time() if now is None else now;store=store or get_database();key='universe/'+kind
    with _locks[kind]:
        if cancel is not None and cancel.is_set():raise InterruptedError('股票池准备已停止')
        try:old=store.read_cache(key)
        except FileNotFoundError:old=None
        if old and 0<=now-old['fetched_at']<86400 and (kind!='all_ca' or old.get('coverageVersion')==CANADA_COVERAGE_VERSION):return {**old,'directoryStatus':'cached'}
        try:
            value=load_directory(kind,fetch,cancel);value.update(fetched_at=now,directoryStatus='updated',directoryError=None)
            store.write_cache(key,value);return value
        except InterruptedError:raise
        except Exception as exc:
            if old and 0<=now-old['fetched_at']<7*86400:return {**old,'directoryStatus':'fallback','directoryError':str(exc)}
            raise

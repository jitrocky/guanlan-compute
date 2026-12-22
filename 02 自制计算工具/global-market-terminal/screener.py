"""Local asynchronous daily stock screener. No sample prices or broker actions."""
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import copy
import hashlib
from pathlib import Path
from urllib.parse import quote
from scan_cache import cached_calculation
import csv
from datetime import date, datetime, timezone
import io
import json
import math
import re
import threading
import time
import uuid
from urllib.request import Request, urlopen
from xml.etree import ElementTree as ET
from zipfile import ZipFile
from profiles import get_profile
from market import get_history, validate_symbol
from fundamentals import get_financials

SPY_URL='https://www.ssga.com/library-content/products/fund-data/etfs/us/holdings-daily-us-en-spy.xlsx'
XIU_URL='https://www.blackrock.com/ca/investors/en/products/239832/ishares-sptsx-60-index-etf/1464253357814.ajax?fileType=csv&fileName=XIU_holdings&dataType=fund'
XIC_URL='https://www.blackrock.com/ca/investors/en/products/239837/ishares-sptsx-capped-composite-index-etf/1464253357814.ajax?fileType=csv&fileName=XIC_holdings&dataType=fund'
RUSSELL1000_URL='https://en.wikipedia.org/w/api.php?action=parse&page=List_of_Russell_1000_companies&prop=wikitext&format=json'
# IWB（iShares Russell 1000 ETF）发行方持仓文件的第三方镜像（CC BY 4.0）。
# iShares 官网 CSV 云端被 HTML 拦截；Wikipedia 成分表更新滞后
# （2026-12-11 罗素半年调仓生效、新增 22 只含 SHOP，Wikipedia 仍是 9 月口径，
# 2026-12-16 实测漏 SHOP/NXPI/TEVA/WCN 等），故以 IWB 持仓为主、Wikipedia 兜底。
IWB_MIRROR_URL='https://tickerinside.com/api/v1/fund/iwb.json'
# IWM（iShares Russell 2000 ETF）发行方持仓镜像，同上 CC BY 4.0。
# Wikipedia 无罗素2000成分表页面（2026-12-16 实测 missingtitle），
# 故只有镜像一条路；名称由 Yahoo 日线 meta 补、板块由 profiles 维护。
IWM_MIRROR_URL='https://tickerinside.com/api/v1/fund/iwm.json'
# GICS 板块名 -> 系统内 Yahoo 板块名（与 profiles/热力图口径一致）
GICS_SECTOR={'Information Technology':'Technology','Financials':'Financial Services','Health Care':'Healthcare','Consumer Discretionary':'Consumer Cyclical','Consumer Staples':'Consumer Defensive','Materials':'Basic Materials','Communication':'Communication Services'}
CURATED={
 'us':('美国 · 30只常见股票（示例池）','AAPL MSFT NVDA AMZN GOOGL META TSLA BRK-B JPM V MA UNH XOM JNJ WMT PG HD COST ABBV BAC KO PEP AVGO AMD NFLX CRM ORCL DIS INTC KHC'),
 'ca':('加拿大 · 20只常见股票（示例池）','RY.TO TD.TO BMO.TO BNS.TO CM.TO SHOP.TO ENB.TO CNR.TO CP.TO CNQ.TO SU.TO BCE.TO T.TO FTS.TO TRI.TO BN.TO BAM.TO MFC.TO SLF.TO ABX.TO'),
 'hk':('香港 · 20只常见股票（示例池）','0700.HK 9988.HK 3690.HK 1810.HK 9618.HK 9999.HK 0005.HK 1299.HK 0388.HK 0941.HK 0939.HK 1398.HK 2318.HK 0883.HK 0857.HK 1211.HK 2015.HK 1024.HK 9888.HK 9961.HK'),
 'cn':('沪深 · 20只常见股票（示例池）','600519.SS 000001.SZ 300750.SZ 601318.SS 600036.SS 000858.SZ 002594.SZ 600900.SS 601398.SS 600030.SS 000333.SZ 002415.SZ 601888.SS 600276.SS 000651.SZ 601012.SS 600887.SS 002475.SZ 300059.SZ 600309.SS'),
 'global':('全球 · 24只跨市场股票（示例池）','AAPL MSFT NVDA JPM RY.TO SHOP.TO 0700.HK 9988.HK 600519.SS 300750.SZ 7203.T 6758.T 2330.TW 005930.KS SAP.DE ASML.AS MC.PA NESN.SW VOD.L BHP.AX RELIANCE.NS D05.SI PETR4.SA 2222.SR'),
}
UNIVERSES=[{'id':'watchlist','name':'我的自选列表'},{'id':'custom','name':'自定义代码列表'},
           {'id':'all_us','name':'全部美股 · 美国上市证券（不含OTC）'},
           {'id':'all_ca','name':'全部加股 · TSX / TSXV / CSE / Cboe Canada'},
           *[{'id':key,'name':label} for key,(label,_) in CURATED.items()],
           {'id':'sp500','name':'标普500 · SPY官方持仓代理'},
           {'id':'tsx60','name':'TSX60 · XIU官方持仓代理'},
           {'id':'russell1000','name':'罗素1000 · IWB持仓代理'},
           {'id':'russell2000','name':'罗素2000 · IWM持仓代理'},
           {'id':'tsxcomposite','name':'TSX Composite · XIC官方持仓代理'}]

def parse_symbols(value):
    if isinstance(value,list):tokens=value
    elif isinstance(value,str):tokens=re.split(r'[\s,;，；]+',value.strip())
    else:raise ValueError('代码列表必须是文本或数组')
    if len(tokens)>1200:raise ValueError('代码列表过长')
    symbols=[]
    for token in tokens:
        if not token:continue
        s=validate_symbol(token)
        if s not in symbols:symbols.append(s)
    if not symbols:raise ValueError('请提供至少一个完整证券代码')
    if len(symbols)>600:raise ValueError('单次最多扫描600个代码')
    return symbols

def _number(value):
    try:
        n=float(str(value).replace(',',''))
        return n if math.isfinite(n) else None
    except (ValueError,TypeError):return None

def parse_spy_xlsx(raw):
    ns={'m':'http://schemas.openxmlformats.org/spreadsheetml/2006/main'}
    with ZipFile(io.BytesIO(raw)) as z:
        if sum(i.file_size for i in z.infolist())>30_000_000:raise ValueError('持仓文件过大')
        strings=[]
        if 'xl/sharedStrings.xml' in z.namelist():
            strings=[''.join(si.itertext()) for si in ET.fromstring(z.read('xl/sharedStrings.xml')).findall('m:si',ns)]
        rows=[]
        for row in ET.fromstring(z.read('xl/worksheets/sheet1.xml')).findall('.//m:row',ns):
            cells={}
            for c in row.findall('m:c',ns):
                col=re.match(r'[A-Z]+',c.attrib.get('r','A'))[0]
                idx=0
                for ch in col:idx=idx*26+ord(ch)-64
                value=c.find('m:v',ns)
                text=value.text if value is not None else ''.join(c.itertext())
                if c.attrib.get('t')=='s':text=strings[int(text)]
                cells[idx-1]=text
            rows.append([cells.get(i,'') for i in range(max(cells,default=-1)+1)])
    stamp=None;headers=None;members=[]
    for row in rows:
        if row and row[0]=='Holdings:':stamp=datetime.strptime(str(row[1]).removeprefix('As of '),'%d-%b-%Y').date().isoformat()
        if row and row[0]=='Name' and 'Ticker' in row:headers=row;continue
        if headers:
            d=dict(zip(headers,row));ticker=d.get('Ticker','');weight=_number(d.get('Weight'))
            if re.fullmatch(r'[A-Z][A-Z0-9.-]{0,19}',ticker) and weight and weight>0 and d.get('Local Currency')=='USD':
                members.append({'symbol':ticker.replace('.','-'),'name':d.get('Name',ticker)})
    if not stamp or not members:raise ValueError('SPY持仓缺少日期或证券列表')
    return {'asOf':stamp,'members':members,'source':SPY_URL,'basis':'SPY官方股票持仓代理，非全部美股'}

def parse_xiu_csv(text):
    stamp=None;headers=None;members=[]
    for row in csv.reader(io.StringIO(text.lstrip('\ufeff'))):
        if row and row[0]=='Fund Holdings as of':stamp=datetime.strptime(row[1],'%b %d, %Y').date().isoformat()
        if row and row[0]=='Ticker' and 'Asset Class' in row:headers=row;continue
        if headers:
            d=dict(zip(headers,row));ticker=d.get('Ticker','')
            if d.get('Asset Class')=='Equity' and d.get('Exchange')=='Toronto Stock Exchange' and re.fullmatch(r'[A-Z][A-Z0-9.-]{0,19}',ticker):
                members.append({'symbol':ticker.replace('.','-')+'.TO','name':d.get('Name',ticker),'sector':GICS_SECTOR.get(d.get('Sector'),d.get('Sector')),'weight':_number(d.get('Weight (%)'))})
    if not stamp or not members:raise ValueError('XIU持仓缺少日期或证券列表')
    return {'asOf':stamp,'members':members,'source':XIU_URL,'basis':'XIU官方股票持仓代理，非全部加拿大股票'}

# 用户指定补入罗素1000池的标的（非 FTSE Russell 官方成分，勿当成分表用）。
# ALKS：实际为 Russell 2000 成分（IWM 持仓，2026-12 核实），市值约 90 亿美元
# 却不在罗素1000内，2026-12-16 单日 +18.6% 未上热力图涨跌榜，用户要求补入。
RUSSELL1000_SUPPLEMENT=[
    {'symbol':'ALKS','name':'Alkermes plc','sector':'Healthcare'},
]

def parse_russell1000(payload):
    """Wikipedia List of Russell 1000 companies wikitext 成分表（GICS 板块）。

    iShares IWB 官方持仓 CSV 在云端被 HTML 拦截（2026-12-16 实测），
    改用 Wikipedia 成分表；页面注明成分时点，权重缺失由成交额代理。
    另并入 RUSSELL1000_SUPPLEMENT 用户指定补入标的（非官方成分）。
    """
    text=payload['parse']['wikitext']['*']
    stamp=None
    m=re.search(r'components of the index as of ([A-Za-z]+) (\d{4})',text)
    if m:
        months={name:i+1 for i,name in enumerate(['January','February','March','April','May','June','July','August','September','October','November','December'])}
        stamp=f"{m[2]}-{months[m[1]]:02d}-01"
    members=[]
    for line in text.splitlines():
        if not line.startswith('||'):continue
        cells=[c.strip() for c in line.split('||')[1:]]
        if len(cells)<3:continue
        name=re.sub(r'\[\[([^]|]+)(?:\|[^]]+)?\]\]',r'\1',cells[0]).strip()
        ticker=cells[1]
        if re.fullmatch(r'[A-Z][A-Z0-9.-]{0,19}',ticker):
            members.append({'symbol':ticker.replace('.','-'),'name':name or ticker,
                            'sector':GICS_SECTOR.get(cells[2],cells[2])})
    if not members:raise ValueError('罗素1000成分表解析为空')
    have={m['symbol'] for m in members}
    extra=[dict(m) for m in RUSSELL1000_SUPPLEMENT if m['symbol'] not in have]
    members.extend(extra)
    basis='Wikipedia 罗素1000成分表（GICS板块，成分时点见 asOf）；IWB 官方持仓云端不可达时采用，非 FTSE 官方文件'
    if extra:
        basis+=('；另含用户指定补入 '+str(len(extra))+' 只（'
                +','.join(m['symbol'] for m in extra)
                +'，非罗素1000官方成分，仅为热力图/涨跌榜覆盖）')
    return {'asOf':stamp,'members':members,'source':RUSSELL1000_URL,
            'basis':basis}

def _fetch_json(url):
    with urlopen(Request(url,headers={'User-Agent':'Mozilla/5.0'}),timeout=25) as response:
        raw=response.read(8_000_001)
    if len(raw)>8_000_000:raise ValueError('股票池来源过大')
    return json.loads(raw.decode('utf-8'))

def russell1000_universe():
    """罗素1000池：IWB 发行方持仓镜像为主，Wikipedia 成分表兜底+补名称/板块。

    IWB 持仓随调仓及时更新（2026-12-14 文件已含 12-11 调仓新增的 SHOP 等），
    Wikipedia 表滞后一个季度口径。镜像不可达或持仓日期超过 21 天时退回
    Wikipedia。两种路径都并入 RUSSELL1000_SUPPLEMENT 用户指定补入标的。
    """
    try:
        payload=_fetch_json(IWB_MIRROR_URL)
        holdings=payload.get('holdings') or {}
        stamp=payload.get('holdings_as_of')
        age=(date.today()-date.fromisoformat(stamp)).days
        if not 950<=len(holdings)<=1100 or age<0 or age>21:
            raise ValueError(f'IWB持仓异常（{len(holdings)}只，asOf={stamp}）')
        members=[]
        for ticker,weight in holdings.items():
            if re.fullmatch(r'[A-Z][A-Z0-9.-]{0,19}',ticker):
                members.append({'symbol':ticker.replace('.','-'),'name':ticker,
                                'weight':_number(weight)})
        if len(members)<950:raise ValueError('IWB持仓有效代码不足')
        try:  # Wikipedia 只补名称/GICS 板块，拿不到不影响成分
            wiki=parse_russell1000(_fetch_json(RUSSELL1000_URL))
            info={m['symbol']:m for m in wiki['members']}
            for m in members:
                ref=info.get(m['symbol'])
                if ref:
                    m['name']=ref.get('name') or m['name']
                    if ref.get('sector'):m['sector']=ref['sector']
        except Exception:
            pass
        have={m['symbol'] for m in members}
        extra=[dict(m) for m in RUSSELL1000_SUPPLEMENT if m['symbol'] not in have]
        members.extend(extra)
        basis=(f'IWB（iShares Russell 1000 ETF）发行方持仓代理（本次{len(members)}只，'
               f'持仓日期见 asOf，经第三方镜像 tickerinside.com 转载，CC BY 4.0）；'
               '名称/GICS板块由 Wikipedia 成分表补齐，缺失的由 profiles 维护')
        if extra:
            basis+=('；另含用户指定补入 '+str(len(extra))+' 只（'
                    +','.join(m['symbol'] for m in extra)
                    +'，非罗素1000官方成分，仅为热力图/涨跌榜覆盖）')
        return {'asOf':stamp,'members':members,'source':IWB_MIRROR_URL,'basis':basis}
    except Exception:
        return parse_russell1000(_fetch_json(RUSSELL1000_URL))

def russell2000_universe():
    """罗素2000池：IWM 发行方持仓镜像（约2000只，含 ALKS）。

    Wikipedia 无罗素2000成分表，无兜底源；镜像不可达或持仓日期超过
    21 天时报错，由调用方如实记录该池失败，不拿旧名单冒充。
    名称/板块不在持仓文件里：名称由 Yahoo 日线 meta 补，板块由
    profiles（Yahoo 搜索分类）维护。
    """
    payload=_fetch_json(IWM_MIRROR_URL)
    holdings=payload.get('holdings') or {}
    stamp=payload.get('holdings_as_of')
    age=(date.today()-date.fromisoformat(stamp)).days
    if not 1800<=len(holdings)<=2200 or age<0 or age>21:
        raise ValueError(f'IWM持仓异常（{len(holdings)}只，asOf={stamp}）')
    members=[]
    for ticker,weight in holdings.items():
        if re.fullmatch(r'[A-Z][A-Z0-9.-]{0,19}',ticker):
            members.append({'symbol':ticker.replace('.','-'),'name':ticker,
                            'weight':_number(weight)})
    if len(members)<1800:raise ValueError('IWM持仓有效代码不足')
    basis=(f'IWM（iShares Russell 2000 ETF）发行方持仓代理（本次{len(members)}只，'
           f'持仓日期见 asOf，经第三方镜像 tickerinside.com 转载，CC BY 4.0）；'
           '名称由 Yahoo 日线 meta 补齐，板块由 profiles 维护')
    return {'asOf':stamp,'members':members,'source':IWM_MIRROR_URL,'basis':basis}


POOL_CACHE={}
POOL_LOCK=threading.Lock()
def universe(kind,symbols=None,cancel=None):
    if kind in ('all_us','all_ca'):
        from market_universes import full_universe
        return full_universe(kind,cancel=cancel)
    if kind in ('custom','watchlist'):
        return dict(members=[dict(symbol=s,name=s) for s in parse_symbols(symbols)],source='用户代码列表',basis='仅扫描本次提交的列表',asOf=None)
    if kind in CURATED:
        label,tickers=CURATED[kind]
        return dict(members=[dict(symbol=s,name=s) for s in tickers.split()],source='本地常见股票示例目录',basis=label+'；不是全市场扫描',asOf=None)
    if kind not in ('sp500','tsx60','russell1000','russell2000','tsxcomposite'):raise ValueError('未知股票池')
    with POOL_LOCK:
        if kind in POOL_CACHE and time.time()-POOL_CACHE[kind][0]<21600:return copy.deepcopy(POOL_CACHE[kind][1])
        if kind=='russell1000':
            d=russell1000_universe()
        elif kind=='russell2000':
            d=russell2000_universe()
        else:
            url={'sp500':SPY_URL,'tsx60':XIU_URL,'tsxcomposite':XIC_URL}[kind]
            with urlopen(Request(url,headers={'User-Agent':'Mozilla/5.0'}),timeout=25) as response:raw=response.read(8_000_001)
            if len(raw)>8_000_000:raise ValueError('股票池来源过大')
            if kind=='sp500':d=parse_spy_xlsx(raw)
            else:d=parse_xiu_csv(raw.decode('utf-8-sig'))
        count=len(d['members'])
        lo,hi={'sp500':(490,520),'tsx60':(55,65),'tsxcomposite':(180,260),'russell1000':(950,1100),'russell2000':(1800,2200)}[kind]
        if not lo<=count<=hi:raise ValueError('股票池成员数量异常，不能作为完整代理扫描')
        if kind=='tsx60':d['basis']=f'XIU官方股票持仓代理（本次{count}只，非指数官方成分），非全部加拿大股票'
        if kind=='tsxcomposite':
            d['source']=XIC_URL
            d['basis']=f'XIC（S&P/TSX Capped Composite）官方股票持仓代理（本次{count}只，含 GICS 板块与权重），非全部加拿大股票'
        if len({m['symbol'] for m in d['members']})!=count:raise ValueError('股票池存在重复成员')
        if kind not in ('russell1000','russell2000'):  # 罗素池镜像已自带 21 天新鲜度校验
            age=(date.today()-date.fromisoformat(d['asOf'])).days
            if age<0 or age>14:raise ValueError('股票池日期过旧或异常')
        POOL_CACHE[kind]=(time.time(),d)
        return copy.deepcopy(d)

def _ma(values,n,alpha=None):
    out=[];prev=None;seed=[]
    for value in values:
        if value is None:out.append(None);seed=[];prev=None;continue
        if alpha is None:
            seed.append(value)
            if len(seed)>n:seed.pop(0)
            out.append(sum(seed)/n if len(seed)==n else None)
        elif prev is None:
            seed.append(value)
            if len(seed)<n:out.append(None);continue
            prev=sum(seed)/n;out.append(prev)
        else:prev+=(value-prev)*alpha;out.append(prev)
    return out

def summarize(data):
    bars=[b for b in data['bars'] if b.get('complete') is True]
    if len(bars)<2:raise ValueError('不足两根明确已收盘日线')
    c=[b['close'] for b in bars];v=[b.get('volume') for b in bars]
    series={'price':c,'volume':v,'open':[b['open'] for b in bars],
            'previousClose':[None]+c[:-1],'previousHigh':[None]+[b['high'] for b in bars[:-1]],
            'previousLow':[None]+[b['low'] for b in bars[:-1]]}
    series['gapOpenPct']=[100*(b['open']/c[i-1]-1) if i and c[i-1]>0 else None for i,b in enumerate(bars)]
    series['gapUpFullPct']=[100*max(0,b['low']-bars[i-1]['high'])/bars[i-1]['high'] if i and bars[i-1]['high']>0 else None for i,b in enumerate(bars)]
    series['gapDownFullPct']=[100*max(0,bars[i-1]['low']-b['high'])/bars[i-1]['low'] if i and bars[i-1]['low']>0 else None for i,b in enumerate(bars)]
    def fill_pct(i,b):
        if not i or c[i-1]<=0 or b['open']==c[i-1]:return None
        distance=b['open']-c[i-1]
        retrace=b['open']-b['low'] if distance>0 else b['high']-b['open']
        return min(100,max(0,retrace/abs(distance)*100))
    series['gapFillPct']=[fill_pct(i,b) for i,b in enumerate(bars)]
    for n in (5,10,20,50,100,200):series['sma'+str(n)]=_ma(c,n)
    for n in (21,60,200):series['ema'+str(n)]=_ma(c,n,2/(n+1))
    changes=[None]+[c[i]-c[i-1] for i in range(1,len(c))]
    gains=_ma([max(x,0) if x is not None else None for x in changes],14,1/14)
    losses=_ma([max(-x,0) if x is not None else None for x in changes],14,1/14)
    series['rsi14']=[None if u is None or d is None else 50 if u==d==0 else 100 if d==0 else 100-100/(1+u/d) for u,d in zip(gains,losses)]
    fast=_ma(c,12,2/13);slow=_ma(c,26,2/27)
    series['macd']=[a-b if a is not None and b is not None else None for a,b in zip(fast,slow)]
    series['macdSignal']=_ma(series['macd'],9,2/10)
    series['macdHist']=[a-b if a is not None and b is not None else None for a,b in zip(series['macd'],series['macdSignal'])]
    tr=[max(b['high']-b['low'],abs(b['high']-c[i-1]),abs(b['low']-c[i-1])) if i else b['high']-b['low'] for i,b in enumerate(bars)]
    series['atr14']=_ma(tr,14,1/14)
    series['avgVolume20']=_ma(v,20)
    series['relVolume']=[a/b if a is not None and b is not None and b>0 else None for a,b in zip(v,series['avgVolume20'])]
    series['turnover']=[p*vol if vol is not None else None for p,vol in zip(c,v)]
    series['avgTurnover20']=_ma(series['turnover'],20)
    for field,days in [('changePct',1),('perf1w',5),('perf1m',21),('perf3m',63),('perf6m',126),('perf1y',252)]:
        series[field]=[100*(price/c[i-days]-1) if i>=days and c[i-days] else None for i,price in enumerate(c)]
    series['priorHigh20']=[max(b['high'] for b in bars[i-20:i]) if i>=20 else None for i in range(len(bars))]
    series['priorLow20']=[min(b['low'] for b in bars[i-20:i]) if i>=20 else None for i in range(len(bars))]
    series['distanceHigh252']=[(c[i]/max(b['high'] for b in bars[i-251:i+1])-1)*100 if i>=251 and max(b['high'] for b in bars[i-251:i+1])>0 else None for i in range(len(bars))]
    series['atrPct']=[100*a/price if a is not None and price else None for a,price in zip(series['atr14'],c)]
    row=dict(**{k:values[-1] for k,values in series.items()},
             _previous={k:values[-2] for k,values in series.items()})
    return summary_metadata(data,row)

def summary_metadata(data,row):
    row=copy.deepcopy(row)
    bars=[b for b in data['bars'] if b.get('complete') is True]
    issue=[]
    if data.get('quality')=='incomplete':issue.append('来源排除'+str(len(data.get('excluded_dates',[])))+'个无效日期')
    if data.get('status')=='fallback':issue.append('更新失败，使用旧缓存')
    if (datetime.now(timezone.utc).date()-date.fromisoformat(bars[-1]['time'])).days>7:issue.append('日线日期超过7个自然日')
    row.update(symbol=data['symbol'],name=data.get('name',data['symbol']),exchange=data.get('exchange',''),currency=data.get('currency',''),
               date=bars[-1]['time'],source=data.get('source',''),fetched_at=data.get('fetched_at'),dataIssue=bool(issue),issue='；'.join(issue),status='warning' if issue else 'ok')
    return row

def cached_summary(data,root=None):
    revision=hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    path=(Path(root) if root is not None else Path(__file__).parent/'calculation-cache')/(quote(data['symbol'],safe='')+'.json')
    return summary_metadata(data,cached_calculation(data,summarize,revision,path))

class ScreenJobs:
    def __init__(self,fetch=get_history,financial_fetch=get_financials):self.fetch=fetch;self.financial_fetch=financial_fetch;self.jobs={};self.lock=threading.Lock();self.slots=threading.BoundedSemaphore(3)
    def start(self,kind,symbols=None,financials=False):
        if kind not in {u['id'] for u in UNIVERSES}:raise ValueError('未知股票池')
        if kind in ('custom','watchlist'):symbols=parse_symbols(symbols)
        with self.lock:
            if any(j['_thread'].is_alive() for j in self.jobs.values()):raise ValueError('已有扫描进行中，请等待完成或停止后再试')
            if len(self.jobs)>=12:self.jobs.pop(next(iter(self.jobs)))
            key=uuid.uuid4().hex
            j=dict(id=key,status='preparing',done=0,total=0,errors=0,cacheHits=0,records=[],scope=None,error=None,started_at=time.time(),completed_at=None,financials=financials is True)
            j['_cancel']=threading.Event();j['_thread']=threading.Thread(target=self._run,args=(j,kind,symbols),daemon=True)
            self.jobs[key]=j;j['_thread'].start()
        return self.snapshot(key)
    def _run(self,j,kind,symbols):
        try:
            scope=universe(kind,symbols,cancel=j['_cancel']) if kind in ('all_us','all_ca') else universe(kind,symbols)
            with self.lock:j['scope']={k:v for k,v in scope.items() if k!='members'};j['total']=len(scope['members']);j['status']='running'
            def get(member):
                while not j['_cancel'].is_set():
                    if self.slots.acquire(timeout=0.1):break
                else:return None
                try:
                    if j['_cancel'].is_set():return None
                    d=self.fetch(member['symbol'])
                    if j['_cancel'].is_set():return None
                    if d.get('symbol')!=member['symbol']:raise ValueError('来源代码不匹配')
                    row=cached_summary(d) if self.fetch is get_history else summarize(d)
                    if self.fetch is get_history and not j['_cancel'].is_set():row.update(get_profile(member['symbol']))
                    if j['financials'] and not j['_cancel'].is_set():
                        row.update(self.financial_fetch(member['symbol']))
                    return row
                except Exception as e:return dict(symbol=member['symbol'],name=member.get('name',member['symbol']),status='error',dataIssue=True,issue=str(e))
                finally:self.slots.release()
            pool=ThreadPoolExecutor(max_workers=3)
            pending=set();members=iter(scope['members'])
            try:
                def submit_next():
                    if j['_cancel'].is_set():return
                    member=next(members,None)
                    if member is not None:pending.add(pool.submit(get,member))
                for _ in range(3):submit_next()
                while pending and not j['_cancel'].is_set():
                    ready,_=wait(pending,timeout=0.1,return_when=FIRST_COMPLETED)
                    for future in ready:
                        pending.remove(future)
                        r=future.result()
                        with self.lock:
                            if r is not None and not j['_cancel'].is_set():
                                j['records'].append(r);j['done']+=1;j['errors']+=r.get('status')=='error';j['cacheHits']+=bool(r.get('calculation_cached'))
                        submit_next()
            finally:
                pool.shutdown(wait=False,cancel_futures=True)
            with self.lock:j['status']='cancelled' if j['_cancel'].is_set() else 'complete'
        except Exception as e:
            with self.lock:j['status']='cancelled' if j['_cancel'].is_set() else 'error';j['error']=None if j['_cancel'].is_set() else str(e)
        finally:
            with self.lock:j['completed_at']=time.time()
    def snapshot(self,key,offset=0):
        if not isinstance(offset,int) or offset<0:raise ValueError('无效结果游标')
        with self.lock:
            if key not in self.jobs:raise ValueError('扫描不存在或已过期')
            j=self.jobs[key]
            return copy.deepcopy({**{k:v for k,v in j.items() if not k.startswith('_') and k!='records'},'records':j['records'][offset:offset+100],'cursor':min(len(j['records']),offset+100)})
    def cancel(self,key):
        with self.lock:
            if key not in self.jobs:raise ValueError('扫描不存在')
            if self.jobs[key]['_thread'].is_alive():self.jobs[key]['_cancel'].set();self.jobs[key]['status']='cancelling'
        return self.snapshot(key)
    def wait(self,key,timeout):self.jobs[key]['_thread'].join(timeout)

JOBS=ScreenJobs()

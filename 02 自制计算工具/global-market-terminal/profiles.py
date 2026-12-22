"""Source-attributed company classifications, cached separately from prices."""
import time
from urllib.parse import quote
from market import fetch_json,validate_symbol
from database import get_database

SECTORS={'Technology':'科技','Healthcare':'医疗保健','Financial Services':'金融服务','Consumer Cyclical':'可选消费','Consumer Defensive':'必需消费','Communication Services':'通信服务','Industrials':'工业','Energy':'能源','Basic Materials':'基础材料','Real Estate':'房地产','Utilities':'公用事业'}
TYPES={'ETF':'ETF','INDEX':'指数','MUTUALFUND':'基金','CURRENCY':'外汇','CRYPTOCURRENCY':'加密资产','FUTURE':'期货'}
def normalize_profile(payload,symbol):
    row=next((r for r in payload.get('quotes',[]) if str(r.get('symbol','')).upper()==symbol),None)
    if row is None:return dict(symbol=symbol,sector=None,industry=None,industryLabel='行业未知',profileStatus='missing',profileSource='Yahoo Finance 搜索分类')
    clean=lambda k: str(row.get(k) or '').strip()[:160] or None
    sector=clean('sectorDisp') or clean('sector');industry=clean('industryDisp') or clean('industry');kind=clean('quoteType')
    if kind in TYPES:sector=industry=None
    label=TYPES.get(kind) or ' / '.join(x for x in [SECTORS.get(sector,sector),industry] if x) or '行业未知'
    return dict(symbol=symbol,sector=sector,industry=industry,industryLabel=label,quoteType=kind,profileStatus='ok' if sector or industry or kind in TYPES else 'missing',profileSource='Yahoo Finance 搜索分类（非统一GICS标准）')

def get_profile(symbol,fetch=fetch_json,db=None,now=None):
    symbol=validate_symbol(symbol);db=db or get_database();now=time.time() if now is None else now;key='company-profile:'+symbol;saved=None
    try:
        saved=db.read_cache(key)
        ttl=7*86400 if saved.get('profileStatus')=='ok' else 86400
        if 0<=now-saved.get('profileFetchedAt',0)<ttl:return saved
    except (FileNotFoundError,ValueError,KeyError):pass
    try:
        payload=fetch('https://query1.finance.yahoo.com/v1/finance/search?q='+quote(symbol,safe='')+'&quotesCount=15&newsCount=0')
        result=normalize_profile(payload,symbol);result['profileFetchedAt']=now;db.write_cache(key,result);return result
    except Exception:
        if saved:return {**saved,'profileStatus':'stale','profileIssue':'更新失败，保留历史分类'}
        result=normalize_profile({},symbol);result.update(profileFetchedAt=now,profileIssue='来源不可用');db.write_cache(key,result);return result

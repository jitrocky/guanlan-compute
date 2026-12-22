"""Versioned local history, overlapping updates and conservative reconciliation."""
import copy
from datetime import date,datetime,timedelta,timezone
import json
import math
from pathlib import Path
import time
import uuid

FULL_INTERVAL=7*86400
OVERLAP_DAYS=14
RETRY_SECONDS=60

def _strict_json(path):
    from database import cache_key,read_cached_document
    if cache_key(path) is not None:return read_cached_document(path)
    def reject(x):raise ValueError('缓存含非有限数字')
    return json.loads(path.read_text(encoding='utf-8'),parse_constant=reject)

def atomic_json(path,value):
    from database import write_cached_document
    if write_cached_document(path,value):return
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    try:
        tmp.write_text(json.dumps(value,ensure_ascii=False,allow_nan=False),encoding='utf-8')
        tmp.replace(path)
    finally:
        if tmp.exists():tmp.unlink()

def _validate(data,symbol):
    if not isinstance(data,dict) or data.get('symbol')!=symbol or data.get('source')!='Yahoo Finance':raise ValueError('缓存来源或代码不匹配')
    if not data.get('timezone') or not data.get('currency'):raise ValueError('缓存缺少时区或币种')
    bars=data.get('bars')
    if not isinstance(bars,list) or not 0<len(bars)<=100000:raise ValueError('缓存历史不合法')
    last=''
    for b in bars:
        stamp=b['time'];date.fromisoformat(stamp)
        if stamp<=last:raise ValueError('缓存日期未排序或重复')
        last=stamp
        values=[b[k] for k in ('open','high','low','close')]
        if any(isinstance(v,bool) or not isinstance(v,(int,float)) or not math.isfinite(v) for v in values):raise ValueError('缓存OHLC不合法')
        o,h,l,c=values
        if h<max(o,c) or l>min(o,c) or h<l:raise ValueError('缓存OHLC范围不合法')
        volume=b.get('volume')
        if volume is not None and (isinstance(volume,bool) or not isinstance(volume,(int,float)) or not math.isfinite(volume) or volume<0):raise ValueError('缓存成交量不合法')
        if b.get('complete') is not None and type(b['complete']) is not bool:raise ValueError('缓存收盘状态不合法')
    for d in data.get('excluded_dates',[]):date.fromisoformat(d)
    return data

def _read(path,symbol,normalize,now):
    doc=_strict_json(path)
    fetched=doc['fetched_at'];full=doc.get('last_full_at',fetched)
    if not isinstance(fetched,(int,float)) or not 0<=fetched<=now or not isinstance(full,(int,float)) or not 0<=full<=fetched:raise ValueError('缓存时间不合法')
    if doc.get('schema')==2:
        data=_validate(doc['data'],symbol)
    else:
        data=normalize(doc['payload'],symbol,allow_partial=True,snapshot_at=fetched)
    return dict(schema=2,data=data,fetched_at=fetched,last_full_at=full,last_error=doc.get('last_error'),last_attempt_at=doc.get('last_attempt_at',fetched),history_mode=doc.get('history_mode','legacy'),history_scope=doc.get('history_scope','standard'),last_attempt_scope=doc.get('last_attempt_scope','standard'))

def _result(doc,status,error=None,mode=None):
    data=copy.deepcopy(doc['data'])
    data.update(fetched_at=doc['fetched_at'],status=status,error=error,history_mode=mode or doc.get('history_mode','local'),
                last_full_at=doc['last_full_at'],history_bars=len(data['bars']),history_scope=doc.get('history_scope','standard'))
    data['storage']='SQLite'
    return data

def _start(day,days):return int(datetime.combine(date.fromisoformat(day)-timedelta(days=days),datetime.min.time(),timezone.utc).timestamp())

def _degraded(old,new,full=False):
    incoming={b['time'] for b in new['bars']}
    if new['bars'][-1]['time']<old['bars'][-1]['time']:raise ValueError('新响应最新有效日期落后，保留原历史')
    # Full reconciliation was explicitly requested from the original earliest
    # date, so it may not silently discard the old beginning either.
    missing=[b['time'] for b in old['bars'] if (full or b['time']>=new['bars'][0]['time']) and b['time'] not in incoming]
    if missing:raise ValueError('新响应缺少原历史中的有效日期，保留原历史')
    if set(new.get('excluded_dates',[]))&{b['time'] for b in old['bars']}:raise ValueError('新响应有原有效日期变为无效，保留原历史')

def _reconcile_needed(old,new):
    if any(old.get(k)!=new.get(k) for k in ('source','currency','timezone','basis')):return True
    prior={b['time']:b for b in old['bars']}
    overlap=[b for b in new['bars'] if b['time'] in prior]
    if not overlap:return True
    for b in overlap:
        before=prior[b['time']]
        if before.get('complete') is True and b.get('complete') is True:
            for k in ('open','high','low','close','volume'):
                x,y=before.get(k),b.get(k)
                if x is None or y is None:
                    if x!=y:return True
                elif not math.isclose(x,y,rel_tol=1e-7,abs_tol=1e-6):return True
    for kind,events in new.get('actions',{}).items():
        old_events=old.get('actions',{}).get(kind,{})
        if any(old_events.get(key)!=value for key,value in events.items()):return True
    return False

def _merge(old,new):
    rows={b['time']:b for b in old['bars']};rows.update({b['time']:b for b in new['bars']})
    data=copy.deepcopy(new);data['bars']=[rows[d] for d in sorted(rows)]
    valid={b['time'] for b in new['bars']}
    excluded=(set(old.get('excluded_dates',[]))-valid)|set(new.get('excluded_dates',[]))
    data['excluded_dates']=sorted(excluded);data['quality']='incomplete' if excluded else 'valid'
    actions=copy.deepcopy(old.get('actions',{}))
    for kind,events in new.get('actions',{}).items():actions.setdefault(kind,{}).update(events)
    data['actions']=actions
    data['source_latest_date']=max(old.get('source_latest_date',''),new.get('source_latest_date',''))
    return data

def update_history(symbol,fetch,normalize,path,force=False,now=None,expand=False):
    """fetch(None) -> initial5y, fetch(epoch) -> bounded period from that epoch."""
    path=Path(path);now=time.time() if now is None else now
    old=None
    try:old=_read(path,symbol,normalize,now)
    except (OSError,ValueError,KeyError,TypeError):pass
    if old:
        attempt=old.get('last_attempt_at')
        if old.get('last_error') and isinstance(attempt,(int,float)) and 0<=now-attempt<RETRY_SECONDS and (not expand or old.get('history_scope')=='max' or old.get('last_attempt_scope')=='max'):
            return _result(old,'fallback',old['last_error'],mode='local')
        if not (expand and old.get('history_scope')!='max') and now-old['fetched_at']<(60 if force else 300):return _result(old,'cached',mode='local')
    try:
        expansion=expand and (not old or old.get('history_scope')!='max')
        full=expansion or not old or now-old['last_full_at']>=FULL_INTERVAL
        start=None if not old else _start(old['data']['bars'][0]['time'],1) if full else _start(old['data']['bars'][-1]['time'],OVERLAP_DAYS)
        if expansion or full and old and old.get('history_scope')=='max':start=0
        new=normalize(fetch(start),symbol,allow_partial=True,snapshot_at=now)
        if old:
            _degraded(old['data'],new,full=full)
            if not full and _reconcile_needed(old['data'],new):
                full=True
                new=normalize(fetch(_start(old['data']['bars'][0]['time'],1)),symbol,allow_partial=True,snapshot_at=now)
                _degraded(old['data'],new,full=True)
            if not full:new=_merge(old['data'],new)
        doc=dict(schema=2,data=new,fetched_at=now,last_full_at=now if full else old['last_full_at'],last_attempt_at=now,last_error=None,history_mode='full' if full else 'incremental',history_scope='max' if expansion else old.get('history_scope','standard') if old else 'standard')
        _validate(new,symbol);atomic_json(path,doc)
        return _result(doc,'updated')
    except Exception as exc:
        if old:
            old.update(last_error=str(exc)[:2000],last_attempt_at=now,last_attempt_scope='max' if expand else 'standard')
            try:atomic_json(path,old)
            except OSError:pass
            return _result(old,'fallback',old['last_error'],mode='local')
        raise ValueError('获取行情失败：'+str(exc)) from exc

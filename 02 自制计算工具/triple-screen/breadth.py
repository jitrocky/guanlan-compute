"""Breadth proxies from a saved full-universe scan, never the candidate list alone."""
import gzip
import json
import math
from pathlib import Path

ROOT=Path(__file__).resolve().parent
_CACHE={}

def breadth_rows(series,days=60):
    all_dates=sorted({b['date'] for bars in series for b in bars})
    previous={d:all_dates[i-1] if i else None for i,d in enumerate(all_dates)}
    dates=all_dates[-days:]
    rows={d:{'date':d,'advances':0,'declines':0,'unchanged':0,'advVolume':0,'decVolume':0,'eligible':0,'newHighs':0,'newLows':0,'nhnlEligible':0} for d in dates}
    for bars in series:
        for i,b in enumerate(bars):
            if b['date'] not in rows or i<1 or bars[i-1]['date']!=previous[b['date']]:continue
            r=rows[b['date']];delta=b['close']-bars[i-1]['close'];r['eligible']+=1
            if delta>0:r['advances']+=1;r['advVolume']+=b['volume']
            elif delta<0:r['declines']+=1;r['decVolume']+=b['volume']
            else:r['unchanged']+=1
            if i>=252:
                past=bars[i-252:i];r['nhnlEligible']+=1
                if b['high']>=max(x['high'] for x in past):r['newHighs']+=1
                if b['low']<=min(x['low'] for x in past):r['newLows']+=1
    result=[];ad=0
    for d in dates:
        r=rows[d];r['netAdvances']=r['advances']-r['declines'];ad+=r['netAdvances'];r['ad']=ad
        r['nhnl']=r['newHighs']-r['newLows'] if r['nhnlEligible'] else None
        r['trin']=(r['advances']/r['declines'])/(r['advVolume']/r['decVolume']) if min(r['advances'],r['declines'],r['advVolume'],r['decVolume'])>0 else None
        result.append(r)
    return result

def latest_breadth(group='SP500'):
    if group not in ['SP500','TSX60']:raise ValueError('仅支持SP500或TSX60已保存股票池代理')
    reports=sorted((ROOT/'scans').glob('????-??-??/full/results.json'))
    if not reports:raise ValueError('尚无完整股票池扫描快照，请先运行盘后扫描')
    path=reports[-1];key=(str(path),path.stat().st_mtime_ns,group)
    if key in _CACHE:return _CACHE[key]
    report=json.loads(path.read_text(encoding='utf-8'));universe=report.get('universe',{}).get(group,{})
    members=universe.get('members',[])
    if not members:raise ValueError('最新扫描缺少该股票池成员记录')
    series=[];excluded=[];sources=set()
    for m in members:
        symbol=m['symbol'];p=path.parent/(symbol+'.quotes.json.gz')
        try:
            with gzip.open(p,'rt',encoding='utf-8') as f:q=json.load(f)
            bars=[b for b in q['bars'] if b['date']<=report['scanDate']]
            seen=set()
            for b in bars:
                if b['date'] in seen:raise ValueError('重复日期')
                seen.add(b['date'])
                if not all(isinstance(b.get(k),(int,float)) and math.isfinite(b[k]) for k in ['open','high','low','close','volume']):raise ValueError('OHLCV不完整')
                if min(b[k] for k in ['open','high','low','close'])<=0 or b['volume']<0 or b['high']<max(b['open'],b['close'],b['low']) or b['low']>min(b['open'],b['close'],b['high']):raise ValueError('OHLCV非法')
            bars.sort(key=lambda b:b['date'])
            if not bars or bars[-1]['date']!=report['scanDate']:raise ValueError('缺少目标交易日日线')
            if len(bars)<2:raise ValueError('缺少前一日')
            sources.add(q.get('source','未知'));series.append(bars)
        except Exception as exc:excluded.append({'symbol':symbol,'error':str(exc)})
    if not series:raise ValueError('没有可用的目标日股票池快照')
    rows=breadth_rows(series)
    result={'group':group,'scanDate':report['scanDate'],'universeAsOf':universe.get('asOf'),'universeSource':universe.get('source'),'planned':len(members),'loaded':len(series),'excluded':excluded,'sources':sorted(sources),'rows':rows,
            'note':'股票池代理，非NYSE／NASDAQ／TSX全交易所官方广度。固定采用本次扫描股票池回算，存在成分选择及幸存者偏差；52周按此前252根有效日线近似。A/D在所示窗口前归零，只比较本窗口变化，不与其他起点数值比较。不同证券的成交量为原始股数，跨股价或拆股口径不可视为资金流。'}
    _CACHE.clear();_CACHE[key]=result
    return result

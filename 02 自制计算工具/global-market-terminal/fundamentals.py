"""Annual reported financial metrics, kept separate from quote currency and dates."""
from datetime import date
import json
import math
from pathlib import Path
import time
from urllib.parse import quote
from market import fetch_json, validate_symbol
from history_store import _strict_json,atomic_json

FINANCIAL_FIELDS=['annualRevenue','annualProfit','revenueGrowth','profitGrowth','epsGrowth','roe','netMargin','debtAssets','operatingCashFlow','freeCashFlow','cashFlowMargin']
TYPES=['annualTotalRevenue','annualNetIncome','annualStockholdersEquity','annualTotalAssets','annualTotalDebt','annualOperatingCashFlow','annualCapitalExpenditure','annualDilutedEPS']
ROOT=Path(__file__).resolve().parent

def normalize_financials(payload,symbol,today=None):
    today=date.fromisoformat(today) if today else date.today()
    rows={key:{} for key in TYPES}
    result=payload.get('timeseries',{}).get('result') or []
    for item in result:
        symbols=item.get('meta',{}).get('symbol',[])
        if symbols and symbol not in symbols:raise ValueError('财务来源代码不匹配')
        for key in TYPES:
            for row in item.get(key,[]):
                if row.get('periodType')!='12M':continue
                stamp=row.get('asOfDate');value=row.get('reportedValue',{}).get('raw');currency=row.get('currencyCode')
                try:dt=date.fromisoformat(stamp)
                except (ValueError,TypeError):continue
                if dt>today or not currency or isinstance(value,bool) or not isinstance(value,(int,float)) or not math.isfinite(value):continue
                if stamp in rows[key] and rows[key][stamp]!=(value,currency):raise ValueError('财务来源同一期存在冲突值')
                rows[key][stamp]=(value,currency)
    revenue=rows['annualTotalRevenue']
    if not revenue:raise ValueError('来源没有可用年度营收记录')
    current=max(revenue);stamp=date.fromisoformat(current);currency=revenue[current][1]
    previous=sorted(d for d in revenue if 330<=(stamp-date.fromisoformat(d)).days<=400)
    prior=previous[-1] if previous else None
    def value(key,when=current):
        r=rows[key].get(when)
        return r[0] if r and r[1]==currency else None
    def ratio(top,bottom):return top/bottom*100 if top is not None and bottom is not None and bottom>0 else None
    def growth(key):
        a=value(key);b=value(key,prior) if prior else None
        return (a/b-1)*100 if a is not None and b is not None and b>0 else None
    rev=value('annualTotalRevenue');profit=value('annualNetIncome');equity=value('annualStockholdersEquity')
    prior_equity=value('annualStockholdersEquity',prior) if prior else None
    average_equity=(equity+prior_equity)/2 if equity is not None and equity>0 and prior_equity is not None and prior_equity>0 else None
    ocf=value('annualOperatingCashFlow');capex=value('annualCapitalExpenditure')
    debt=value('annualTotalDebt');assets=value('annualTotalAssets')
    numbers=dict(annualRevenue=rev,annualProfit=profit,revenueGrowth=growth('annualTotalRevenue'),profitGrowth=growth('annualNetIncome'),epsGrowth=growth('annualDilutedEPS'),
                 roe=ratio(profit,average_equity),netMargin=ratio(profit,rev),debtAssets=ratio(debt,assets) if debt is not None and debt>=0 else None,
                 operatingCashFlow=ocf,freeCashFlow=ocf-abs(capex) if ocf is not None and capex is not None else None,cashFlowMargin=ratio(ocf,rev))
    stale=(today-stamp).days>550
    status='stale' if stale else 'partial' if any(v is None for v in numbers.values()) else 'ok'
    warning='财报期末已超过550天，财务数值不参与筛选' if stale else '部分年度字段缺失或口径/日期不匹配' if status=='partial' else ''
    if stale:numbers={k:None for k in FINANCIAL_FIELDS}
    return dict(**numbers,financialStatus=status,financialDate=current,financialCurrency=currency,financialIssue=warning,
                financialSource='Yahoo Finance · 年度已报告财务（12M）')

def get_financials(symbol):
    symbol=validate_symbol(symbol);path=ROOT/'financial-cache'/(quote(symbol,safe='')+'.json');now=time.time()
    try:
        saved=_strict_json(path)
        if 0<=now-saved['fetched_at']<86400:
            data=normalize_financials(saved['payload'],symbol)
            return {**data,'financialFetchedAt':saved['fetched_at']}
    except (OSError,ValueError,TypeError,KeyError):pass
    try:
        error=None
        for host in ['query1.finance.yahoo.com','query2.finance.yahoo.com']:
            try:
                url=f'https://{host}/ws/fundamentals-timeseries/v1/finance/timeseries/{quote(symbol,safe="")}?type={",".join(TYPES)}&period1=1577836800&period2={int(now)}'
                payload=fetch_json(url);data=normalize_financials(payload,symbol);error=None;break
            except Exception as exc:error=exc
        if error:raise error
        atomic_json(path,{'fetched_at':now,'payload':payload})
        return {**data,'financialFetchedAt':now}
    except Exception as exc:
        return {**{k:None for k in FINANCIAL_FIELDS},'financialStatus':'missing','financialDate':None,'financialCurrency':None,
                'financialIssue':str(exc),'financialSource':'Yahoo Finance · 年度财务','financialFetchedAt':None}

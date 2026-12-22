"""Provider symbol directory. Live session metadata overrides conservative defaults.

Directory membership is not a promise of upstream data availability or broker access.
"""
import re

# id, Chinese label, Yahoo suffixes, IANA timezone, currency, fallback close,
# example. Fallback closes are conservative; source session-end timestamps win.
_ROWS=[
 ('US','美国','', 'America/New_York','USD','16:00','AAPL'),
 ('CA','加拿大','.TO,.V,.NE,.CN','America/Toronto','CAD','16:00','RY.TO'),
 ('SH','中国·上海','.SS','Asia/Shanghai','CNY','15:00','600519.SS'),
 ('SZ','中国·深圳','.SZ','Asia/Shanghai','CNY','15:00','000001.SZ'),
 ('BJ','中国·北京','.BJ','Asia/Shanghai','CNY','15:00','430047.BJ'),
 ('HK','中国·香港','.HK','Asia/Hong_Kong','HKD','16:10','0700.HK'),
 ('TW','中国·台湾上市','.TW','Asia/Taipei','TWD','13:30','2330.TW'),
 ('TWO','中国·台湾上柜','.TWO','Asia/Taipei','TWD','13:30','6488.TWO'),
 ('JP','日本','.T','Asia/Tokyo','JPY','15:30','7203.T'),
 ('KR','韩国·KOSPI','.KS','Asia/Seoul','KRW','15:30','005930.KS'),
 ('KQ','韩国·KOSDAQ','.KQ','Asia/Seoul','KRW','15:30','035900.KQ'),
 ('SG','新加坡','.SI','Asia/Singapore','SGD','17:15','D05.SI'),
 ('AU','澳大利亚','.AX','Australia/Sydney','AUD','16:15','BHP.AX'),
 ('NZ','新西兰','.NZ','Pacific/Auckland','NZD','17:00','AIR.NZ'),
 ('IN','印度·NSE','.NS','Asia/Kolkata','INR','15:30','RELIANCE.NS'),
 ('BSE','印度·BSE','.BO','Asia/Kolkata','INR','15:30','500325.BO'),
 ('GB','英国','.L','Europe/London','GBP','16:35','VOD.L'),
 ('DE','德国','.DE,.F,.BE,.DU,.HM,.HA,.MU,.SG','Europe/Berlin','EUR','17:45','SAP.DE'),
 ('FR','法国','.PA','Europe/Paris','EUR','17:40','MC.PA'),
 ('NL','荷兰','.AS','Europe/Amsterdam','EUR','17:40','ASML.AS'),
 ('BE','比利时','.BR','Europe/Brussels','EUR','17:40','ABI.BR'),
 ('PT','葡萄牙','.LS','Europe/Lisbon','EUR','16:40','EDP.LS'),
 ('ES','西班牙','.MC','Europe/Madrid','EUR','17:40','SAN.MC'),
 ('IT','意大利','.MI','Europe/Rome','EUR','17:40','ENI.MI'),
 ('CH','瑞士','.SW','Europe/Zurich','CHF','17:40','NESN.SW'),
 ('AT','奥地利','.VI','Europe/Vienna','EUR','17:40','OMV.VI'),
 ('IE','爱尔兰','.IR','Europe/Dublin','EUR','16:40','KRX.IR'),
 ('SE','瑞典','.ST','Europe/Stockholm','SEK','17:35','VOLV-B.ST'),
 ('NO','挪威','.OL','Europe/Oslo','NOK','16:30','EQNR.OL'),
 ('DK','丹麦','.CO','Europe/Copenhagen','DKK','17:05','NOVO-B.CO'),
 ('FI','芬兰','.HE','Europe/Helsinki','EUR','18:35','NOKIA.HE'),
 ('IS','冰岛','.IC','Atlantic/Reykjavik','ISK','15:35','ICEAIR.IC'),
 ('PL','波兰','.WA','Europe/Warsaw','PLN','17:10','PKN.WA'),
 ('CZ','捷克','.PR','Europe/Prague','CZK','16:30','CEZ.PR'),
 ('HU','匈牙利','.BD','Europe/Budapest','HUF','17:20','OTP.BD'),
 ('GR','希腊','.AT','Europe/Athens','EUR','17:30','OPAP.AT'),
 ('TR','土耳其','.IS','Europe/Istanbul','TRY','18:15','THYAO.IS'),
 ('ZA','南非','.JO','Africa/Johannesburg','ZAR','17:10','NPN.JO'),
 ('BR','巴西','.SA','America/Sao_Paulo','BRL','18:00','PETR4.SA'),
 ('MX','墨西哥','.MX','America/Mexico_City','MXN','15:15','WALMEX.MX'),
 ('CL','智利','.SN','America/Santiago','CLP','17:00','SQM-B.SN'),
 ('AR','阿根廷','.BA','America/Argentina/Buenos_Aires','ARS','17:00','GGAL.BA'),
 ('CO','哥伦比亚','.CL','America/Bogota','COP','16:00','ECOPETROL.CL'),
 ('SA','沙特阿拉伯','.SR','Asia/Riyadh','SAR','15:20','2222.SR'),
 ('QA','卡塔尔','.QA','Asia/Qatar','QAR','13:20','QNBK.QA'),
 ('EG','埃及','.CA','Africa/Cairo','EGP','14:30','COMI.CA'),
 ('IL','以色列','.TA','Asia/Jerusalem','ILS','17:35','TEVA.TA'),
 ('TH','泰国','.BK','Asia/Bangkok','THB','17:00','PTT.BK'),
 ('MY','马来西亚','.KL','Asia/Kuala_Lumpur','MYR','17:00','1155.KL'),
 ('ID','印度尼西亚','.JK','Asia/Jakarta','IDR','16:15','BBCA.JK'),
 ('PH','菲律宾','.PS','Asia/Manila','PHP','15:15','SM.PS'),
 ('PK','巴基斯坦','.KA','Asia/Karachi','PKR','17:00','OGDC.KA'),
]
MARKET_LIST=[]
for mid,name,suffixes,zone,currency,close,example in _ROWS:
    sunday=mid in ['SA','QA','EG']
    MARKET_LIST.append({'id':mid,'name':name,'suffixes':suffixes.split(',') if suffixes else [],
                        'timezone':zone,'currency':currency,'close':close,'example':example,
                        'weekStartDay':0 if sunday else 1,'weekEndDay':4 if sunday else 5})
MARKETS={m['id']:m for m in MARKET_LIST}

def exchange_symbol(query):
    """Convert explicit Canadian exchange codes; never guess the venue of bare codes."""
    symbol=str(query).strip().upper()
    if ':' not in symbol:return symbol
    prefix,raw=symbol.split(':',1)
    suffix={'TSX':'.TO','TSXV':'.V','CSE':'.CN','NEO':'.NE','CBOECA':'.NE'}.get(prefix)
    if not suffix or not re.fullmatch(r'[A-Z0-9][A-Z0-9.-]{0,24}',raw):
        raise ValueError('加拿大代码请使用 TSX:RY、TSXV:VIO、CSE:代码、NEO:代码，或行情源完整后缀')
    return raw.replace('.','-')+suffix

def market_for_symbol(symbol):
    upper=symbol.upper()
    for market in MARKET_LIST:
        if any(upper.endswith(s) for s in market['suffixes']):return dict(market)
    if '.' not in upper:return dict(MARKETS['US'])
    return {'id':'OTHER','name':'其他交易所（按来源元数据）','suffixes':[],
            'timezone':None,'currency':None,'close':None,'weekStartDay':1,'weekEndDay':5}

def qualify_symbol(query,market_id='AUTO'):
    symbol=exchange_symbol(query)
    if not re.fullmatch(r'[A-Z0-9][A-Z0-9.-]{0,29}',symbol):
        raise ValueError('请输入有效代码，例如 AAPL、0700.HK、600519.SS、7203.T')
    if market_id=='AUTO':
        if symbol.isdigit():raise ValueError('纯数字代码有歧义，请先选择市场或补全交易所后缀')
        return symbol
    if market_id not in MARKETS:raise ValueError('未知市场')
    market=MARKETS[market_id]
    if '.' in symbol:
        if market_for_symbol(symbol)['id']!=market_id:raise ValueError('代码后缀与所选市场不一致')
        return symbol
    if market_id=='US':
        if not re.search('[A-Z]',symbol):raise ValueError('美股代码应包含字母')
        return symbol
    if market_id in ['HK','SH','SZ','BJ','JP','TW','TWO','KR','KQ']:
        if not symbol.isdigit():raise ValueError('所选市场请使用数字代码，或从名称候选中选择')
        width=4 if market_id=='HK' else 6 if market_id in ['SH','SZ','BJ','KR','KQ'] else 0
        if width:symbol=symbol.zfill(width)
    return symbol+market['suffixes'][0]

def is_us_symbol(symbol):
    return market_for_symbol(symbol)['id']=='US' and bool(re.fullmatch(r'[A-Z][A-Z0-9-]{0,29}',symbol))

"""Local transactional SQLite store. No network and no deletion of legacy files."""
from contextlib import contextmanager
import copy
import json
import math
from pathlib import Path
import sqlite3
import threading
import time
from urllib.parse import unquote

ROOT=Path(__file__).resolve().parent
DB_PATH=ROOT/'data'/'market.sqlite3'
CACHE_DIRS={'cache','financial-cache','event-cache','calculation-cache'}

def dumps(value):return json.dumps(value,ensure_ascii=False,allow_nan=False,separators=(',',':'))
def loads(value):
    def reject(value):raise ValueError('本地数据含非有限数字')
    return json.loads(value,parse_constant=reject)

class Database:
    def __init__(self,path=DB_PATH):
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True)
        with self.connection() as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript('''
            CREATE TABLE IF NOT EXISTS history_meta(symbol TEXT PRIMARY KEY, document TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS daily_bars(
              symbol TEXT NOT NULL,time TEXT NOT NULL,open REAL NOT NULL,high REAL NOT NULL,low REAL NOT NULL,close REAL NOT NULL,volume REAL,complete INTEGER,
              PRIMARY KEY(symbol,time),CHECK(high>=open AND high>=close AND low<=open AND low<=close AND high>=low),
              CHECK(volume IS NULL OR volume>=0),CHECK(complete IS NULL OR complete IN(0,1)),
              FOREIGN KEY(symbol) REFERENCES history_meta(symbol) ON DELETE CASCADE) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS source_cache(key TEXT PRIMARY KEY,document TEXT NOT NULL,updated_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS research_runs(id TEXT PRIMARY KEY,status TEXT NOT NULL,document TEXT NOT NULL,updated_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS research_cases(run_id TEXT NOT NULL,id TEXT NOT NULL,position INTEGER NOT NULL,symbol TEXT NOT NULL,document TEXT NOT NULL,
              PRIMARY KEY(run_id,id),FOREIGN KEY(run_id) REFERENCES research_runs(id) ON DELETE CASCADE);
            CREATE INDEX IF NOT EXISTS cases_symbol ON research_cases(symbol);
            CREATE INDEX IF NOT EXISTS cases_run_position ON research_cases(run_id,position);
            CREATE TABLE IF NOT EXISTS migrations(key TEXT PRIMARY KEY,document TEXT NOT NULL);
            PRAGMA user_version=1;
            ''')
    @contextmanager
    def connection(self):
        db=sqlite3.connect(self.path,timeout=30)
        db.execute('PRAGMA foreign_keys=ON');db.execute('PRAGMA synchronous=NORMAL')
        try:
            with db:yield db
        finally:db.close()
    def write_history(self,symbol,doc):
        doc=copy.deepcopy(doc);bars=doc['data'].pop('bars')
        if doc['data'].get('symbol')!=symbol or not bars:raise ValueError('日线代码不匹配或历史为空')
        values=[];seen=set()
        for b in bars:
            from datetime import date
            if date.fromisoformat(b['time']).isoformat()!=b['time'] or b['time'] in seen:raise ValueError('日线日期不合法或重复')
            seen.add(b['time'])
            for key in ('open','high','low','close','volume'):
                v=b.get(key)
                if key=='volume' and v is None:continue
                if isinstance(v,bool) or not isinstance(v,(float,int)) or not math.isfinite(v):raise ValueError('日线数值不合法')
            if b.get('complete') is not None and type(b['complete']) is not bool:raise ValueError('收盘状态不合法')
            values.append((symbol,b['time'],b['open'],b['high'],b['low'],b['close'],b.get('volume'),None if b.get('complete') is None else int(b['complete'])))
        encoded=dumps(doc)
        with self.connection() as db:
            db.execute('INSERT INTO history_meta VALUES(?,?) ON CONFLICT(symbol) DO UPDATE SET document=excluded.document',(symbol,encoded))
            db.execute('CREATE TEMP TABLE incoming_dates(time TEXT PRIMARY KEY)')
            db.executemany('INSERT INTO incoming_dates VALUES(?)',((v[1],) for v in values))
            db.execute('DELETE FROM daily_bars WHERE symbol=? AND NOT EXISTS(SELECT 1 FROM incoming_dates i WHERE i.time=daily_bars.time)',(symbol,))
            db.executemany('''INSERT INTO daily_bars VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(symbol,time) DO UPDATE SET
              open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,volume=excluded.volume,complete=excluded.complete
              WHERE open IS NOT excluded.open OR high IS NOT excluded.high OR low IS NOT excluded.low OR close IS NOT excluded.close OR volume IS NOT excluded.volume OR complete IS NOT excluded.complete''',values)
    def bars(self,symbol,start=None,end=None,db=None):
        query='SELECT time,open,high,low,close,volume,complete FROM daily_bars WHERE symbol=?';args=[symbol]
        if start is not None:query+=' AND time>=?';args.append(start)
        if end is not None:query+=' AND time<=?';args.append(end)
        query+=' ORDER BY time'
        def read(connection):return [dict(time=r[0],open=r[1],high=r[2],low=r[3],close=r[4],volume=r[5],complete=None if r[6] is None else bool(r[6])) for r in connection.execute(query,args)]
        if db is not None:return read(db)
        with self.connection() as connection:return read(connection)
    def read_history(self,symbol):
        with self.connection() as db:
            db.execute('BEGIN')
            row=db.execute('SELECT document FROM history_meta WHERE symbol=?',(symbol,)).fetchone()
            if row is None:raise FileNotFoundError(symbol)
            doc=loads(row[0]);doc['data']['bars']=self.bars(symbol,db=db)
            if not doc['data']['bars']:raise ValueError('数据库日线快照为空')
            return doc
    def write_cache(self,key,value):
        with self.connection() as db:db.execute('INSERT INTO source_cache VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET document=excluded.document,updated_at=excluded.updated_at',(key,dumps(value),time.time()))
    def read_cache(self,key):
        with self.connection() as db:row=db.execute('SELECT document FROM source_cache WHERE key=?',(key,)).fetchone()
        if row is None:raise FileNotFoundError(key)
        return loads(row[0])
    def write_research(self,run):
        value={k:v for k,v in run.items() if not k.startswith('_')};records=value.pop('records',[])
        with self.connection() as db:
            db.execute('INSERT INTO research_runs VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET status=excluded.status,document=excluded.document,updated_at=excluded.updated_at',(run['id'],run['status'],dumps(value),time.time()))
            db.execute('DELETE FROM research_cases WHERE run_id=?',(run['id'],))
            db.executemany('INSERT INTO research_cases VALUES(?,?,?,?,?)',((run['id'],r['id'],i,r['symbol'],dumps(r)) for i,r in enumerate(records)))
    def read_research(self,key):
        with self.connection() as db:
            db.execute('BEGIN');row=db.execute('SELECT document FROM research_runs WHERE id=?',(key,)).fetchone()
            if row is None:raise FileNotFoundError(key)
            run=loads(row[0]);run['records']=[loads(r[0]) for r in db.execute('SELECT document FROM research_cases WHERE run_id=? ORDER BY position',(key,))];return run
    def list_research(self):
        with self.connection() as db:return [dict(id=r[0],status=r[1],updated_at=r[2]) for r in db.execute('SELECT id,status,updated_at FROM research_runs ORDER BY updated_at DESC LIMIT 100')]
    def interrupt_runs(self):
        for run in self.list_research():
            if run['status'] in ('running','cancelling'):
                saved=self.read_research(run['id']);saved.update(status='interrupted',error='服务重启，保留已保存案例，请重新研究未完成部分');self.write_research(saved)
    def integrity_check(self):
        with self.connection() as db:return db.execute('PRAGMA integrity_check').fetchone()[0]
    def stats(self):
        with self.connection() as db:
            result={name:db.execute('SELECT count(*) FROM '+table).fetchone()[0] for name,table in [('symbols','history_meta'),('daily_bars','daily_bars'),('cached_sources','source_cache'),('research_runs','research_runs'),('research_cases','research_cases')]}
        return dict(path=str(self.path),engine='SQLite',**result)

_db=None;_lock=threading.Lock()
def get_database():
    global _db
    with _lock:
        if _db is None:_db=Database()
    return _db

def cache_key(path):
    path=Path(path).resolve()
    if path.parent.parent==ROOT and path.parent.name in CACHE_DIRS and path.suffix=='.json':return path.parent.name+'/'+path.name
    return None

def _read_cached_document(path):
    key=cache_key(path)
    if key is None:return None
    db=get_database()
    try:return db.read_history(unquote(Path(path).stem)) if key.startswith('cache/') else db.read_cache(key)
    except FileNotFoundError:
        # Migration is performed once at startup. A file created later may be
        # imported on demand; a DB snapshot always takes precedence.
        value=loads(Path(path).read_text(encoding='utf-8'))
        if key.startswith('cache/'):
            from history_store import _validate
            from market import normalize
            symbol=unquote(Path(path).stem)
            if value.get('schema')!=2:value=dict(schema=2,data=normalize(value['payload'],symbol,True,snapshot_at=value['fetched_at']),fetched_at=value['fetched_at'],last_full_at=value['fetched_at'],history_scope='standard')
            _validate(value['data'],symbol);db.write_history(symbol,value)
        else:db.write_cache(key,value)
        return value

def _write_cached_document(path,value):
    key=cache_key(path)
    if key is None:return False
    db=get_database()
    if key.startswith('cache/'):db.write_history(unquote(Path(path).stem),value)
    else:db.write_cache(key,value)
    return True

def read_cached_document(path):
    try:return _read_cached_document(path)
    except sqlite3.Error as exc:raise OSError('SQLite读取失败：'+str(exc)) from exc

def write_cached_document(path,value):
    try:return _write_cached_document(path,value)
    except sqlite3.Error as exc:raise OSError('SQLite写入失败：'+str(exc)) from exc

def migrate_legacy():
    db=get_database();report=dict(imported=0,existing=0,errors=[])
    with db.connection() as connection:
        histories={r[0] for r in connection.execute('SELECT symbol FROM history_meta')}
        caches={r[0] for r in connection.execute('SELECT key FROM source_cache')}
    for directory in sorted(CACHE_DIRS):
        for path in sorted((ROOT/directory).glob('*.json')):
            try:
                key=cache_key(path);symbol=unquote(path.stem)
                if symbol in histories if directory=='cache' else key in caches:
                    report['existing']+=1;continue
                read_cached_document(path);report['imported']+=1
                if directory=='cache':histories.add(symbol)
                else:caches.add(key)
            except Exception as exc:report['errors'].append(dict(file=str(path),error=str(exc)))
    with db.connection() as connection:connection.execute('INSERT OR REPLACE INTO migrations VALUES(?,?)',('legacy-json',dumps(report)))
    return report

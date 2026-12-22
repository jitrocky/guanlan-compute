"""Nonblocking search across official Canadian listing directories cached in SQLite."""
import threading
import time
import unicodedata
from database import get_database
from market_universes import full_universe,CANADA_COVERAGE_VERSION
from markets import exchange_symbol

_lock=threading.Lock()
_thread=None
_attempt=None
_error=None
def _refresh():
    global _error
    try:
        value=full_universe('all_ca')
        with _lock:_error=value.get('directoryError')
    except Exception as exc:
        with _lock:_error=str(exc)

def _text(value):
    return ''.join(c for c in unicodedata.normalize('NFKD',str(value).casefold()) if not unicodedata.combining(c))

def canadian_search(query,store=None,refresh=True,now=None):
    global _thread,_attempt
    now=time.time() if now is None else now
    store=store or get_database()
    try:document=store.read_cache('universe/all_ca')
    except (FileNotFoundError,ValueError,OSError):document=None
    age=now-document.get('fetched_at',0) if document else float('inf')
    usable=document is not None and 0<=age<7*86400
    current=usable and age<86400 and document.get('coverageVersion')==CANADA_COVERAGE_VERSION
    if refresh and not current:
        with _lock:
            if (_thread is None or not _thread.is_alive()) and (_attempt is None or now-_attempt>=300):
                _attempt=now;_thread=threading.Thread(target=_refresh,daemon=True,name='canadian-listing-directory');_thread.start()
    with _lock:
        pending=_thread is not None and _thread.is_alive()
        error=_error
    members=document.get('members',[]) if usable else []
    directory=dict(status='cached' if current else 'stale' if usable else 'missing',count=len(members),counts=document.get('counts',{}) if usable else {},asOf=document.get('asOf') if usable else None,refreshing=pending,error=error,basis=document.get('basis','') if usable else '',excludedSymbols=document.get('excludedSymbols',0) if usable else 0)
    try:canonical=exchange_symbol(query)
    except ValueError:return dict(results=[],directory=directory)
    q=_text(query).strip();normalized=_text(canonical)
    tokens=q.split()
    if not q:return dict(results=[],directory=directory)
    def matches(row):
        if ':' in query:return row['symbol']==canonical
        return all(t in _text(row['symbol']+' '+row.get('name','')+' '+row.get('exchange','')) for t in tokens)
    def rank(row):
        symbol=_text(row['symbol']);stem=symbol.rsplit('.',1)[0]
        return (0 if symbol==normalized or stem==normalized.replace('.','-') else 1 if stem.startswith(normalized) else 2,symbol)
    results=sorted((row for row in members if matches(row)),key=rank)[:25]
    return dict(results=results,directory=directory)

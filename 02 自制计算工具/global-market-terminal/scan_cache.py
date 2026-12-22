"""Persist calculations keyed by confirmed market inputs and algorithm revision."""
import copy
import hashlib
import json
from history_store import atomic_json, _strict_json

def cached_calculation(data,calculate,revision,path,parameters=None):
    inputs={k:data.get(k) for k in ('symbol','source','currency','timezone','basis')}
    inputs.update(revision=revision,parameters=parameters,bars=[{k:b.get(k) for k in ('time','open','high','low','close','volume')} for b in data['bars'] if b.get('complete') is True])
    fingerprint=hashlib.sha256(json.dumps(inputs,sort_keys=True,allow_nan=False).encode()).hexdigest()
    try:
        saved=_strict_json(path)
        if saved['fingerprint']==fingerprint and isinstance(saved['metrics'],dict):
            return dict(copy.deepcopy(saved['metrics']),calculation_cached=True)
    except (OSError,ValueError,KeyError,TypeError):pass
    metrics=calculate(data)
    try:atomic_json(path,dict(fingerprint=fingerprint,metrics=metrics))
    except OSError:pass
    return dict(copy.deepcopy(metrics),calculation_cached=False)

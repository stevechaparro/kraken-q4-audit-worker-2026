#!/usr/bin/env python3
from __future__ import annotations
import csv, gzip, hashlib, json, math, os, threading, time, traceback, zipfile
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

PAIR='XBTUSD'
TRADES_URL='https://api.kraken.com/0/public/Trades'
OHLC_URL='https://api.kraken.com/0/public/OHLC'
COUNT=1000
SLEEP=float(os.environ.get('KRAKEN_SLEEP','1.05'))
START_ISO=os.environ['START_ISO']
END_ISO=os.environ['END_ISO']
PART_NAME=os.environ.get('PART_NAME','kraken-part')
ROOT=Path('/tmp/kraken_job')
OUT=ROOT/PART_NAME
ZIP=ROOT/f'{PART_NAME}.zip'
PORT=int(os.environ.get('PORT','10000'))
state={'status':'STARTING','part':PART_NAME,'start':START_ISO,'end_exclusive':END_ISO,'pages':0,'expected_pages_min':None,'expected_trades':None,'normalized_trades':None,'message':'booting','download_ready':False}
lock=threading.Lock()

def setstate(**kw):
    with lock:
 state.update(kw)

def parse_iso(s):
 d=datetime.fromisoformat(s.replace('Z','+00:00'))
    if d.tzinfo is None:
 d=d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc)

def ns(d):
    return int(d.timestamp()*1_000_000_000)

def sha256(p):
 h=hashlib.sha256()
    with open(p,'rb') as f:
        for b in iter(lambda:f.read(1024*1024),b''):
 h.update(b)
    return h.hexdigest()

def api_get(url,params,timeout=45,retries=20):
 full=url+'?'+urlencode(params)
 headers={'User-Agent':'Kraken-Q4-Audit-Render/1.0'}
 delay=2.0
    for attempt in range(retries):
        try:
            with urlopen(Request(full,headers=headers),timeout=timeout) as r:
 raw=r.read()
 obj=json.loads(raw)
            if obj.get('error'):
 msg='; '.join(map(str,obj['error']))
                if 'Rate limit' in msg or 'Throttled' in msg:
                    setstate(message=f'rate limited; backoff {delay:.1f}s')
 time.sleep(delay)
 delay=min(delay*1.7,60)
                    continue
                raise RuntimeError(f'Kraken API error: {obj["error"]}')
            return obj
        except (HTTPError,URLError,TimeoutError,json.JSONDecodeError,OSError) as e:
            if attempt==retries-1:
                raise
            setstate(message=f'retry {attempt+1}/{retries}: {type(e).__name__}: {e}')
 time.sleep(delay)
 delay=min(delay*1.7,60)
    raise RuntimeError('unreachable')

def fetch_daily(start,end):
 obj=api_get(OHLC_URL,{'pair':PAIR,'interval':1440,'since':int(start.timestamp())})
 result=obj['result']
 key=next(k for k in result if k!='last')
 rows=[]
 total=0
    for x in result[key]:
 t=int(x[0])
        if t>=int(start.timestamp()) or t>=int(end.timestamp()):
            continue
 r={'timestamp':t,'date_utc':datetime.fromtimestamp(t,timezone.utc).date().isoformat(),'open':x[1],'high':x[2],'low':x[3],'close':x[4],'vwap':x[5],'volume':x[6],'trades':int(x[7])}
 rows.append(r)
 total+=r['trades']
 p=OUT/'kraken_daily_reference.csv'
    with p.open('w',newline='',encoding='utf-8') as f:
 w=csv.DictWriter(f,fieldnames=list(rows[0].keys()))
 w.writeheader()
 w.writerows(rows)
    return rows,total

def fetch_raw(start,end):
 rawdir=OUT/'raw_pages'
 rawdir.mkdir(parents=True,exist_ok=True)
 start_ns,end_ns=ns(start),ns(end)
 _,expected=fetch_daily(start,end)
 min_pages=math.ceil(expected/COUNT)
    setstate(status='FETCHING',expected_trades=expected,expected_pages_min=min_pages,message='fetching Kraken Trades pages')
    cursor=start_ns
 page=0
 raw_rows=0
 t0=time.time()
    while cursor

"""Local-only LedgerSync web UI and same-origin API. No frontend build step."""
import argparse
import csv
import io
import json
import os
from pathlib import Path
import secrets
import threading
import webbrowser
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlsplit, parse_qs
from src.ui import data

ROOT=Path(__file__).resolve().parent
WEB=ROOT/'web'
TOKEN=secrets.token_urlsafe(32)

def wire(value):
    if isinstance(value,dict): return {k:wire(v) for k,v in value.items()}
    if isinstance(value,list): return [wire(v) for v in value]
    if isinstance(value,int) and not isinstance(value,bool) and abs(value)>9007199254740991:return str(value)
    return data.normalize(value)

class Handler(BaseHTTPRequestHandler):
    def send(self,body,status=200,kind='application/json; charset=utf-8',download=None):
        if not isinstance(body,bytes):body=json.dumps(wire(body),ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header('Content-Type',kind)
        self.send_header('Content-Length',str(len(body)))
        self.send_header('Cache-Control','no-store')
        self.send_header('X-Content-Type-Options','nosniff')
        self.send_header('Referrer-Policy','no-referrer')
        self.send_header('Content-Security-Policy',"default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; script-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        if download:self.send_header('Content-Disposition',f'attachment; filename="{download}"')
        self.end_headers();self.wfile.write(body)
    def valid_host(self):
        return self.headers.get('Host','') in (f'localhost:{self.server.server_port}',f'127.0.0.1:{self.server.server_port}')
    def do_GET(self):
        if not self.valid_host():return self.send({'error':'Host rejected.'},403)
        parsed=urlsplit(self.path);path=parsed.path;q=parse_qs(parsed.query)
        try:
            if path=='/api/snapshot':
                snapshot=data.snapshot();snapshot['csrf_token']=TOKEN
                return self.send(snapshot)
            if path=='/api/operation':
                key=q.get('key',[''])[0];snapshot=data.snapshot()
                op=next((o for o in snapshot['operation_state'] if o['operation_key']==key),None)
                if not op:return self.send({'error':'Operation not found in loaded scope.'},404)
                return self.send(data.details(op,snapshot))
            if path in ('/api/report','/api/report.csv'):
                run=q.get('id',[''])[0];snapshot=data.snapshot()
                if not any(r['run_id']==run for r in snapshot['reconciliation_run']):return self.send({'error':'Report not found.'},404)
                rows=data.report_items(run,snapshot)
                if path.endswith('.csv'):
                    out=io.StringIO();fields=list(dict.fromkeys(k for r in rows for k in r))
                    w=csv.DictWriter(out,fieldnames=fields);w.writeheader()
                    for row in rows:w.writerow({k:("'"+v if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@')) else v) for k,v in row.items()})
                    return self.send(out.getvalue().encode('utf-8-sig'),kind='text/csv; charset=utf-8',download='reconciliation.csv')
                return self.send(rows)
            assets={'/':('index.html','text/html; charset=utf-8'),'/app.js':('app.js','text/javascript; charset=utf-8'),'/style.css':('style.css','text/css; charset=utf-8'),'/eclipse.css':('eclipse.css','text/css; charset=utf-8'),'/assets/reconciliation-sculpture.png':('assets/reconciliation-sculpture.png','image/png')}
            if path not in assets:return self.send({'error':'Not found'},404)
            file,mime=assets[path];return self.send((WEB/file).read_bytes(),kind=mime)
        except Exception as exc:
            print('Request failed:',type(exc).__name__,flush=True)
            self.send({'error':'Database request failed. Check DATABASE_URL and PostgreSQL. No demo fallback was used.'},503)
    def do_POST(self):
        if not self.valid_host():return self.send({'error':'Host rejected.'},403)
        if self.path!='/api/acknowledge':return self.send({'error':'Not found'},404)
        if self.headers.get('X-LedgerSync-Token')!=TOKEN:return self.send({'error':'Refresh the page before submitting.'},403)
        if self.headers.get('Sec-Fetch-Site','same-origin') not in ('same-origin','none'):return self.send({'error':'Origin rejected.'},403)
        try:
            size=int(self.headers.get('Content-Length',0))
            if not 0<size<=10000:return self.send({'error':'Invalid request size.'},400)
            payload=json.loads(self.rfile.read(size))
            actor=payload.get('actor','');note=payload.get('note','');case=payload.get('case_id','')
            if not all(isinstance(v,str) for v in (actor,note,case)) or len(actor)>64 or len(note)>2000:return self.send({'error':'Invalid review fields.'},400)
            data.acknowledge(case,note,actor);self.send({'ok':True})
        except ValueError as exc:self.send({'error':str(exc)},400)
        except Exception:self.send({'error':'Review was not saved. Refresh and try again.'},503)
    def log_message(self,fmt,*args):pass

def main():
    p=argparse.ArgumentParser();p.add_argument('--live',action='store_true');p.add_argument('--port',type=int,default=8520);p.add_argument('--no-browser',action='store_true');args=p.parse_args()
    if args.live and not os.getenv('DATABASE_URL'):raise SystemExit('Set DATABASE_URL before using --live.')
    os.environ['OFFLINE_DEMO']='false' if args.live else 'true'
    try:server=ThreadingHTTPServer(('127.0.0.1',args.port),Handler)
    except OSError:raise SystemExit(f'Port {args.port} is occupied. Stop the previous web workspace terminal with Ctrl+C.')
    address=f'http://localhost:{args.port}'
    print(f'LEDGERSYNC / REFERENCE 07\nFolder: {ROOT}\nMode: {"LIVE DATABASE" if args.live else "SYNTHETIC PREVIEW"}\nOpen: {address}\nCtrl+C stops this workspace.',flush=True)
    if not args.no_browser:threading.Timer(.8,lambda:webbrowser.open(address)).start()
    try:server.serve_forever()
    except KeyboardInterrupt:pass
    finally:server.server_close()

if __name__=='__main__':main()



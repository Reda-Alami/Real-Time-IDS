import json, time, threading, argparse, webbrowser, csv, datetime, ipaddress, math
from pathlib import Path
from collections import Counter
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from ids_monitor import PAGE as original
from console_views import views
PAGE=views(original).decode().replace('Benchmark de Reda · exécution distincte','Dernier micro-batch publié · ids_predictions').replace('Résumé des latences','Mesures Spark').replace('Micro-batchs','Métriques complémentaires de Reda').replace('Percentiles approximatifs','Percentiles au rang supérieur').replace("'Commit d57d169 · '+d.run+' · 200 lignes maximum par tableau'","d.run").replace('d.bench.micro_batches','d.bench.micro_batches').replace('<footer>', '<section><h2>Dernières prédictions</h2><div id="latest"></div></section><footer>').replace('current=d;alertList();',"""current=d;alertList();
 grid('latest',d.latest,['published_at','source_ip','predicted_class','latency_ms','model_name'],['Publication UTC','Source','Classe','Latence (ms)','Modèle']);""").encode()
def utc(row):
    return datetime.datetime.fromisoformat(row['published_at'].replace('Z','+00:00')).astimezone(datetime.timezone.utc)

def payload(root):
    def records(name):
        for f in root.glob(name+'-*.jsonl'):
            with f.open() as src:
                for line in src:
                    yield json.loads(line)
    pred=sorted(records('predictions'),key=utc)
    if not pred: return None
    ids={r['event_id'] for r in pred}
    if len(ids)!=len(pred): raise ValueError('event_id dupliqué')
    groups=Counter()
    hits=Counter()
    models=Counter()
    lat=[]
    for r in pred:
        t=utc(r)
        key=(t.replace(second=t.second//10*10,microsecond=0).strftime('%Y-%m-%d %H:%M:%S'),str(ipaddress.ip_address(r['source_ip'])))
        groups[key]+=1
        if r['predicted_class'] not in ('BENIGN','ATTACK'): raise ValueError('Classe inconnue')
        hits[key]+=int(r['predicted_class']=='ATTACK')
        models[r['model_name'],r['model_version']]+=1
        lat.append(int(r['latency_ms']))
    lat.sort()
    stats=dict(total=len(pred),samples=len(lat),negative=sum(x<0 for x in lat),
               ms=[lat[math.ceil(q*len(lat))-1] for q in (.50,.95,.99)],
               first_event=pred[0]['published_at'],last_event=pred[-1]['published_at'])
    alerts=sorted(records('alerts'),key=utc,reverse=True)
    progress=root/'progress.json'
    spark=[]
    if progress.exists():
        p=json.loads(progress.read_text())
        spark=[{k:p.get(k) for k in ('timestamp','batchId','numInputRows','inputRowsPerSecond','processedRowsPerSecond','batchDuration')}]
        spark[0]["batchDuration"] = p.get(
            "durationMs", {}
        ).get("triggerExecution")
    extra=root/'metrics.json'
    metrics=[]
    if extra.exists():
        m=json.loads(extra.read_text())
        if m.get('run_id')==root.name and m.get('schema_version')==1: metrics=[m]
    manifest=root/'manifest.json'
    config=json.loads(manifest.read_text()) if manifest.exists() else {}
    observed=[]
    for (name,v),n in models.items():
        row=dict(model_name=name,model_version=v,count=n)
        if (name,v)==(config.get('model_name'),config.get('model_version')):
            row.update(threshold=config.get('decision_threshold'),features=config.get('feature_count'))
        observed.append(row)
    return dict(rows=[[t,ip,n,hits[t,ip]] for (t,ip),n in groups.items()],stats=stats,
                latest=pred[-30:][::-1],alerts=alerts[:500],models=observed,
                archive=dict(total=len(alerts),unique=len({a['alert_id'] for a in alerts})),
                bench=dict(latency_summary=spark,micro_batches=metrics))

def monitor(args,state):
    root=Path('runtime/ids-live')/args.run
    stamp=None
    while True:
        try:
            now=sorted((f.name,f.stat().st_mtime_ns) for f in root.glob('*.json*'))
            if now!=stamp:
                data=payload(root)
                if data: state.update(**data,origin='Session '+args.run+' · UTC',version=state['version']+1)
                stamp=now
            beat=root/'heartbeat'
            ok=beat.exists() and time.time()-beat.stat().st_mtime<20
            state.update(status=('Spark actif · '+time.strftime('%H:%M:%S UTC',time.gmtime()) if ok else 'Spark en attente ou arrêté · dernier état conservé'),error=not ok)
        except Exception as exc:
            print(exc,flush=True)
            state.update(status='Lecture impossible · dernier état conservé',error=True)
        time.sleep(2)

def main():
    p=argparse.ArgumentParser()
    p.add_argument('run')
    p.add_argument('--port',type=int,default=8767)
    p.add_argument('--no-open',action='store_true')
    args=p.parse_args()
    import re
    if not re.fullmatch('[a-zA-Z0-9_-]+',args.run): p.error('invalid run')
    state=dict(origin='Session '+args.run+' · UTC · en attente des premières prédictions',run=args.run,rows=[],version=0,status='Chargement',error=False)
    path=Path('results/evaluation/model_comparison/validation.csv')
    if not path.exists(): path=Path("runtime/ids-live")/args.run/"validation.csv"
    state['ranking']=list(csv.DictReader(path.read_text().splitlines())) if path.exists() else []
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.headers.get('Host') not in ('127.0.0.1:'+str(args.port),'localhost:'+str(args.port)):
                return self.send_error(403)
            if self.path not in ('/','/data'):
                return self.send_error(404)
            content=PAGE if self.path=='/' else json.dumps(state.copy()).encode()
            self.send_response(200)
            self.send_header('Content-Type',('text/html' if self.path=='/' else 'application/json')+'; charset=utf-8')
            self.send_header('Cache-Control','no-store')
            self.send_header('Content-Length',str(len(content)))
            self.end_headers()
            self.wfile.write(content)
        def log_message(self,*args): pass
    with ThreadingHTTPServer(('127.0.0.1',args.port),Handler) as server:
        url='http://127.0.0.1:'+str(args.port)
        print(url,flush=True)
        threading.Thread(target=monitor,args=(args,state),daemon=True).start()
        if not args.no_open: webbrowser.open(url)
        try: server.serve_forever()
        except KeyboardInterrupt: pass

if __name__=='__main__': main()

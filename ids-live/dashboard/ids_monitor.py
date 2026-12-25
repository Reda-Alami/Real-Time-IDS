"""Local dashboard for append-only Spark prediction logs. Run from the project root."""
import argparse, csv, datetime as dt, json, re, subprocess, threading, time, webbrowser
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ids_dashboard import STYLE, load, snapshot

PAGE = """<!doctype html><html lang="fr"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>IDS · Supervision réseau</title>
<style>""" + STYLE + r"""
button{font:inherit;cursor:pointer;color:inherit;background:#172e45;border:1px solid #335069;padding:8px 12px;border-radius:9px}
button:hover,button[aria-pressed=true]{border-color:#65dfcd;background:#183c46}
button.bar{background:transparent;border-color:transparent;padding:6px;min-width:88px}
button.bar:hover,button.bar[aria-pressed=true]{border-color:#65dfcd;background:#163044}
#status{font-size:14px}#chart{gap:3px}#table{max-height:390px}th{position:sticky;top:0;background:#101f31}
#pie{width:120px;height:120px;display:grid;place-items:center;border-radius:100%}
#pie b{background:#101f31;width:96px;height:96px;display:grid;place-items:center;border-radius:100%;font-size:21px}
#details{flex:1;min-width:190px}#strip{justify-content:flex-start;gap:30px}#details p{margin:6px 0}
</style><main><header><b>◈ REAL-TIME IDS</b><span id="status" role="status">Connexion…</span></header>
<h1>Supervision réseau</h1><p id="origin"></p><div id="body" hidden>
<div class="cards"><article>Flux analysés<strong id="total"></strong></article><article>Attaques prédites<strong id="attacks" class="red"></strong></article>
<article>Flux bénins<strong id="benign" class="green"></strong></article><article>Pic sur 10 s<strong id="peak"></strong></article></div>
<section><div class="row"><h2>Trafic par fenêtre de 10 s</h2><div class="legend"><span class="red">● Attaques prédites</span><span class="green">● Bénins</span></div></div>
<div class="scroll" id="rail"><div class="chart" id="chart"></div></div>
<small>Choisis une barre pour filtrer le détail et les sources. Les compteurs du haut restent globaux. Seules les fenêtres avec trafic apparaissent.</small></section>
<section class="row" id="strip"><div id="pie"><b id="pct"></b></div><div id="details"><h2 id="period"></h2><p id="summary"></p><small id="lead"></small></div>
<button id="reset">Toutes les fenêtres</button></section>
<section><div class="row"><h2 id="count">Sources</h2><div class="legend">
<label><input type="checkbox" id="only"> Avec détection</label><input id="search" type="search" placeholder="Filtrer par IP" aria-label="Filtrer par IP">
<button id="export">Exporter CSV</button></div></div>
<div class="scroll" id="table"><table><thead><tr><th>IP source</th><th>Flux</th><th>Attaques prédites</th><th>Bénins</th><th>Part suspecte</th></tr></thead><tbody id="rows"></tbody></table></div></section>
<footer>Les fenêtres ouvertes sont incluses. Le pourcentage indique la part de flux classés ATTACK. Les horaires sont en UTC.</footer></div></main>
<script>
const el=id=>document.getElementById(id), put=(id,s)=>el(id).textContent=s;
let data=[],selected=null,visible=[],version=null;
const percent=(a,n)=>(100*a/n).toLocaleString('fr-FR',{maximumFractionDigits:2})+' %';
function groups(rows,i){
 const m=new Map();
 for(const r of rows){let k=r[i],v=m.get(k)||[k,0,0];v[1]+=r[2];v[2]+=r[3];m.set(k,v)}
 return [...m.values()]
}
function detail(){
 const src=groups(selected?data.filter(r=>r[0]===selected):data,1).sort((x,y)=>y[2]-x[2]||y[1]-x[1]);
 const n=src.reduce((v,r)=>v+r[1],0),a=src.reduce((v,r)=>v+r[2],0);
 put('period',selected?'Fenêtre de 10 s · '+selected+' UTC':'Toutes les fenêtres');
 put('summary',a+' attaques prédites sur '+n+' flux · '+(n-a)+' bénins');
 put('lead',a?'Première source de détections · '+src[0][0]+' ('+src[0][2]+')':'Aucune détection');
 put('pct',percent(a,n));el('pie').style.background='conic-gradient(#ff947c '+(100*a/n)+'%,#65dfcd 0)';
 visible=src.filter(r=>(!el('only').checked||r[2])&&r[0].includes(el('search').value.trim()));
 put('count','Sources · '+visible.length+' / '+src.length);
 el('rows').replaceChildren();
 for(const [ip,t,h] of visible){const tr=el('rows').insertRow();for(const v of [ip,t,h,t-h,percent(h,t)])tr.insertCell().textContent=v;
 if(h)tr.cells[2].className='red'}
 for(const btn of el('chart').children)btn.setAttribute('aria-pressed',String(btn.title.startsWith(selected+' ')));
}
function draw(){
 const w=groups(data,0).sort((a,b)=>a[0].localeCompare(b[0]));
 if(!w.some(r=>r[0]===selected))selected=null;
 const n=data.reduce((v,r)=>v+r[2],0),a=data.reduce((v,r)=>v+r[3],0),peak=w.reduce((v,r)=>Math.max(v,r[1]),0);
 put('total',n);put('attacks',a);put('benign',n-a);put('peak',peak+' flux');
 el('body').hidden=false;el('chart').replaceChildren();
 for(const [t,total,h] of w){
 const b=document.createElement('button');b.className='bar';b.title=t+' UTC · '+h+' / '+total;
 b.innerHTML=total+'<div style="height:'+160*total/peak+'px;background:linear-gradient(to top,#ff947c '+100*h/total+'%,#65dfcd 0)"></div><small>'+t.slice(11)+'</small><br><span class="red">'+h+'</span>';
 b.onclick=()=>{selected=selected===t?null:t;detail()};el('chart').append(b)}
 if(!selected)el('rail').scrollLeft=el('rail').scrollWidth;detail()
}
el('search').oninput=detail;el('only').onchange=detail;el('reset').onclick=()=>{selected=null;detail()};
el('export').onclick=()=>{
 const csv=['source_ip,total,attacks,benign',...visible.map(([ip,n,a])=>[ip,n,a,n-a].join(','))].join('\n');
 const link=document.createElement('a');link.href=URL.createObjectURL(new Blob([csv],{type:'text/csv'}));link.download='ids_sources.csv';link.click();setTimeout(()=>URL.revokeObjectURL(link.href),2000)
};
async function update(){
 try{const r=await fetch('/data',{cache:'no-store'});const d=await r.json();
 put('origin',d.origin);put('status',d.status);el('status').className=d.error?'red':'green';
 if(d.rows.length&&version!==d.version){data=d.rows;draw();version=d.version}
 }catch(e){put('status','Connexion interrompue · données éventuellement anciennes');el('status').className='red'}
 setTimeout(update,3000)
}update();
</script></html>"""
PAGE=PAGE.encode()

def read(file):
    load(file)  # Shared checks for IP, window length, totals and duplicate rows.
    with file.open(encoding='utf-8-sig',newline='') as f:
        return [[dt.datetime.fromisoformat(r['window_start'].replace('Z','+00:00')).astimezone(
            dt.timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),r['source_ip'],int(r['total']),int(r['attacks'])]
            for r in csv.DictReader(f)]

def monitor(args,state):
    previous=None
    while True:
        try:
            if args.base:
                files=subprocess.check_output(['hdfs','dfs','-ls',args.base+'/predictions/_spark_metadata'],
                                              text=True,timeout=25)
                stamp=max(int(x) for x in re.findall(r'/(\d+)(?:\.compact)?\s*$',files,re.M))
            else:
                stamp=args.csv.stat().st_mtime_ns
            if stamp!=previous:
                state.update(status="Lecture des prédictions…",error=False)
                rows=read(snapshot(args.base) if args.base else args.csv)
                state.update(rows=rows,version=state['version']+1)
                previous=stamp
            state.update(status=('HDFS' if args.base else 'CSV')+' · vérifié à '+time.strftime('%H:%M:%S UTC',time.gmtime()),error=False)
        except Exception as exc:
            print("Lecture impossible",exc,flush=True)
            state.update(status='Lecture impossible · données éventuellement anciennes',error=True)
        time.sleep(args.interval)

def main():
    p=argparse.ArgumentParser()
    src=p.add_mutually_exclusive_group(required=True)
    src.add_argument('--base')
    src.add_argument('--csv',type=Path)
    p.add_argument('--interval',type=int,default=15)
    p.add_argument('--port',type=int,default=8765)
    p.add_argument('--no-open',action='store_true')
    args=p.parse_args()
    if args.interval<5 or (args.base is not None and not re.fullmatch(r'hdfs://[\w.-]+:\d+/[\w./-]+',args.base)):
        p.error("Vérifier le chemin HDFS et l’intervalle (5 secondes minimum)")
    state=dict(origin=args.base or args.csv.name,rows=[],version=0,status="Chargement…",error=False)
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

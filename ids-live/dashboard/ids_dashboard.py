#!/usr/bin/env python3
"""Generate a private, offline IDS report. Run from the project root."""
import argparse
import csv
import datetime as dt
import html
import ipaddress
import re
import subprocess
import webbrowser
from collections import Counter
from pathlib import Path

def snapshot(base):
    if not re.fullmatch(r'hdfs://[\w.-]+:\d+/[\w./-]+', base):
        raise ValueError("Adresse HDFS invalide")
    cmd = ["sbt", "runMain ids.analytics.SecurityAggregations --snapshot " + base]
    folder = None
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as proc:
        for line in proc.stdout:
            print(line, end="", flush=True)
            if "Snapshot CSV directory: " in line:
                folder = Path(line.split("Snapshot CSV directory: ", 1)[1].strip())
        if proc.wait() or not folder:
            raise RuntimeError("Export Spark incomplet")
    file, = folder.glob('part-*.csv')
    return file

def load(file):
    windows, sources, seen = {}, {}, set()
    with file.open(encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            start, end = [dt.datetime.fromisoformat(r[k].replace("Z","+00:00")) for k in ("window_start","window_end")]
            if start.tzinfo is None or end.tzinfo is None or end-start != dt.timedelta(seconds=10):
                raise ValueError("Fenêtre invalide")
            start = start.astimezone(dt.timezone.utc)
            ip = str(ipaddress.ip_address(r["source_ip"]))
            n,a,b = [int(r[k]) for k in ("total","attacks","benign")]
            if n <= 0 or min(a,b)<0 or n!=a+b or (start,ip) in seen:
                raise ValueError("Totaux incohérents ou ligne dupliquée")
            seen.add((start,ip))
            for group, key in ((windows,start),(sources,ip)):
                group.setdefault(key,Counter()).update(total=n,attack=a,benign=b)
    if not windows:
        raise ValueError("Export vide")
    return windows,sources

STYLE = """
*{box-sizing:border-box}body{margin:0;background:#091320;color:#f3f7fc;font:15px system-ui;font-variant-numeric:tabular-nums}
main{max-width:1160px;margin:auto;padding:38px 4%}header,.row,.legend{display:flex;align-items:center;justify-content:space-between;gap:16px;flex-wrap:wrap}
header{border-bottom:1px solid #24374c;padding-bottom:22px}header b{letter-spacing:2px;color:#66dfd0}
small,p,footer,th{color:#a8bdd3}h1{font-size:clamp(26px,4vw,42px);letter-spacing:-1.4px;margin-bottom:5px}p{margin-top:0;overflow-wrap:anywhere}
section,article{background:#101f31;border:1px solid #26394f;border-radius:16px;padding:22px;margin-top:16px}
.cards{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}strong{display:block;font-size:32px;margin-top:8px}
.red{color:#ff947c}.green{color:#65dfcd}h2{font-size:18px;margin:0} .scroll{overflow:auto}
.chart{display:flex;min-height:234px;align-items:flex-end;padding:20px 0 6px;gap:8px;background:repeating-linear-gradient(0deg,transparent 0 44px,#1b3046 44px 45px)}
.bar{flex:1;min-width:78px;text-align:center;font-size:13px}.bar div{max-width:76px;margin:5px auto;border-radius:5px 5px 0 0}
table{border-collapse:collapse;width:100%;text-align:right;white-space:nowrap}td,th{padding:12px 6px;border-bottom:1px solid #26394f}td:first-child,th:first-child{text-align:left}
input{background:#091320;border:1px solid #40546a;color:white;padding:10px;border-radius:8px}footer{margin:18px 0;line-height:1.6}
@media(max-width:700px){.cards{grid-template-columns:1fr 1fr}article,section{padding:14px}strong{font-size:25px}}
"""
def pct(a,n):
    return f"{100*a/n:.2f}".replace(".",",")+" %"

def render(windows,sources,origin):
    totals=sum(windows.values(),Counter())
    n,a,b=[totals[k] for k in ("total","attack","benign")]
    peak=max(v["total"] for v in windows.values())
    bars=[]
    for t,v in sorted(windows.items()):
        amount,hits=v["total"],v["attack"]
        bars.append(f"""<div class="bar" title="{t:%Y-%m-%d %H:%M:%S} UTC · {hits} attaques prédites sur {amount}">{amount}
        <div style="height:{160*amount/peak}px;background:linear-gradient(to top,#ff947c {100*hits/amount}%,#65dfcd {100*hits/amount}%)"></div>
        <small>{t:%H:%M:%S}</small><br><span class="red">{hits}</span></div>""")
    rows=[]
    for ip,v in sorted(sources.items(),key=lambda i:(-i[1]['attack'],-i[1]['total'],i[0])):
        rows.append(f"""<tr><td>{ip}</td><td>{v['total']}</td><td class="red">{v['attack']}</td>
        <td>{v['benign']}</td><td>{pct(v['attack'],v['total'])}</td></tr>""")
    return f"""<!doctype html><html lang="fr"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Real-Time IDS · Sécurité réseau</title><style>{STYLE}</style><main>
<header><b>◈ REAL-TIME IDS</b><small>INSTANTANÉ &nbsp; / &nbsp; UTC &nbsp; / &nbsp; {len(windows)} fenêtres avec trafic</small></header>
<h1>Activité réseau</h1><p>Du {min(windows):%d/%m/%Y à %H:%M:%S} au {max(windows)+dt.timedelta(seconds=10):%d/%m/%Y à %H:%M:%S} UTC</p>
<div class="cards"><article>Flux analysés<strong>{n}</strong></article><article>Attaques prédites<strong class="red">{a}</strong></article>
<article>Flux bénins<strong class="green">{b}</strong></article><article>Part suspecte<strong>{pct(a,n)}</strong></article></div>
<section><div class="row"><h2>Flux par fenêtre de 10 secondes</h2><div class="legend"><span class="red">● Attaques prédites</span><span class="green">● Bénins</span></div></div>
<div class="scroll"><div class="chart">{''.join(bars)}</div></div><small>Total au-dessus de chaque barre, nombre de détections en dessous. Seules les fenêtres avec trafic sont affichées.</small></section>
<section><div class="row"><h2>Adresses sources · {len(sources)}</h2><input type="search" placeholder="Filtrer par IP" aria-label="Filtrer par IP"
oninput="for(const r of document.querySelectorAll('tbody tr')) r.hidden=!r.cells[0].textContent.includes(this.value.trim())"></div>
<div class="scroll"><table><thead><tr><th>IP source</th><th>Flux</th><th>Attaques prédites</th><th>Bénins</th><th>Part suspecte</th></tr></thead>
<tbody>{''.join(rows)}</tbody></table></div></section><footer>Calcul sur toutes les prédictions disponibles, fenêtres ouvertes comprises. La part suspecte mesure la proportion de flux classés ATTACK.<br>
Source · {html.escape(origin)}</footer></main></html>"""

if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    src=parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--base",help="Répertoire HDFS du test")
    src.add_argument("--csv",type=Path,help="CSV by_ip de SecurityAggregations")
    parser.add_argument("--no-open",action="store_true")
    args=parser.parse_args()
    file=args.csv or snapshot(args.base)
    windows,sources=load(file)
    out=Path("runtime/dashboard/index.html").resolve()
    out.parent.mkdir(exist_ok=True,parents=True)
    out.write_text(render(windows,sources,args.base or file.name),encoding="utf-8")
    print("DASHBOARD OK",sum(windows.values(),Counter()),out)
    if not args.no_open:
        webbrowser.open(out.as_uri())

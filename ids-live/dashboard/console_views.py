"""Enhance the original dashboard without altering either original file."""
NAV="""<nav class="legend" style="justify-content:flex-start;margin:18px 0">
<button data-view="overview" aria-pressed="true">Vue générale</button><button data-view="history">Alertes</button>
<button data-view="perf">Performance</button><button data-view="learning">Modèles</button></nav><div id="overview">"""
VIEWS="""</div>
<div id="history" hidden><section><div class="row"><h2>Alertes archivées · HDFS</h2><input type="search" id="findAlert" placeholder="IP, port ou identifiant"></div>
<p id="archiveInfo"></p><div id="log"></div></section></div>
<div id="perf" hidden><div class="cards" id="metrics"></div>
<section><h2>Latence des prédictions</h2><p id="coverage"></p>
<small>Percentiles approximatifs de latency_ms. L’attente avant lecture Kafka peut peser sur la latence lors d’un replay. Le débit publié est estimé sur les prédictions disponibles.</small></section>
<section><h2>Benchmark de Reda · exécution distincte</h2><p id="reference"></p>
<h3>Résumé des latences</h3><div id="latencies"></div><h3>Micro-batchs</h3><div id="batches"></div></section></div>
<div id="learning" hidden><section><h2>Modèles observés dans les prédictions</h2>
<p>Le seuil et le nombre de variables proviennent du manifeste local best_pipeline si le nom et la version correspondent.</p>
<div id="observed"></div></section><section><h2>Comparaison sur Validation</h2><p>Classement issu du fichier validation.csv du projet. Le jeu Test reste réservé à l’évaluation finale.</p><div id="ranking"></div></section></div>"""
JS=r"""
let current=null;
const titles={overview:'Supervision réseau',history:'Historique des alertes',perf:'Performance du traitement',learning:'Modèles de détection'};
for(const button of document.querySelectorAll('nav button'))button.onclick=()=>{
 for(const b of document.querySelectorAll('nav button')){
   b.setAttribute('aria-pressed',String(b===button));el(b.dataset.view).hidden=b!==button
 }
 document.querySelector('h1').textContent=titles[button.dataset.view]
};
function grid(id,rows,keys,labels){
 const box=el(id);box.replaceChildren();box.className='scroll';box.style.maxHeight='440px';
 if(!rows?.length){box.textContent='Aucune ligne disponible';return}
 keys=keys||Object.keys(rows[0]);const table=document.createElement('table');
 const head=table.createTHead().insertRow();
 for(const k of labels||keys){const th=document.createElement('th');th.textContent=k;head.append(th)}
 const body=table.createTBody();
 for(const r of rows){const tr=body.insertRow();for(const k of keys)tr.insertCell().textContent=r[k]??'—'}
 box.append(table)
}
function alertList(){
 const d=current;if(!d)return;
 const q=el('findAlert').value.trim().toLowerCase();
 const alerts=d.alerts.filter(r=>Object.values(r).join(' ').toLowerCase().includes(q));
 put('archiveInfo',d.archive?d.archive.total+' alertes · '+d.archive.unique+' identifiants distincts · '+alerts.length+' lignes affichées parmi les 500 dernières au maximum':'Archive HDFS indisponible');
 grid('log',alerts.map(r=>({...r,published_at:r.published_at?.replace('T',' ').replace('Z',''),attack_probability:r.attack_probability==null?'—':percent(r.attack_probability,1)})),
 ['published_at','source_ip','source_port','destination_ip','destination_port','protocol','attack_probability','latency_ms','model_name','alert_id'],
 ['Publication UTC','IP source','Port','Destination','Port','Protocole','Score ATTACK','Latence (ms)','Modèle','ID alerte'])
}
el('findAlert').oninput=alertList;
function extras(d){
 current=d;alertList();
 const s=d.stats,seconds=(Date.parse(s.last_event)-Date.parse(s.first_event))/1000;
 el('metrics').replaceChildren();
 const cards=['P50','P95','P99'].map((k,i)=>[k,s.ms?.[i]==null?'—':s.ms[i].toLocaleString('fr-FR')+' ms']);
 cards.push(['Débit publié estimé',seconds>0?((s.total-1)/seconds).toLocaleString('fr-FR',{maximumFractionDigits:2})+' /s':'—']);
 for(const [title,val] of cards){const card=document.createElement('article');card.textContent=title;
 const v=document.createElement('strong');v.style.fontSize='23px';v.textContent=val;card.append(v);el('metrics').append(card)}
 put('coverage',s.samples+' mesures sur '+s.total+' prédictions · '+s.negative+' valeurs négatives incluses');
 put('reference','Commit d57d169 · '+d.run+' · 200 lignes maximum par tableau');
 grid('latencies',d.bench.latency_summary);grid('batches',d.bench.micro_batches);
 grid('observed',d.models,['model_name','model_version','count','threshold','features'],['Modèle','Version','Flux','Seuil local','Variables']);
 const cols=['accuracy','attack_precision','attack_recall','attack_f1','false_positive_rate'];
 grid('ranking',d.ranking.map(r=>{const x={...r};for(const k of cols)x[k]=percent(Number(r[k]),1);return x}),
 ['rank','model_name','threshold',...cols],['Rang','Modèle','Seuil','Exactitude','Précision','Rappel','F1 attaque','Faux positifs'])
}
"""
def views(original):
    page=original.decode()
    for marker,replacement in [('<div id="body" hidden>','<div id="body" hidden>'+NAV),
        ('<footer>',VIEWS+'<footer>'),('async function update()',JS+'async function update()'),
        ('data=d.rows;draw();','data=d.rows;draw();extras(d);')]:
        if page.count(marker)!=1:
            raise RuntimeError('Version incompatible de ids_monitor.py : '+marker)
        page=page.replace(marker,replacement)
    return page.encode()

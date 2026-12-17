"""Build concise, traceable views of actual execution logs and Parquet exports."""
from pathlib import Path
import json, re
import pyarrow.parquet as pq
import pyarrow.dataset as ds
ROOT=Path('/opt/pedali') if Path('/opt/pedali').exists() else Path(__file__).resolve().parents[1]
E=ROOT/'evidence'
log=(E/'graphframes_execution.log').read_text(encoding='utf-8',errors='replace')
start=log.index('=== MODELE DU GRAPHE ===')
motifs=log.index('=== MOTIFS ALLERS-RETOURS')
degree=log.index('=== DEGRES ET PAGERANK')
balance=log.index('=== STATIONS A REEQUILIBRER')
(E/'graph_model.txt').write_text('Source : graphframes_execution.log\n\n'+log[start:motifs],encoding='utf-8')
(E/'graph_motifs.txt').write_text('Source : graphframes_execution.log\nCorridors >= 5 trajets. Extraits exacts du sink stdout GraphFrames.\n\n'+log[motifs:degree],encoding='utf-8')
inv=['Inventaire reel des exports Parquet (metadonnees Arrow).','Chemins relatifs a lake/gold/graph_analysis/','type                           fichiers    lignes']
for directory in sorted((ROOT/'lake/gold/graph_analysis').iterdir()):
    if not directory.is_dir():continue
    files=list(directory.rglob('*.parquet'))
    rows=sum(pq.ParquetFile(p).metadata.num_rows for p in files)
    inv.append(f'{directory.name:30} {len(files):8} {rows:9}')
    for p in files[:1]:inv.append('  '+p.relative_to(ROOT/'lake/gold/graph_analysis').as_posix())
(E/'parquet_exports.txt').write_text('\n'.join(inv),encoding='utf-8')
routes=json.loads((E/'rebalancing_routes.json').read_text())
gf=json.loads((E/'graphframes_results.json').read_text())
lines=['Resultats calcules par GraphFrames / source : graphframes_results.json et rebalancing_routes.json','Seuils : net/capacite <= -0.5 : reapprovisionner ; >= +0.5 : delester.','S-CAS-001 (station qui se vide) :','periode       arrivees   departs    net   net/capacite']
for r in gf['drain_station']:lines.append(f"{r['period']:12} {r['arrivals']:8} {r['departures']:9} {r['net']:6} {r['capacity_ratio']:14.2f}")
lines+=['',f'{len(routes)} propositions de transfert sur la periode (besoin theorique, stocks non observes).','ville         periode   source      cible        vehicules   km']
for r in routes[:12]:lines.append(f"{r['city']:13} {r['period']:9} {r['from']:11} {r['to']:11} {r['vehicles']:8} {r['distance_estimate_km']:6.2f}")
(E/'rebalancing_summary.txt').write_text('\n'.join(lines),encoding='utf-8')
gx=json.loads((E/'graphx_results.json').read_text())
table=ds.dataset(str(ROOT/'lake/gold/graph_analysis/graphx'),format='parquet',partitioning='hive').to_table(columns=['id','city','graphx_degree','graphx_pagerank']).to_pylist()
lines=['Source: exports Parquet produits par Scala GraphX, lake/gold/graph_analysis/graphx',f"{gx['vertices']} sommets ; {gx['edges']} aretes ; {gx['components']} composantes ; 10 iterations PageRank.",'station       ville          degre       PageRank']
for row in sorted(table,key=lambda r:-r['graphx_pagerank'])[:8]:lines.append(f"{row['id']:13} {row['city']:14} {row['graphx_degree']:6} {row['graphx_pagerank']:15.10f}")
lines+=['','Comparaison sur les memes 400 stations :',f"Ecarts de degre : {gx['degree_mismatches']}",f"Ecart maximal PageRank normalise : {gx['pagerank_max_abs_difference']:.6e}",f"PageRank GraphX : {gx['graphx_pagerank_seconds']:.3f} s"]
(E/'graphx_metrics.txt').write_text('\n'.join(lines),encoding='utf-8')
for r in ['before','after']:
    item=json.loads((E/f'restart_{r}.json').read_text())
    item['offset_checkpoint']=json.loads(item['offset_checkpoint'].splitlines()[-1])
    if r=='before':result={'before':item}
    else:result['after']=item
progress=json.loads((E/'streaming_progress.json').read_text())
silver=[p for p in progress if p.get('query_name')=='silver']
result['silver_duplicate_rows_dropped']=sum(op.get('customMetrics',{}).get('numDroppedDuplicateRows',0) for p in silver for op in p.get('stateOperators',[]))
result['silver_rows_dropped_by_watermark']=sum(op.get('numRowsDroppedByWatermark',0) for p in silver for op in p.get('stateOperators',[]))
(E/'checkpoint_recovery_summary.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
print('Evidence views generated from actual saved outputs.')

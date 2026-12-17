"""Contrôle après arrêt du flux : Kafka, Bronze et Silver racontent-ils la même chose ?

Bronze doit contenir chaque message lu exactement une fois ; Silver aucune clé en double.
La latence mesurée va de l'horodatage Kafka à l'écriture du fichier Bronze.
"""
import json
from pathlib import Path
import pandas as pd
LAKE=Path('/opt/pedali/lake')

def valides(d):
    j={int(f.name.removesuffix('.compact')):f for f in (d/'_spark_metadata').iterdir() if f.name.removesuffix('.compact').isdigit()}
    debut=max([k for k,f in j.items() if f.name.endswith('.compact')],default=0);noms=set()
    for k,f in j.items():
        if k>=debut:noms|={json.loads(l)['path'].split('/lake/',1)[1] for l in f.read_text().splitlines()[1:]}
    return [LAKE/x for x in sorted(noms)]
lignes=[]
for f in valides(LAKE/'bronze/trips_raw'):
    ecrit=pd.Timestamp(f.stat().st_mtime,unit='s',tz='UTC')
    for l in f.read_text(encoding='utf-8').splitlines():
        m=json.loads(l);v=json.loads(m['value']);lignes.append((m['partition'],m['offset'],v['trip_id'],v['status'],(ecrit-pd.Timestamp(m['timestamp'])).total_seconds()))
b=pd.DataFrame(lignes,columns=['partition','offset','trip_id','status','latence'])
s=pd.concat([pd.read_parquet(f,columns=['trip_id','status']) for f in valides(LAKE/'silver/trips_clean')])
bornes=b.groupby('partition').offset.agg(['min','max','count'])
p=pd.DataFrame([json.loads(l) for l in (LAKE/'monitoring/live_progress.jsonl').read_text().splitlines()]).drop_duplicates(['query','run','batch'])
q=p[p['query']=='silver'];normal=q[q.rows<=q.rows.median()*1.5]
r={'messages_bronze':len(b),'offsets_dupliques':int(b.duplicated(['partition','offset']).sum()),
 'offsets_manquants':int((bornes['max']-bornes['min']+1-bornes['count']).sum()),
 'cles_distinctes_bronze':len(b.drop_duplicates(['trip_id','status'])),'lignes_silver':len(s),'cles_dupliquees_silver':int(s.duplicated().sum()),
 'doublons_elimines_silver':int(q.duplicates_dropped.sum()),'rejets_watermark_silver':int(q.late_dropped.sum()),
 'micro_batches_silver':len(q),'plus_gros_micro_batch':int(q.rows.max()),'rows_micro_batch_median':float(q.rows.median()),
 'duree_mediane_s':round(normal.duration_ms.median()/1000,1),'duree_max_s':round(q.duration_ms.max()/1000,1),
 'debit_traitement_median_rps':round(normal.processed_rps.median(),0),'debit_max_rps':round(q.processed_rps.max(),0),
 'latence_bronze_mediane_s':round(b.latence.median(),1),'latence_bronze_p95_s':round(b.latence.quantile(.95),1)}
if __name__=='__main__':
    Path('/opt/pedali/evidence/live_results.json').write_text(json.dumps(r,indent=2));print(json.dumps(r,indent=2))

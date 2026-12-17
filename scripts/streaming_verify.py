"""Mesures reelles de comptage/checkpoint et injection de test de retard."""
import argparse,json,time
from pathlib import Path
import pyarrow.parquet as pq
from kafka import KafkaConsumer,KafkaProducer,TopicPartition
ROOT=Path('/opt/pedali');p=argparse.ArgumentParser();p.add_argument('phase',choices=['before','inject','after','audit']);a=p.parse_args()
out=ROOT/'evidence';summary={}
if a.phase in ('before','after'):
    for name,path in [('bronze','bronze/trips_raw'),('silver','silver/trips_clean')]:
        files=list((ROOT/'lake'/path).rglob('part-*'))
        summary[name]=sum((len(f.read_text().splitlines()) if name=='bronze' else pq.ParquetFile(f).metadata.num_rows) for f in files)
    summary['captured_at']=time.time();summary['offset_checkpoint']={}
    cp=ROOT/'lake/checkpoints/silver/offsets';entries=sorted((f for f in cp.iterdir() if f.name.isdigit()),key=lambda f:int(f.name))
    summary['offset_checkpoint']=entries[-1].read_text() if entries else None
    (out/('restart_'+a.phase+'.json')).write_text(json.dumps(summary,indent=2));print(json.dumps(summary,indent=2))
elif a.phase=='inject':
    c=KafkaConsumer(bootstrap_servers='kafka:9092',auto_offset_reset='earliest',enable_auto_commit=False,consumer_timeout_ms=10000)
    c.assign([TopicPartition('trips',0)]);c.seek_to_beginning();first=next(c);raw=json.loads(first.value)
    prod=KafkaProducer(bootstrap_servers='kafka:9092',value_serializer=lambda x:json.dumps(x).encode())
    prod.send('trips',key=raw['trip_id'].encode(),value=raw)
    late=dict(raw);late['trip_id']='T-LATE-PROOF';late['event_time']='2026-11-15T00:00:00Z'
    prod.send('trips',key=b'T-LATE-PROOF',value=late);prod.flush();prod.close();c.close()
    (out/'late_event.json').write_text(json.dumps(late,indent=2));print('Published one exact replay and one deliberately late event.')
else:
    c=KafkaConsumer('trips',bootstrap_servers='kafka:9092',group_id='pedali-audit',auto_offset_reset='earliest',enable_auto_commit=False,consumer_timeout_ms=5000)
    count=0
    for record in c:count+=1
    c.commit();print('Audit consumer committed '+str(count)+' records; distinct from Spark checkpoint offsets.');c.close()

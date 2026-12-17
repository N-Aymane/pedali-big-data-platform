"""Generateur Pedali reproductible; scenarios synthetiques, graine 42."""
import argparse, json, random, time
from pathlib import Path
from datetime import datetime, timedelta, timezone
ROOT=Path(__file__).resolve().parents[1]
CITIES={'Casablanca':('CAS',33.5731,-7.5898),'Rabat':('RAB',34.0209,-6.8416),
        'Marrakech':('MAR',31.6295,-7.9811),'Tanger':('TAN',35.7595,-5.8340)}
ZONES=['gare','universite','plage','affaires','residentiel','tourisme']

def stations():
    rows=[]
    for ci,(city,(code,lat,lon)) in enumerate(CITIES.items()):
        for j in range(1,101):
            rows.append({'id':f'S-{code}-{j:03d}','name':f'{city} station {j:03d}',
                'city':city,'district':f'Quartier {(j-1)//10+1}',
                'zone_type':ZONES[(j-1)%len(ZONES)],'capacity':20+(j%5)*5,
                'lat':round(lat+(j%10-5)*.006,6),'lon':round(lon+(j//10-5)*.006,6),
                'vertex_id':ci*100+j})
    return rows

def make_event(i,rng,stream=False):
    city=list(CITIES)[i%4];code=CITIES[city][0];vehicle=['BIKE','EBIKE','SCOOTER'][i%3]
    base=datetime(2026,11,15,tzinfo=timezone.utc)
    moment=base+timedelta(seconds=(i*6 if stream else int((i%50000)*86400/50000)))
    ss=rng.randint(1,100);es=rng.randint(1,100)
    status=rng.choices(['ENDED','RESERVED','UNLOCKED','CANCELLED','FAULT_REPORTED'],[70,8,8,9,5])[0]
    if i%25==0:city='Casablanca';code='CAS';ss=1;es=2;status='ENDED'
    elif i%25 in (1,2,3):city='Marrakech';code='MAR';ss=i%25;es=ss%3+1;status='ENDED'
    elif 7<=moment.hour<10 and i%5==0:ss=5;es=4;status='ENDED'
    elif 17<=moment.hour<20 and i%5==0:ss=4;es=5;status='ENDED'
    vehicle_id=f'V-{vehicle}-{i%999:04d}'
    if i%50==7:status='FAULT_REPORTED';vehicle_id='V-FAULT-001'
    if stream and i%20==19:moment-=timedelta(minutes=15)
    ended=status=='ENDED';duration=rng.randint(180,3600)
    return {'trip_id':f'T-{i:08d}','user_id':f'U-{i%800:05d}',
        'vehicle_id':vehicle_id,'vehicle_type':vehicle,'start_station':f'S-{code}-{ss:03d}',
        'end_station':f'S-{code}-{es:03d}' if ended else None,'city':city,'status':status,
        'duration_s':duration if ended else None,'distance_km':round(rng.uniform(.5,12),2) if ended else None,
        'battery_pct':None if vehicle=='BIKE' else rng.randint(10,100),
        'price_mad':round(3+duration/60*.5,2) if ended else None,
        'event_time':moment.isoformat().replace('+00:00','Z')}

def prochain(bootstrap,topic):
    """Premier numéro jamais publié, d'après le topic puis d'après le watermark Silver.

    Le second cas sert quand Kafka a déjà expiré les anciens messages : des trajets trop
    anciens seraient sinon tous rejetés par le watermark.
    """
    from kafka import KafkaConsumer,TopicPartition
    c=KafkaConsumer(bootstrap_servers=bootstrap,enable_auto_commit=False,consumer_timeout_ms=5000)
    parts=[TopicPartition(topic,i) for i in c.partitions_for_topic(topic) or []];c.assign(parts)
    fins=c.end_offsets(parts);plus_grand=-1
    for t in parts:c.seek(t,max(0,fins[t]-200))
    while any(c.position(t)<fins[t] for t in parts):
        for lot in c.poll(1000).values():
            for m in lot:
                n=json.loads(m.value)['trip_id'][2:]
                if n.isdigit():plus_grand=max(plus_grand,int(n))
    c.close()
    offsets=[f for f in (ROOT/'lake/checkpoints/silver/offsets').glob('*') if f.name.isdigit()]
    if offsets:
        wm=json.loads(max(offsets,key=lambda f:int(f.name)).read_text().splitlines()[1])['batchWatermarkMs']/1000
        base=datetime(2026,11,15,tzinfo=timezone.utc).timestamp()
        if wm>base:plus_grand=max(plus_grand,int((wm+600-base)/6))
    return plus_grand+1

def main():
    p=argparse.ArgumentParser();p.add_argument('--mode',choices=['file','kafka'],default='file')
    p.add_argument('--n',type=int,default=50000);p.add_argument('--rate',type=float,default=20)
    p.add_argument('--start',type=int,default=0,help='-1 : continuer après le dernier trajet publié');p.add_argument('--bootstrap',default='kafka:9092')
    p.add_argument('--topic',default='trips');p.add_argument('--seed',type=int,default=42);a=p.parse_args()
    (ROOT/'data').mkdir(exist_ok=True)
    with (ROOT/'data/stations.json').open('w',encoding='utf-8') as f:
        for row in stations():f.write(json.dumps(row,ensure_ascii=False)+'\n')
    rng=random.Random(a.seed)
    if a.mode=='file':
        with (ROOT/'data/trips_history.jsonl').open('w',encoding='utf-8') as f:
            for i in range(a.start,a.start+a.n):f.write(json.dumps(make_event(i,rng))+'\n')
        print(json.dumps({'mode':'file','rows':a.n,'stations':400,'seed':a.seed}));return
    from kafka import KafkaProducer
    producer=KafkaProducer(bootstrap_servers=a.bootstrap,value_serializer=lambda x:json.dumps(x).encode());sent=0
    if a.start<0:a.start=prochain(a.bootstrap,a.topic)
    print('Premier trajet :',a.start,flush=True)
    for i in range(a.start,a.start+a.n):
        e=make_event(i,rng,True);producer.send(a.topic,key=e['trip_id'].encode(),value=e);sent+=1
        if i%50==0:producer.send(a.topic,key=e['trip_id'].encode(),value=e);sent+=1
        if a.rate>0:time.sleep(1/a.rate)
    producer.flush();producer.close();print(json.dumps({'mode':'kafka','unique':a.n,'sent':sent,'start':a.start,'late_15min':a.n//20}))

if __name__=='__main__':main()

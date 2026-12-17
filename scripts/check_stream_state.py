"""Avant un flux : les checkpoints correspondent-ils au topic Kafka présent ?

Sur un Kafka neuf, ou si la rétention a supprimé des messages non lus, ces offsets n'existent plus. Les sorties du flux sont alors
rangées dans lake/archive_<date> (rien n'est supprimé) et le traitement repart de zéro.
"""
import json, time
from pathlib import Path
from kafka import KafkaConsumer, TopicPartition
LAKE=Path('/opt/pedali/lake')
c=KafkaConsumer(bootstrap_servers='kafka:9092')
parts=[TopicPartition('trips',i) for i in c.partitions_for_topic('trips') or []]
if not parts:raise SystemExit('Topic trips absent : lancer d\'abord run_project.ps1 -Step start')
fins={str(t.partition):o for t,o in c.end_offsets(parts).items()}
debuts={str(t.partition):o for t,o in c.beginning_offsets(parts).items()};c.close()
perdu=False
print('Kafka, offsets disponibles :',{k:(debuts[k],fins[k]) for k in fins})
for requete in ['bronze','silver']:
    fichiers=[p for p in (LAKE/'checkpoints'/requete/'offsets').glob('*') if p.name.isdigit()]
    if fichiers:
        lus=json.loads(max(fichiers,key=lambda p:int(p.name)).read_text().splitlines()[-1])['trips']
        print('Checkpoint',requete,':',lus)
        perdu=perdu or any(not debuts.get(k,0)<=v<=fins.get(k,0) for k,v in lus.items())
if perdu:
    archive=LAKE/time.strftime('archive_%Y%m%d_%H%M%S');archive.mkdir()
    for d in ['bronze/trips_raw','silver/trips_clean','gold/kpi_city_10min','gold/rates_sliding','gold/user_sessions','checkpoints','monitoring']:
        if (LAKE/d).exists():
            (archive/d).parent.mkdir(parents=True,exist_ok=True);(LAKE/d).rename(archive/d)
    print('Offsets introuvables dans Kafka : anciennes sorties rangées dans',archive.name)
else:print('Reprise possible au bon offset.')

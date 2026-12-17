"""Capture actual CLI outputs for the evidence viewer and report."""
from pathlib import Path
import subprocess, datetime, argparse
ROOT=Path(__file__).resolve().parents[1]
def run(name,args):
    proc=subprocess.run(args,cwd=ROOT,text=True,capture_output=True,encoding='utf-8',errors='replace')
    result='$ '+' '.join(args)+'\n\n'+proc.stdout+'\n'+proc.stderr+'\nExit code: '+str(proc.returncode)
    (ROOT/'evidence'/name).write_text(result,encoding='utf-8')
    print(name,proc.returncode)

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--consumer',action='store_true');args=parser.parse_args()
    run('kafka_topic.txt',['docker','compose','exec','-T','kafka','/opt/bitnami/kafka/bin/kafka-topics.sh','--bootstrap-server','kafka:9092','--describe','--topic','trips'])
    if args.consumer:
        run('kafka_audit_consumer.txt',['docker','compose','exec','-T','kafka','/opt/bitnami/kafka/bin/kafka-console-consumer.sh','--bootstrap-server','kafka:9092','--topic','trips','--group','pedali-audit','--from-beginning','--consumer-property','auto.commit.interval.ms=1000','--timeout-ms','8000'])
    run('kafka_consumer_groups.txt',['docker','compose','exec','-T','kafka','/opt/bitnami/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','kafka:9092','--describe','--all-groups'])
    run('mc_lake_recursive.txt',['docker','compose','exec','-T','minio','mc','ls','--recursive','local/lake/'])
    full=(ROOT/'evidence/mc_lake_recursive.txt').read_text(encoding='utf-8')
    excerpt=['$ mc ls --recursive local/lake/','Extraits exacts par couche ; sortie integrale : evidence/mc_lake_recursive.txt','']
    for prefix in ['bronze/','silver/','gold/','checkpoints/']:
        excerpt.append('--- '+prefix+' ---')
        lines=[line for line in full.splitlines() if prefix in line and ('part-' in line or prefix=='checkpoints/' or '.jsonl' in line or '_delta_log' in line)]
        if prefix=='gold/':
            lines=[next((line for line in lines if marker in line),'') for marker in ['gold/kpi_city_10min/_delta_log/','gold/kpi_city_10min/part-','gold/graph_analysis/graphx/']]
        excerpt.extend(lines[:3]);excerpt.append('')
    (ROOT/'evidence/mc_lake_layers.txt').write_text('\n'.join(excerpt),encoding='utf-8')

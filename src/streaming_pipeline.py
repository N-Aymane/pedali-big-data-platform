"""Structured Streaming Kafka -> Bronze JSON / Silver Parquet -> Gold Delta.

Execution finie de verification: --stage source, puis --stage gold.
Sans --live, AvailableNow vide le backlog en vrais micro-batches. --live emploie
trigger(processingTime='10 seconds'); Ctrl+C arrete, le checkpoint permet reprise.
"""
import argparse,json,shutil,time
from pathlib import Path
from pyspark.sql import functions as F
from common import ROOT,session,trip_schema,station_schema

def suivre(requetes):
    """Mode continu : journalise chaque micro-batch terminé, pour le tableau de bord."""
    dossier=ROOT/'lake/monitoring';dossier.mkdir(parents=True,exist_ok=True);vus={}
    while all(q.isActive for q in requetes):
        with (dossier/'live_progress.jsonl').open('a',encoding='utf-8') as f:
            for q in requetes:
                for x in q.recentProgress:
                    if x['batchId']<=vus.get(q.name,-1) or 'addBatch' not in x['durationMs']:continue
                    vus[q.name]=x['batchId'];etat=x.get('stateOperators') or [{}]
                    f.write(json.dumps({'query':q.name,'run':str(q.runId),'batch':x['batchId'],'time':x['timestamp'],
                        'rows':x['numInputRows'],'input_rps':x.get('inputRowsPerSecond'),'processed_rps':x.get('processedRowsPerSecond'),
                        'duration_ms':x['durationMs'].get('triggerExecution'),'watermark':x.get('eventTime',{}).get('watermark'),
                        'late_dropped':etat[0].get('numRowsDroppedByWatermark',0),
                        'duplicates_dropped':etat[0].get('customMetrics',{}).get('numDroppedDuplicateRows',0)})+'\n')
        time.sleep(3)
    for q in requetes:
        if q.exception():raise RuntimeError(str(q.exception()))

def main():
    p=argparse.ArgumentParser();p.add_argument('--stage',choices=['source','gold','inspect'],default='source')
    p.add_argument('--live',action='store_true');p.add_argument('--console',action='store_true');a=p.parse_args()
    s=session('Pedali-Streaming-'+a.stage,delta=True)
    evidence=ROOT/'evidence';evidence.mkdir(exist_ok=True)
    lake=str(ROOT/'lake');metrics=[];running=[]

    def execute(df,name,fmt,path=None,mode='append',partition=None):
        if a.live and fmt=='console':
            # Affichage de démonstration : il repart des messages récents, sans reprise à garantir.
            name+='_live';shutil.rmtree(ROOT/'lake/checkpoints'/name,ignore_errors=True)
        writer=(df.writeStream.queryName(name).format(fmt).outputMode(mode)
            .option('checkpointLocation',lake+'/checkpoints/'+name))
        if path:writer=writer.option('path',lake+'/'+path)
        if partition:writer=writer.partitionBy(*partition)
        if fmt=='console':writer=writer.option('truncate','false').option('numRows','8')
        if a.live:q=writer.trigger(processingTime='10 seconds').start()
        else:q=writer.trigger(availableNow=True).start()
        if a.live:
            running.append(q);return
        q.awaitTermination()
        progresses=q.recentProgress
        for record in progresses:
            record['query_name']=name;metrics.append(record)
            print('PROGRESS '+json.dumps({'query':name,'batch':record['batchId'],
                'input':record['numInputRows'],'watermark':record.get('eventTime',{}).get('watermark'),
                'state':record.get('stateOperators',[]),'sources':record.get('sources',[])}))

    def kafka(debut='earliest'):
        return (s.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:9092')
            .option('subscribe','trips').option('startingOffsets',debut)
            .option('maxOffsetsPerTrigger',2000 if a.live else 150).load())

    if a.stage=='source':
        raw=kafka()
        bronze=raw.select(F.col('value').cast('string').alias('value'),'topic','partition','offset','timestamp')
        execute(bronze,'bronze','json','bronze/trips_raw')
        parsed=kafka().select(F.from_json(F.col('value').cast('string'),trip_schema()).alias('trip')).select('trip.*')
        if a.console:
            if a.live:
                parsed_console=kafka('latest').select(F.from_json(F.col('value').cast('string'),trip_schema()).alias('trip')).select('trip.*')
            else:parsed_console=parsed
            execute(parsed_console.select('trip_id','city','status','event_time'),'raw_console','console')
            execute(parsed_console.groupBy('city','status').count(),'status_complete','console',mode='complete')
        stations=s.read.schema(station_schema()).json(str(ROOT/'data/stations.json')).select(
            F.col('id').alias('start_station'),'district','zone_type','capacity')
        clean=(parsed.filter("trip_id is not null and event_time is not null and city is not null")
            .filter(F.col('status').isin('RESERVED','UNLOCKED','ENDED','CANCELLED','FAULT_REPORTED'))
            .withWatermark('event_time','10 minutes').dropDuplicates(['trip_id','status'])
            .join(F.broadcast(stations),'start_station','inner')
            .withColumn('date',F.to_date('event_time'))
            .withColumn('trip_band',F.when(F.col('status')!='ENDED',F.lit(None).cast('string'))
                .when(F.col('duration_s')<600,'court').when(F.col('duration_s')<=1800,'moyen').otherwise('long')))
        execute(clean,'silver','parquet','silver/trips_clean',partition=['city','date'])
    elif a.stage=='gold':
        # Decoupler les etats: eviter une chaine dedoublonnage + agregation.
        schema=s.read.parquet(lake+'/silver/trips_clean').schema
        def silver():
            return s.readStream.schema(schema).option('maxFilesPerTrigger',400 if a.live else 8).parquet(lake+'/silver/trips_clean').withWatermark('event_time','10 minutes')
        tumbling=(silver().filter("status='ENDED'").groupBy(F.window('event_time','10 minutes'),'city')
            .agg(F.count('*').alias('trips'),F.round(F.sum('price_mad'),2).alias('revenue'),F.round(F.avg('duration_s'),2).alias('avg_duration')))
        execute(tumbling,'gold_tumbling','delta','gold/kpi_city_10min')
        sliding=(silver().groupBy(F.window('event_time','10 minutes','5 minutes'),'city')
            .agg(F.count('*').alias('events'),F.sum(F.when(F.col('status')=='FAULT_REPORTED',1).otherwise(0)).alias('faults'),
                 F.sum(F.when(F.col('status')=='CANCELLED',1).otherwise(0)).alias('cancellations'))
            .withColumn('fault_rate',F.col('faults')/F.col('events')).withColumn('cancellation_rate',F.col('cancellations')/F.col('events')))
        execute(sliding,'gold_sliding','parquet','gold/rates_sliding')
        sessions=(silver().groupBy('user_id',F.session_window('event_time','5 minutes').alias('session'))
            .agg(F.count('*').alias('events'),F.sum(F.when(F.col('status')=='ENDED',1).otherwise(0)).alias('trips'))
            .withColumn('duration_s',F.col('session.end').cast('long')-F.col('session.start').cast('long')))
        execute(sessions,'gold_sessions','parquet','gold/user_sessions')
    if a.live:
        suivre(running);return
    if a.stage in ('gold','inspect'):
        history=s.sql("DESCRIBE HISTORY delta.`"+lake+"/gold/kpi_city_10min`")
        (evidence/'delta_history.txt').write_text('DESCRIBE HISTORY delta.`lake/gold/kpi_city_10min`\n'+history._jdf.showString(20,40,False),encoding='utf-8')
        print(history._jdf.showString(20,40,False))
        summary={}
        for label,path,fmt in [('bronze','bronze/trips_raw','json'),('silver','silver/trips_clean','parquet'),
                               ('gold','gold/kpi_city_10min','delta'),('sliding','gold/rates_sliding','parquet'),('sessions','gold/user_sessions','parquet')]:
            summary[label]=s.read.format(fmt).load(lake+'/'+path).count()
        summary['duplicate_keys_silver']=s.read.parquet(lake+'/silver/trips_clean').groupBy('trip_id','status').count().filter('count>1').count()
        (evidence/'streaming_counts.json').write_text(json.dumps(summary,indent=2));print('COUNTS '+json.dumps(summary))
    old=[]
    target=evidence/'streaming_progress.json'
    if target.exists():old=json.loads(target.read_text())
    target.write_text(json.dumps(old+metrics,indent=2,default=str),encoding='utf-8')
    s.stop()

if __name__=='__main__':main()

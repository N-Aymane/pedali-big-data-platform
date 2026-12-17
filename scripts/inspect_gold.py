"""Real Spark batch read of Delta history and its persisted KPIs."""
import sys, json
sys.path.insert(0,'/opt/pedali/src')
from common import ROOT,session
from pyspark.sql import functions as F
s=session('Pedali-Verification-Gold',delta=True)
path=str(ROOT/'lake/gold/kpi_city_10min')
history=s.sql('DESCRIBE HISTORY delta.`'+path+'`')
compact=history.select('version','timestamp','operation',F.col('operationParameters.outputMode').alias('mode'),F.col('operationParameters.epochId').alias('epoch'),F.col('operationMetrics.numOutputRows').alias('rows')).orderBy(F.desc('version')).limit(10)
(ROOT/'evidence/delta_history_compact.txt').write_text('DESCRIBE HISTORY delta.`lake/gold/kpi_city_10min`\nProjection des colonnes version, timestamp, operation, mode, epoch, rows.\n\n'+compact._jdf.showString(10,0,False),encoding='utf-8')
gold=s.read.format('delta').load(path)
rows=gold.orderBy('window.start','city').limit(12)
(ROOT/'evidence/gold_kpi_sample.txt').write_text('Lecture batch reelle de la table Delta Gold\n'+rows._jdf.showString(12,0,False),encoding='utf-8')
print('Verified Delta versions:',history.count(),'KPI rows:',gold.count())
s.stop()

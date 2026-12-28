"""Copy the local demonstration lake to its real S3-compatible bucket.

This is a post-run copy, not a direct Spark S3A sink. Existing unrelated objects
are not deleted. A manifest records the exact files uploaded by this command.
"""
from pathlib import Path
import json, boto3, shutil
from botocore.exceptions import ClientError
ROOT=Path('/opt/pedali') if Path('/opt/pedali').exists() else Path(__file__).resolve().parents[1]
client=boto3.client('s3',endpoint_url='http://minio:9000',aws_access_key_id='minio',aws_secret_access_key='minio123',region_name='us-east-1')
(ROOT/'lake/bronze/history').mkdir(parents=True,exist_ok=True)
shutil.copyfile(ROOT/'data/trips_history.jsonl',ROOT/'lake/bronze/history/trips_history.jsonl')
try: client.head_bucket(Bucket='lake')
except ClientError: client.create_bucket(Bucket='lake')
files=[]
for path in sorted((ROOT/'lake').rglob('*')):
    if not path.is_file() or path.name.startswith('.'):continue
    key=path.relative_to(ROOT/'lake').as_posix()
    client.upload_file(str(path),'lake',key)
    files.append({'key':key,'bytes':path.stat().st_size})
(ROOT/'evidence/object_storage_manifest.json').write_text(json.dumps({'bucket':'lake','mode':'post-run-copy','files':files},indent=2),encoding='utf-8')
print('Uploaded',len(files),'files to lake; prefixes:',sorted(set(x['key'].split('/')[0] for x in files)))

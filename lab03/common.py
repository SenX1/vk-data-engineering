import os,sys,re,csv,json,itertools,collections
from pathlib import Path
ROOT=Path(__file__).resolve().parent
for path in [ROOT/'.deps',ROOT.parent/'02/.deps']:
    if path.exists():sys.path.insert(0,str(path))
import boto3
from botocore.config import Config

BUCKET='hh-lake'
RAW_KEY='php/it_vacancies_2024.csv'
SEGMENT_KEY='php/php_vacancies.csv'
PATTERN=r'(^|[^a-zа-яё0-9])php([0-9]+(\.[0-9]+)*)?([^a-zа-яё0-9]|$)'
RX=re.compile(PATTERN,re.I)
FIELDS=['vacancy_id','name','role','area','salary_from','salary_to','currency','gross','key_skills']
REGIONS=['Москва','Санкт-Петербург','Новосибирск']
def credentials():
    env={}
    p=ROOT/'.env'
    if p.exists():env=dict(line.split('=',1) for line in p.read_text().splitlines() if '=' in line)
    return os.environ.get('RUSTFS_ACCESS_KEY',env.get('RUSTFS_ACCESS_KEY')),os.environ.get('RUSTFS_SECRET_KEY',env.get('RUSTFS_SECRET_KEY'))
def client():
    a,b=credentials()
    if not a or not b:raise RuntimeError('Set RustFS credentials in .env or environment')
    return boto3.client('s3',endpoint_url=os.environ.get('S3_ENDPOINT','http://127.0.0.1:19000'),aws_access_key_id=a,aws_secret_access_key=b,region_name='us-east-1',config=Config(signature_version='s3v4',s3={'addressing_style':'path'},retries={'max_attempts':2},connect_timeout=5,read_timeout=120,request_checksum_calculation='when_required',response_checksum_validation='when_required'))
def matches(row):return row['role']=='Программист, разработчик' and RX.search(row['name'].lower()) is not None
def skills(text):return tuple(sorted(set(x.strip(' ').lower() for x in (text or '').split(';') if x.strip(' '))))
def combos(stack,k):return itertools.combinations(stack,k)
def save_counts(counts,method):
    out=ROOT/'results'/method;out.mkdir(exist_ok=True,parents=True)
    for k in (1,2,3):
        with (out/f'skills_{k}.csv').open('w',encoding='utf-8-sig',newline='') as f:
            w=csv.writer(f);w.writerow(['skill'+str(i) for i in range(1,k+1)]+['vacancies'])
            w.writerows([*key[1:],value] for key,value in sorted(counts.items()) if key[0]==k)
def summary(counts):return {str(k):{'unique':sum(key[0]==k for key in counts),'occurrences':sum(v for key,v in counts.items() if key[0]==k)} for k in (1,2,3)}

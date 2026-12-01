from common import *
import duckdb

def connect():
    con=duckdb.connect()
    con.execute("SET threads=4; SET memory_limit='2GB'; LOAD httpfs;")
    a,b=credentials()
    endpoint=os.environ.get('S3_ENDPOINT','http://127.0.0.1:19000').split('://',1)[-1]
    # Values are local credentials, never printed in logs or checked into Git.
    def quote(v):return "'"+v.replace("'","''")+"'"
    con.execute("CREATE SECRET rustfs (TYPE s3, KEY_ID "+quote(a)+", SECRET "+quote(b)+", REGION 'us-east-1', ENDPOINT "+quote(endpoint)+", URL_STYLE 'path', USE_SSL false)")
    return con

def prepare(con,optimized=False):
    projection=', '.join(FIELDS) if optimized else '*'
    con.execute("CREATE TEMP TABLE raw AS SELECT "+projection+" FROM read_csv('s3://"+BUCKET+"/"+RAW_KEY+"', header=true, all_varchar=true, sample_size=-1, null_padding=false)")
    query="""CREATE TEMP TABLE php AS
      SELECT *, list_sort(list_distinct(list_filter(
        list_transform(string_split(coalesce(key_skills, ''), ';'), lambda x: lower(trim(x))),
        lambda x: x <> ''))) AS skills
      FROM raw
      WHERE role = 'Программист, разработчик'
        AND regexp_matches(lower(name), $pattern$"""+PATTERN+"""$pattern$)
    """
    con.execute(query)
    return query

def query_for(k):
    fields=', '.join('p.skills['+i+'] AS skill'+str(j+1) for j,i in enumerate(['a','b','c'][:k]))
    joins=' CROSS JOIN range(1, len(p.skills)+1) x(a)'
    if k>=2:joins+=' CROSS JOIN range(a+1, len(p.skills)+1) y(b)'
    if k>=3:joins+=' CROSS JOIN range(b+1, len(p.skills)+1) z(c)'
    return 'SELECT '+fields+', count(*) AS vacancies FROM php p'+joins+' GROUP BY ALL ORDER BY '+', '.join('skill'+str(i) for i in range(1,k+1))

def run(optimized=False):
    con=connect();filter_sql=prepare(con,optimized);counts=collections.Counter()
    (ROOT/'filter.sql').write_text(filter_sql+';\n',encoding='utf-8')
    queries=[]
    for k in (1,2,3):
        q=query_for(k);queries.append(q+';')
        for row in con.execute(q).fetchall():counts[(k,*row[:-1])]=row[-1]
    (ROOT/'frequencies.sql').write_text('\n\n'.join(queries),encoding='utf-8')
    stats={'method':'duckdb-optimized' if optimized else 'duckdb','read_rows':con.execute('SELECT count(*) FROM raw').fetchone()[0],'selected_rows':con.execute('SELECT count(*) FROM php').fetchone()[0],'with_skills':con.execute('SELECT count(*) FROM php WHERE len(skills)>0').fetchone()[0],'counts':summary(counts),'duckdb_version':duckdb.__version__}
    con.close();return counts,stats

if __name__=='__main__':
    optimized='--optimized' in sys.argv
    counts,stats=run(optimized);method=stats['method'];save_counts(counts,method);(ROOT/'evidence'/f'{method}.json').write_text(json.dumps(stats,ensure_ascii=False,indent=2),encoding='utf-8');print(json.dumps(stats,ensure_ascii=False,indent=2),flush=True)

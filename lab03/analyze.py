import io,statistics,math
from common import *

def salary(row,audit):
    if row['currency'] not in ('RUR','RUB'):
        audit['not_rubles']+=1;return None
    if row['gross'].lower()!='false':
        audit['not_net']+=1;return None
    try:
        lo=float(row['salary_from']) if row['salary_from'] else None
        hi=float(row['salary_to']) if row['salary_to'] else None
    except ValueError:audit['invalid_salary']+=1;return None
    if any(v is not None and (not math.isfinite(v) or v<=0) for v in (lo,hi)) or (lo is not None and hi is not None and lo>hi):
        audit['invalid_salary']+=1;return None
    if lo is None and hi is None:audit['missing_bounds']+=1;return None
    audit['both_bounds' if lo is not None and hi is not None else 'one_bound']+=1
    return (lo+hi)/2 if lo is not None and hi is not None else (lo if lo is not None else hi)

def main():
    s3=client();stream=io.TextIOWrapper(s3.get_object(Bucket=BUCKET,Key=SEGMENT_KEY)['Body'],encoding='utf-8-sig',newline='')
    frequencies=collections.Counter();salaries=collections.defaultdict(list);regional=collections.defaultdict(collections.Counter);regional_salaries=collections.defaultdict(list);regional_combination_salary=collections.defaultdict(lambda: collections.defaultdict(list));regional_paid=collections.defaultdict(collections.Counter);region_n=collections.Counter();audit=collections.Counter();all_salaries=[];rows=0;ws=0
    for row in csv.DictReader(stream):
        assert matches(row);rows+=1;region=row['area'];region_n[region]+=1
        stack=skills(row['key_skills']);ws+=bool(stack);pay=salary(row,audit)
        if pay is not None:all_salaries.append(pay);regional_salaries[region].append(pay)
        for k in (1,2,3):
            for group in combos(stack,k):
                key=(k,*group);frequencies[key]+=1;regional[region][key]+=1
                if pay is not None:
                    salaries[key].append(pay);regional_paid[region][key]+=1
                    if region in REGIONS:regional_combination_salary[region][key].append(pay)
    stream.close()
    effects={}
    for k in (2,3):
        values=[]
        for key,pays in salaries.items():
            if key[0]!=k or len(pays)<30:continue
            bases=[(k-1,*base) for base in combos(key[1:],k-1)]
            base=min(bases,key=lambda b:(-frequencies[b],b))
            if len(salaries[base])<30:continue
            m=statistics.median(pays);bm=statistics.median(salaries[base]);delta=m-bm
            values.append({'skills':list(key[1:]),'all_vacancies':frequencies[key],'salary_vacancies':len(pays),'median':m,'base_skills':list(base[1:]),'base_all_vacancies':frequencies[base],'base_salary_vacancies':len(salaries[base]),'base_median':bm,'delta_rub':delta,'delta_percent':round(100*delta/bm,2)})
        effects[str(k)]={'positive':sorted([v for v in values if v['delta_rub']>0],key=lambda v:(-v['delta_rub'],-v['salary_vacancies'],v['skills']))[:5], 'negative':sorted([v for v in values if v['delta_rub']<0],key=lambda v:(v['delta_rub'],-v['salary_vacancies'],v['skills']))[:5],'eligible_combinations':len(values)}
    regions=[]
    for region in REGIONS:
        top={}
        for k in (1,2,3):
            items=sorted([(key,n) for key,n in regional[region].items() if key[0]==k],key=lambda x:(-x[1],x[0]))[:5]
            top[str(k)]=[{'skills':list(key[1:]),'vacancies':n,'share_percent':round(100*n/region_n[region],2),'salary_vacancies':regional_paid[region][key]} for key,n in items]
        regions.append({'region':region,'vacancies':region_n[region],'salary_vacancies':len(regional_salaries[region]),'median':statistics.median(regional_salaries[region]) if regional_salaries[region] else None,'counts':summary(regional[region]),'top':top})
    out={'php_rows':rows,'with_skills':ws,'salary_rows':len(all_salaries),'overall_median':statistics.median(all_salaries),'salary_audit':dict(audit),'salary_min_support':30,'effects':effects,'regions':regions}
    (ROOT/'results/analysis.json').write_text(json.dumps(out,ensure_ascii=False,indent=2),encoding='utf-8')
    with (ROOT/'results/salary_effects.csv').open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.writer(f);w.writerow(['stack_size','direction','skills','salary_vacancies','median','base_skills','base_median','delta_rub','delta_percent'])
        for k,groups in effects.items():
            for direction in ['positive','negative']:
                for v in groups[direction]:w.writerow([k,direction,' + '.join(v['skills']),v['salary_vacancies'],v['median'],' + '.join(v['base_skills']),v['base_median'],v['delta_rub'],v['delta_percent']])
    for k in (1,2,3):
        with (ROOT/'results'/f'regions_skills_{k}.csv').open('w',encoding='utf-8-sig',newline='') as f:
            w=csv.writer(f);w.writerow(['region']+['skill'+str(i) for i in range(1,k+1)]+['vacancies','salary_vacancies','median'])
            for region in REGIONS:
                for key,n in sorted(regional[region].items()):
                    if key[0]==k:
                        # Median for the particular regional combination, not the global one.
                        pays=regional_combination_salary[region][key]
                        w.writerow([region,*key[1:],n,len(pays),statistics.median(pays) if pays else ''])
    print(json.dumps(out,ensure_ascii=False,indent=2),flush=True)
if __name__=='__main__':main()

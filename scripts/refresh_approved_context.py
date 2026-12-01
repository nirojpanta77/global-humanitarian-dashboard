import csv, io, json, re, datetime as dt
from pathlib import Path
import requests
import pandas as pd
S=requests.Session()
S.headers['User-Agent']='Humanitarian contextual dashboard (national public aggregates)'
HDX='https://data.humdata.org/api/3/action/'
OPEN={'cc-by','cc-by-4.0','cc-by-igo','cc-zero','cc0','public-domain','odc-by','cc-by-sa','cc-by-sa-4.0'}
def norm(x):return re.sub(r'[^a-z0-9]','',str(x).lower())
def get(url,**kw):
    r=S.get(url,timeout=90,**kw);r.raise_for_status();return r
def package(slug):
    p=get(HDX+'package_show',params={'id':slug}).json()['result']
    if p.get('private') or p.get('license_id','').lower() not in OPEN:raise ValueError('dataset license not approved: '+str(p.get('license_id')))
    return p
def discover_access():
    q=get(HDX+'package_search',params={'q':'humanitarian access','rows':100,'fq':'organization:acaps'}).json()['result']['results']
    matches=[p for p in q if 'humanitarian access' in p.get('title','').lower() and not re.search(r'event|log|ukraine|core dataset',p.get('title',''),re.I)]
    print('ACAPS catalogue candidates:',[(p['name'],p.get('license_id')) for p in matches],flush=True)
    if not matches:raise ValueError('No ACAPS access dataset in HDX catalogue')
    return [package(p['name']) for p in matches if p.get('license_id','').lower() in OPEN]
def col(f,aliases):
    m={norm(c):c for c in f.columns}
    return next((m[norm(a)] for a in aliases if norm(a) in m),None)
def frames(resource):
    b=get(resource['url']).content
    if len(b)>100_000_000:raise ValueError('resource too large')
    if resource['format'].upper()=='CSV':
        yield pd.read_csv(io.BytesIO(b),dtype=str);return
    xl=pd.ExcelFile(io.BytesIO(b))
    for sheet in xl.sheet_names:
        for header in range(0,8):
            yield xl.parse(sheet,header=header,dtype=str)
def date_from_resource(r):
    s=r.get('name','')+' '+r.get('url','')
    m=re.search(r'(?:July|Jul|December|Dec)[_\s.-]*(202[456])',s,re.I)
    if m:return m[1]+('-07-01' if m[0].lower().startswith('jul') else '-12-01')
    m=re.search(r'(202[456])[_-]?(0[1-9]|1[0-2])',s)
    if m:return m[1]+'-'+m[2]+'-01'
    return None
def extract_access(p,scope):
    out=[]
    for r in p['resources']:
        if r.get('format','').upper() not in {'XLSX','XLS','CSV'}:continue
        date=date_from_resource(r)
        print('ACCESS resource:',r.get('name'),r.get('format'),'date',date,flush=True)
        for f in frames(r):
            iso=col(f,['iso3','iso3 code','country iso3','country code','ISO'])
            overall=col(f,['humanitarian access index','humanitarian access score','overall access score','overall score','access severity','access score','humanitarian access severity'])
            if not iso or not overall or not date:
                print('ACCESS schema:',list(map(str,f.columns))[:45],flush=True);continue
            # Explicit country-only rows: reject sheets with duplicate countries or mixed geography.
            a=f[f[iso].astype(str).str.upper().isin(scope)].copy()
            if a.empty or a[iso].str.upper().duplicated().any():continue
            if col(a,['admin1','admin2','subnational','province','district','region']):continue
            metrics={'access_overall':(overall,5)}
            for i in range(1,4):
                k=col(a,[f'pillar {i}',f'pillar {i} score'])
                if k:metrics[f'access_pillar_{i}']=(k,5)
            for i in range(1,10):
                k=col(a,[f'indicator {i}',f'indicator {i} score'])
                if k:metrics[f'access_indicator_{i}']=(k,3)
            for _,row in a.iterrows():
                for metric,(k,mx) in metrics.items():
                    v=pd.to_numeric(row[k],errors='coerce')
                    if pd.notna(v) and 0<=v<=mx:
                        out.append(dict(iso3=row[iso].upper(),period=date,metric=metric,value=float(v),source='ACAPS',url=r['url'],license=p['license_id']))
            break
    return out
def extract_dtm(scope):
    # HAPI's documented IDP source is IOM DTM. Check both source and export licenses.
    origin=package('global-iom-dtm-from-api')
    q=get(HDX+'package_search',params={'q':'title:"HDX HAPI" AND (idp OR displacement OR internally)','rows':100}).json()['result']['results']
    candidates=[p for p in q if p.get('title','').lower().startswith('hdx hapi') and re.search(r'internally.displaced|idps',p.get('title',''),re.I)]
    print('DTM HAPI candidates:',[(p['name'],p.get('license_id')) for p in candidates],flush=True)
    out=[]
    for candidate in candidates:
        p=package(candidate['name'])
        for r in p['resources']:
            if r.get('format','').upper()!='CSV':continue
            for f in frames(r):
                required={'location_code','admin_level','assessment_type','population','reference_period_end','operation'}
                if not required<=set(f.columns):continue
                a=f[f.location_code.isin(scope)&f.admin_level.isin(['0','0.0'])&f.assessment_type.eq('BA')].copy()
                if 'error' in a:a=a[a.error.fillna('').eq('')]
                a=a[a.reference_period_end.str.match(r'^202[456]-\d\d-\d\d',na=False)]
                a['period']=a.reference_period_end.str[:10]
                a['value']=pd.to_numeric(a.population,errors='coerce')
                a=a[a.value.notna()&(a.value>=0)]
                for (iso,period),g in a.groupby(['location_code','period']):
                    # Never sum or choose overlapping operations.
                    if g.operation.nunique(dropna=False)!=1 or g.value.nunique()!=1:continue
                    out.append(dict(iso3=iso,period=period,metric='dtm_idps',value=float(g.value.iloc[0]),source='IOM DTM via HDX HAPI',url=r['url'],license=p['license_id']))
    return out
def main():
    scope=set()
    with open('data/tables/plan_analytics/all_years.csv') as f:
        for r in csv.DictReader(f):
            if r['year'] in ('2024','2025','2026') and r['country_count']=='1' and (re.fullmatch(r'Humanitarian (?:needs and )?response plan',r['plan_type'],re.I) or (r['year'],r['plan_id']) in {('2024','1156'),('2025','1273'),('2026','1510')}) and not re.search(r'addendum|flash appeal',r['plan_name'],re.I):scope.add(r['iso3'])
    status={}
    rows=[]
    try:
        for p in discover_access():
            rows.extend(extract_access(p,scope))
        status['access']=dict(records=len(rows),countries=len({r['iso3'] for r in rows}),status='ok' if rows else 'schema_or_coverage_unverified')
    except Exception as e:status['access']={'status':'blocked','reason':str(e)[:200]}
    try:
        dtm=extract_dtm(scope);rows.extend(dtm)
        status['dtm']=dict(status='ok' if dtm else 'no_unambiguous_national_baselines',records=len(dtm),countries=len({r['iso3'] for r in dtm}))
    except Exception as e:status['dtm']={'status':'blocked','reason':str(e)[:200]}
    seen={}
    for r in rows:
        k=(r['iso3'],r['period'],r['metric'])
        if k in seen and seen[k]['value']!=r['value']:raise ValueError('conflicting duplicate national observation')
        seen[k]=r
    path=Path('data/context/approved_national.json')
    # Never overwrite previously validated data with an empty extraction.
    if seen:path.write_text(json.dumps({'observations':list(seen.values()),'status':status},indent=2))
    print(json.dumps(status))
    if not seen:raise SystemExit('No validated publicly licensed national observations')
if __name__=='__main__':main()

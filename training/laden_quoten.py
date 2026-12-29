import requests,pickle,random,re
from concurrent.futures import ThreadPoolExecutor
G=pickle.load(open('g.pkl','rb'));random.seed(1)
S=[d for d in G if d.get('htotalShots',0)+d.get('atotalShots',0)>0 and d['st']=='STATUS_FULL_TIME']
P=random.sample(S,3500);s=requests.Session()
def f(d):
    try:
        r=s.get(f"https://site.api.espn.com/apis/site/v2/sports/soccer/{d['l']}/summary",params={'event':d['id']},timeout=30).json()
    except Exception as e: return None
    ev=[]
    seen=set()
    for c in r.get('commentary',[]):
        p=c.get('play') or {}; t=(p.get('type') or {}).get('type'); 
        if not t: 
            if c['text'].startswith('Corner'): t='corner-text'
            else: continue
        if (p.get('id'),t) in seen: continue
        seen.add((p.get('id'),t))
        ev.append((p.get('clock',c['time']).get('value',0),(p.get('period')or{}).get('number'),t,(p.get('team')or{}).get('displayName')))
    x={'id':d['id'],'ev':ev,'hn':d['hn'],'an':d['an']}
    x['ros']=[(t['homeAway'],[(q['athlete']['id'],q.get('starter'),(q.get('position')or{}).get('abbreviation')) for q in t.get('roster',[])]) for t in r.get('rosters',[])]
    return x
with ThreadPoolExecutor(8) as p: R=[x for x in p.map(f,P) if x]
pickle.dump(R,open('s.pkl','wb'));print(len(R),sum(1 for x in R if len(x['ev'])>10))
from collections import Counter
print(Counter(e[2] for x in R for e in x['ev']).most_common(45))

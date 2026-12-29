import requests,pickle,random,re
from concurrent.futures import ThreadPoolExecutor
G=pickle.load(open('g.pkl','rb'));random.seed(1)
S=[d for d in G if d.get('htotalShots',0)+d.get('atotalShots',0)>0 and d['st']=='STATUS_FULL_TIME' and d['t']>'2026-08-01']
P=S;s=requests.Session();print(len(P),flush=True)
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
    x['odds']=[]
    for o in r.get('odds') or []:
        o=o or {}
        x['odds'].append((o.get('provider',{}).get('name'),o.get('overUnder'),o.get('overOdds'),o.get('underOdds'),(o.get('homeTeamOdds')or{}).get('moneyLine'),(o.get('drawOdds')or{}).get('moneyLine'),(o.get('awayTeamOdds')or{}).get('moneyLine')))
    x['h2h']=[(e.get('date'),[(c['homeAway'],c['team']['id'],c.get('score')) for c in e.get('competitors',[])]) for q in r.get('seasonseries',[]) if q.get('type')=='head-to-head' for e in q.get('events',[])]
    x['gc']=[(t['homeAway'],[(q['athlete']['id'],{s['name']:s.get('value') for s in q.get('stats',[]) if s['name'] in('totalGoals','goalAssists','totalShots','shotsOnTarget')}) for q in t.get('roster',[])]) for t in r.get('rosters',[])]
    return x
with ThreadPoolExecutor(8) as p: R=[x for x in p.map(f,P) if x]
pickle.dump(R,open('s2.pkl','wb'));print(len(R),sum(1 for x in R if len(x['ev'])>10))
from collections import Counter
print(Counter(e[2] for x in R for e in x['ev']).most_common(45))

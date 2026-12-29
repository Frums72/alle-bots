import requests,json,sys,pickle,time
from concurrent.futures import ThreadPoolExecutor
B="https://site.api.espn.com/apis/site/v2/sports/soccer/"
L="eng.1 eng.2 eng.3 eng.4 ger.1 ger.2 esp.1 esp.2 ita.1 ita.2 fra.1 fra.2 ned.1 por.1 bel.1 sco.1 tur.1 aut.1 den.1 swe.1 nor.1 gre.1 usa.1 bra.1 arg.1 mex.1 uefa.champions uefa.europa uefa.europa.conf ger.dfb_pokal eng.fa ksa.1 jpn.1 aus.1 sui.1".split()
M=[f"2025{m:02d}" for m in range(8,13)]+[f"2026{m:02d}" for m in range(1,13)]
s=requests.Session()
def dec(a):
    try:a=float(str(a).replace('EVEN','100'))
    except:return None
    if a==0: return None
    return round(1+(a/100 if a>0 else 100/-a),3)
def f(x):
    l,m=x
    for i in range(3):
        try:
            r=s.get(f"{B}{l}/scoreboard",params={"dates":m,"limit":500},timeout=30)
            if r.status_code!=200: return (l,m,r.status_code)
            break
        except Exception as e: time.sleep(1)
    else: return (l,m,'fail')
    out=[]
    for e in r.json().get('events',[]):
        c=e['competitions'][0]
        if not e['status']['type'].get('completed'): continue
        d={'id':e['id'],'l':l,'t':e['date'],'st':e['status']['type']['name'],'det':[]}
        for t in c['competitors']:
            k=t['homeAway'][0]; d[k]=t['team']['id'];d[k+'n']=t['team'].get('displayName')
            d[k+'g']=int(t.get('score') or 0)
            for q in t.get('statistics',[]):
                d[k+q['name']]=float(q['displayValue'] or 0) if q.get('displayValue','').replace('.','').isdigit() else 0
        for q in c.get('details',[]):
            d['det'].append((q['clock']['value'],q['type']['text'],q.get('team',{}).get('id'),q['scoringPlay'],q['redCard'],q['yellowCard'],q.get('ownGoal'),q.get('shootout')))
        o=(c.get('odds') or [None])[0]
        if o:
            try:
                tt=o.get('total',{});g=lambda x,y='close':(x.get(y) or {})
                d['ou']=(o.get('overUnder'),dec(g(tt.get('over',{})).get('odds')),dec(g(tt.get('under',{})).get('odds')),g(tt.get('over',{})).get('line'))
                ml=o.get('moneyline',{})
                d['ml']=(dec(g(ml.get('home',{})).get('odds')),dec(g(ml.get('draw',{})).get('odds')) or dec((o.get('drawOdds')or{}).get('moneyLine')),dec(g(ml.get('away',{})).get('odds')))
            except Exception as ex: d['oe']=repr(ex)
        out.append(d)
    return out
if __name__=='__main__':
    with ThreadPoolExecutor(8) as p: R=list(p.map(f,[(l,m) for l in L for m in M]))
    bad=[r for r in R if isinstance(r,tuple)];G={d['id']:d for r in R if isinstance(r,list) for d in r}
    print('fehler',bad[:20],len(bad)); pickle.dump(sorted(G.values(),key=lambda d:d['t']),open('g.pkl','wb'));print(len(G))

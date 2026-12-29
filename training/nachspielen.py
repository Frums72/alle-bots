"""Spielt vergangene Spiele Minute für Minute nach und zählt die Treffer jeder Regel.
Aufruf: python training/nachspielen.py ORDNER [AB_DATUM]"""
import os, pickle, sys, copy
from collections import defaultdict
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from livebot import fussball, regeln as R, wissen
O = sys.argv[1]; AB = sys.argv[2] if len(sys.argv) > 2 else "2026-10-20"
G = pickle.load(open(f"{O}/g.pkl", "rb")); S = {x["id"]: x for x in pickle.load(open(f"{O}/s2.pkl", "rb"))}
TORE = {"goal", "goal---header", "goal---volley", "goal---free-kick", "penalty---scored", "own-goal"}
SOT = {"shot-on-target"} | TORE - {"own-goal"}; SCH = SOT | {"shot-off-target", "shot-blocked", "shot-hit-woodwork"}
W = wissen.Wissen(); erg = defaultdict(list); spiele = 0; proSpiel = defaultdict(int); tage = set()

def spiel(g, phase="ende"):
    t = lambda p: fussball.Team(g[p], g[p + "n"], "", g[p + "g"], int(g.get(p + "totalShots", 0)), int(g.get(p + "shotsOnTarget", 0)), int(g.get(p + "wonCorners", 0)), int(g.get(p + "foulsCommitted", 0)), g.get(p + "possessionPct", 0))
    s = fussball.Spiel(g["id"], g["l"], g["l"], fussball.zeit(g["t"]), phase, 90, t("h"), t("a"), kuerzel=g["l"])
    for sek, txt, tid, tor, rot, gelb, _, sh in g["det"]:
        w = "h" if tid == g["h"] else "a"; tm = s.heim if w == "h" else s.gast
        if tor and not sh: s.tore.append((sek, w))
        if rot: tm.rot += 1; s.rote.append((sek, w))
        elif gelb: tm.gelb += 1
    return s

for g in G:
    ende = spiel(g); x = S.get(g["id"])
    if g["t"] >= AB and x and len(x["ev"]) > 25 and g["st"] == "STATUS_FULL_TIME" and len(ende.tore) == ende.summe:
        q = {}
        for o in x["odds"]:
            if o[0] == "DraftKings":
                q = dict(zip(("vor_linie", "vor_ueber", "vor_unter", "vor_heim", "vor_remis", "vor_gast"), [o[1]] + [fussball.dezimal(z) for z in o[2:7]]))
        s = copy.deepcopy(ende); s.quoten = {k: v for k, v in q.items() if v}
        erw = W.erwartung(s); ek = W.erw_ecken_karten(s); gesehen = set(); spiele += 1; tage.add(g["t"][:10])
        s.phase = "vor"
        for t in R.vorher(s, erw)[:1]: erg["vztore"].append((t.chance, R.auswerten(t.markt, t.linie, t.seite, ende), t.quote))
        ev = [(e[0] / 60, e[1] or (1 if e[0] <= 2700 else 2), e[2], "h" if e[3] == x["hn"] else "a") for e in x["ev"]]
        for mi in list(range(10, 46, 2)) + [45.5] + list(range(46, 76, 2)):
            per = 1 if mi < 46 else 2; bis = [e for e in ev if e[1] < per or (e[1] == per and (e[0] <= mi or mi == 45.5))]
            z = lambda a, w: sum(1 for e in bis if e[2] in a and e[3] == w)
            s.phase = "pause" if mi == 45.5 else "hz1" if per == 1 else "hz2"; s.minute = int(mi)
            for w, t in (("h", s.heim), ("a", s.gast)):
                t.tore = sum(1 for sek, k in ende.tore if k == w and (sek <= 2700 if per == 2 or mi == 45.5 else False) or (k == w and sek / 60 <= mi and (per == 2 or sek <= 2700)))
                t.schuesse, t.aufs_tor, t.ecken, t.gelb, t.rot, t.fouls = z(SCH, w), z(SOT, w), z({"corner-awarded"}, w), z({"yellow-card"}, w), z({"red-card"}, w), z({"foul"}, w)
            s.rote = [(sek, w) for sek, w in ende.rote if sek / 60 <= mi]
            for t in R.live(s, erw, ek):
                if t.art in gesehen: continue
                r = R.auswerten(t.markt, t.linie, t.seite, ende)
                if t.art in ("ecken", "karten") and abs(sum(1 for e in ev if e[2] == ("corner-awarded" if t.art == "ecken" else "yellow-card")) - (ende.ecken if t.art == "ecken" else ende.gelb)) > 0: continue
                gesehen.add(t.art); erg[t.art].append((t.chance, r, None)); proSpiel[g["id"]] += 1
    if g["st"] == "STATUS_FULL_TIME": W._lerne(ende)
print(f"{spiele} Spiele an {len(tage)} Tagen, {sum(len(v) for k, v in erg.items() if k != 'vztore')} Live-Tipps ({sum(proSpiel.values())/max(1,len(tage)):.0f} pro Tag)")
for k, v in sorted(erg.items()):
    v = [x for x in v if x[1] in (True, False)]
    if v:
        q = [(x[2] - 1 if x[1] else -1) for x in v if x[2]]
        print(f"{R.ARTEN[k][0]:20} Tipps {len(v):5}  angesagt {sum(x[0] for x in v)/len(v):.1%}  getroffen {sum(x[1] for x in v)/len(v):.1%}" + (f"  Ertrag je Einsatz {sum(q)/len(q):+.1%} ({len(q)})" if q else ""))

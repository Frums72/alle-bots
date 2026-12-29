"""Prüft die Saison-Simulation an 2025/26. Aufruf: python training/pruefe_langzeit.py ORDNER"""
import os, sys, pickle
from collections import defaultdict
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from livebot import fussball, wissen, langzeit as L
G = [g for g in pickle.load(open(f"{sys.argv[1]}/g.pkl", "rb")) if g["st"] == "STATUS_FULL_TIME"]
def spiel(g):
    t = lambda p: fussball.Team(g[p], g[p + "n"], "", g[p + "g"], int(g.get(p + "totalShots", 0)), int(g.get(p + "shotsOnTarget", 0)))
    return fussball.Spiel(g["id"], g["l"], g["l"], fussball.zeit(g["t"]), "ende", 90, t("h"), t("a"), kuerzel=g["l"])
def tab(gs):
    p, d = defaultdict(int), defaultdict(int)
    for g in gs:
        x, y = g["hg"], g["ag"]; p[g["h"]] += 3 * (x > y) + (x == y); p[g["a"]] += 3 * (y > x) + (x == y); d[g["h"]] += x - y; d[g["a"]] += y - x
    return p, d
import math
for un in (0.0, .12, .2, .3):
    paare = []
    for cut in ("2025-12-29", "2026-02-15", "2026-03-25"):
        W = wissen.Wissen()
        for g in G:
            if g["t"] < cut: W._lerne(spiel(g))
        for l, (o, u) in {**L.LIGEN, "eng.2": (2, 3), "esp.2": (2, 4), "ita.2": (2, 3), "fra.2": (2, 2)}.items():
            sai = [g for g in G if g["l"] == l and "2025-07" < g["t"] < "2026-06-05"]; p, d = tab(sai); n = len(p)
            zahl = n * (n - 1)
            if abs(len(sai) - zahl) > 3: 
                if un == 0 and cut[:4] == "2025": print("ausgelassen", l, len(sai), zahl)
                continue
            r = sorted(p, key=lambda t: (-p[t], -d[t])); alt = [g for g in sai if g["t"] < cut]; pa, da = tab(alt)
            for t in p: pa[t] += 0; da[t] += 0
            rest = [(g["h"], g["a"], *W.erwartung(spiel(g))[:2]) for g in sai if g["t"] >= cut]
            te, pl, _ = L.simuliere(dict(pa), dict(da), rest, 3000, un)
            for i, t in enumerate(te): paare += [("meister", (pl[:, i] == 1).mean(), r[0] == t), ("top", (pl[:, i] <= o).mean(), t in r[:o]), ("abstieg", (pl[:, i] > n - u).mean(), t in r[-u:])]
    ll = -sum(math.log(max(.002, min(.998, q if w else 1 - q))) for _, q, w in paare) / len(paare); print(f"Unsicherheit {un}: Fehler {ll:.4f}", end="  ")
    for a, b in ((.1, .3), (.3, .5), (.5, .65), (.65, .8), (.8, .95)):
        x = [(q, w) for _, q, w in paare if a <= q < b]; print(f"| {sum(q for q, _ in x)/len(x):.0%}→{sum(w for _, w in x)/len(x):.0%} ({len(x)})", end=" ")
    print()

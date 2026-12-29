"""Wie gut sind die Scheine, wenn nur Ergebnisse (football-data.org) und keine Quoten bekannt sind?
Aufruf: python training/pruefe_ohne_quote.py ORDNER"""
import os, pickle, sys
from collections import defaultdict
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from livebot import fdorg, fussball as F, regeln as R, wissen
G = sorted((g for g in pickle.load(open(f"{sys.argv[1]}/g.pkl", "rb")) if g["st"] == "STATUS_FULL_TIME" and g["l"] in fdorg.LIGA), key=lambda g: g["t"])
W = wissen.Wissen(); st = defaultdict(lambda: [0, 0, 0.0])
for i, g in enumerate(G):
    mk = lambda ph, a, b: F.Spiel(str(g["id"]), g["l"], g["l"], F.zeit(g["t"]), ph, 0, F.Team(str(g["h"]), g["hn"], "", a), F.Team(str(g["a"]), g["an"], "", b), kuerzel=g["l"])
    v, e = mk("vor", 0, 0), mk("ende", g["hg"], g["ag"])
    if i > 1500:
        w = [t for t in R.vorher(v, W.erwartung(v)) if t.chance >= .61]
        for n, t in [(f"bester ab {c:.0%}", w[0]) for c in (.61, .64, .67, .70) if w and w[0].chance >= c] + [("alle " + t.markt, t) for t in w]:
            a = st[n]; a[0] += 1; a[1] += R.auswerten(t.markt, t.linie, t.seite, e) is True; a[2] += t.chance
    W._lerne(e)
for k, (n, r, c) in sorted(st.items()): print(f"{k:16} {n:5} Tipps  angesagt {c / n:.1%}  getroffen {r / n:.1%}")

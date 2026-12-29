"""Bestimmt die Gewichte in livebot/modell.json und prüft sie an späteren Spielen.

Aufruf: python training/trainieren.py ORDNER   (Ordner mit g.pkl, s.pkl, s2.pkl aus laden_spiele.py, laden_quoten.py, laden_verlauf.py - im ORDNER ausführen)
"""
import json, math, os, pickle, sys, datetime as D
from collections import defaultdict
import numpy as np
hier = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(hier))
ziel = os.path.join(hier, "..", "livebot", "modell.json")
if not os.path.exists(ziel): json.dump({}, open(ziel, "w"))
from livebot import modell as M
O = sys.argv[1]; TRENN = "2026-10-20"
G = [g for g in pickle.load(open(f"{O}/g.pkl", "rb")) if g["st"] == "STATUS_FULL_TIME"]
S = {x["id"]: x for f in ("s.pkl", "s2.pkl") for x in pickle.load(open(f"{O}/{f}", "rb"))}

def dez(a):
    try: a = float(a)
    except (TypeError, ValueError): return None
    return None if not a else 1 + (a / 100 if a > 0 else 100 / -a)

def markt(s):
    for q in s.get("odds", []):
        if q[0] == "DraftKings" and q[1] == 2.5 and all(dez(z) for z in q[2:7]):
            a, b = 1 / dez(q[2]), 1 / dez(q[3]); z = [1 / dez(k) for k in q[4:7]]
            return M.markt_erwartung(a / (a + b), z[0] / sum(z), z[2] / sum(z))

TORE = {"goal", "goal---header", "goal---volley", "goal---free-kick", "penalty---scored", "own-goal"}
SOT = {"shot-on-target"} | TORE - {"own-goal"}
SCH = SOT | {"shot-off-target", "shot-blocked", "shot-hit-woodwork"}
T = defaultdict(list); E = defaultdict(list); K = defaultdict(list); LG = defaultdict(lambda: [1.45, 1.2, 30.]); LE = defaultdict(lambda: [10., 4., 30.])
zeilen = {"tore": [], "ecken": [], "karten": []}; spiele = 0
for g in G:
    ts = D.datetime.strptime(g["t"], "%Y-%m-%dT%H:%MZ").timestamp() / 86400
    lh, la, n = LG[g["l"]]; ce, ck, ne = LE[g["l"]]
    ah, dh, wh = M.staerke(T[g["h"]], ts); aa, da, wa = M.staerke(T[g["a"]], ts)
    def mittel(D_, liga):
        v = D_[g["h"]][-12:] + D_[g["a"]][-12:]
        return (sum(v) + 12 * liga) / (len(v) + 12)
    erw_e, erw_k = mittel(E, ce), mittel(K, ck)
    s = S.get(g["id"]); da_st = g.get("htotalShots", 0) + g.get("atotalShots", 0) > 0
    if s and wh > 3 and wa > 3 and len(s["ev"]) > 25:
        mk = markt(s); l1, l2 = M.mische(lh * ah * da, la * aa * dh, mk)
        ev = [(e[0] / 60, e[1], e[2], 0 if e[3] == s["hn"] else 1 if e[3] == s["an"] else None) for e in s["ev"]]
        tore = [(m, per, (1 - w if t == "own-goal" else w)) for m, per, t, w in ev if t in TORE and w is not None]
        # nur Spiele, bei denen der Verlauf zum Endstand passt
        fuer = [sum(1 for x in tore if x[2] == w) for w in (0, 1)]
        if fuer != [g["hg"], g["ag"]]:
            tore = [(m, per, w) for m, per, t, w in ev if t in TORE and w is not None]
            fuer = [sum(1 for x in tore if x[2] == w) for w in (0, 1)]
        eck = [m for m, per, t, w in ev if t == "corner-awarded"]
        if fuer == [g["hg"], g["ag"]]:
            spiele += 1; test = g["t"] >= TRENN
            for mi in range(5, 85, 5):
                per = 1 if mi <= 45 else 2
                # Zustand am Ende von Minute mi (bei 45: Halbzeitpause)
                bis = lambda m, p: (p or (1 if m <= 45 else 2)) < per or ((p or (1 if m <= 45 else 2)) == per and (m <= mi or mi == 45))
                st = [sum(1 for m, p, w in tore if w == k and bis(m, p)) for k in (0, 1)]
                z = lambda art, k: sum(1 for m, p, t, w in ev if t in art and w == k and bis(m, p))
                sot = [z(SOT, k) for k in (0, 1)]; sch = [z(SCH, k) for k in (0, 1)]; rot = [z({"red-card"}, k) for k in (0, 1)]
                xs = [M.merkmale_tore(*( (l1, l2) if k == 0 else (l2, l1)), mi, st[k] - st[1 - k], sot[k], sch[k], rot[k] - rot[1 - k], True) for k in (0, 1)]
                hz = [sum(1 for m, p, w in tore if w == k and (p or (1 if m <= 45 else 2)) == 1) for k in (0, 1)]
                for k in (0, 1): zeilen["tore"].append((test, mi, xs[k], fuer[k] - st[k], g["id"], k, st[k], hz[k]))
                if g.get("hwonCorners", 0) + g.get("awonCorners", 0) == len(eck) and eck:
                    b = sum(1 for m, p, t, w in ev if t == "corner-awarded" and bis(m, p))
                    zeilen["ecken"].append((test, mi, M.merkmale_ecken(erw_e, mi, b, abs(st[0] - st[1]), sum(sch)), len(eck) - b, g["id"], 0, b, 0))
                kk = [(m, p) for m, p, t, w in ev if t == "yellow-card"]; b = sum(1 for m, p in kk if bis(m, p))
                fo = sum(1 for m, p, t, w in ev if t == "foul" and bis(m, p))
                if kk: zeilen["karten"].append((test, mi, M.merkmale_karten(erw_k, mi, b, abs(st[0] - st[1]), fo), len(kk) - b, g["id"], 0, b, 0))
    v = [M.verdiente_tore(g[p + "g"], g.get(p + "totalShots", 0), g.get(p + "shotsOnTarget", 0), da_st) for p in "ha"]
    T[g["h"]].append((ts, v[0], v[1], lh, la)); T[g["a"]].append((ts, v[1], v[0], la, lh))
    n = min(n + 1, 300); LG[g["l"]] = [lh + (g["hg"] - lh) / n, la + (g["ag"] - la) / n, n]
    if da_st:
        c = g.get("hwonCorners", 0) + g.get("awonCorners", 0); y = sum(1 for d in g["det"] if d[5])
        ne = min(ne + 1, 300); LE[g["l"]] = [ce + (c - ce) / ne, ck + (y - ck) / ne, ne]
        for t in "ha": E[g[t]].append(c); K[g[t]].append(y)
print("Spiele mit Minutenverlauf:", spiele)

def fit(Z, stufen, leicht):
    namen = list(Z[0][2]); X = np.array([[float(z[1] == m) for m in stufen] + [z[2][k] for k in namen] for z in Z]); y = np.array([z[3] for z in Z], float)
    b = np.zeros(X.shape[1]); b[:len(stufen)] = math.log(y.mean() + .1)
    R = np.eye(X.shape[1]) * leicht
    for _ in range(40):
        mu = np.exp(np.clip(X @ b, -8, 4)); neu = np.linalg.solve(X.T @ (X * mu[:, None]) + R, X.T @ (y - mu) - R @ b)
        b += neu
        if abs(neu).max() < 1e-8: break
    return dict(zip(namen, b[len(stufen):])), dict(zip(stufen, b[:len(stufen)]))

aus = {}
stufen = list(range(5, 85, 5))
zeilen["hz1"] = [z[:3] + (z[7] - z[6],) + z[4:] for z in zeilen["tore"] if z[1] <= 40]
for art, Z in zeilen.items():
    st_ = [s for s in stufen if art != "hz1" or s <= 40]; w, m = fit([z for z in Z if not z[0]], st_, 1.0)
    m[0] = m[5] + (m[5] - m[10])
    aus[art] = {"w": {k: round(float(v), 4) for k, v in w.items()}, "minute": {str(k): round(float(m[k]), 4) for k in sorted(m)}}
    M.GEWICHTE[art] = aus[art]
    if art in ("ecken", "karten"):
        mu = np.array([M._mu(art, z[1], z[2]) for z in Z if not z[0]]); y = np.array([z[3] for z in Z if not z[0]])
        zus = ((y - mu) ** 2 - mu).sum() / (mu ** 2).sum()
        if zus > 0: aus[art]["streuung"] = round(float(1 / zus), 2)
    print(art, "train", sum(not z[0] for z in Z), "test", sum(z[0] for z in Z), aus[art])
json.dump(aus, open(ziel, "w"), indent=1)

def tabelle(name, paare):
    b = defaultdict(list)
    for p, y in paare:
        for q, yy in ((p, y), (1 - p, not y)):
            if q >= .5: b[min(.95, math.floor(q * 20) / 20)].append((q, yy))
    print("\n" + name + "  (gesagt -> eingetroffen)")
    for k in sorted(b): v = b[k]; print(f"  {sum(x[0] for x in v)/len(v):.1%} -> {sum(x[1] for x in v)/len(v):.1%}  n={len(v)}")
tt = defaultdict(dict)
for z in zeilen["tore"]:
    if z[0]: tt[(z[4], z[1])][z[5]] = z
pl = defaultdict(list)
for (i, mi), d in tt.items():
    mu = [M._mu("tore", mi, d[k][2]) for k in (0, 1)]; rest = d[0][3] + d[1][3]
    pl["noch mind. 1 Tor"].append((M.p_mehr_als(sum(mu), .5), rest > .5)); pl["noch mind. 2 Tore"].append((M.p_mehr_als(sum(mu), 1.5), rest > 1.5))
    pl["Team trifft noch"].append((1 - math.exp(-mu[0]), d[0][3] > 0))
for k, v in pl.items(): tabelle(k, v)
for art in ("ecken", "karten"):
    v = []
    for z in zeilen[art]:
        if z[0]:
            mu = M._mu(art, z[1], z[2])
            for off in (-1, 0, 1):
                l = round(mu) + off + .5
                if l > 0: v.append((M.p_mehr_als_breit(mu, l, art), z[3] > l))
    tabelle(art, v)
v = []
for (i, mi), d in tt.items():
    if 10 <= mi <= 30:
        mu = sum(M._mu("hz1", mi, d[k][2]) for k in (0, 1)); v.append((M.p_mehr_als(mu, .5), sum(d[k][7] - d[k][6] for k in (0, 1)) > .5))
tabelle("noch 1 Tor in Halbzeit 1", v)

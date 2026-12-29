"""python tests/test_livebot.py  -  prüft Auswertung und Ablauf ohne Internet und ohne Discord."""
import os, sys, time, json
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from livebot import espn, motor, nachricht as N, regeln as R, speicher, wissen, uhr
def S(h=0, a=0, phase="hz2", mi=60, tore=None, **k):
    s = espn.Spiel(k.pop("id", "1"), "9", "Test", k.pop("start", time.time() - 4000), phase, mi, espn.Team("1", "Heim", "", h), espn.Team("2", "Gast", "", a), kuerzel="ger.1")
    s.tore = tore if tore is not None else [(1000 + i, "h") for i in range(h)] + [(1500 + i, "a") for i in range(a)]
    for x, v in k.items():
        t, f = x.split("_", 1); setattr(s.heim if t == "h" else s.gast, f, v)
    return s
A = R.auswerten
# Auswertung
assert A("ueber", 2.5, "", S(2, 1)) is True and A("ueber", 2.5, "", S(1, 1)) is None and A("ueber", 2.5, "", S(1, 1, "ende", 90)) is False
assert A("unter", 2.5, "", S(1, 1, "ende", 90)) is True and A("unter", 2.5, "", S(3, 0)) is False and A("unter", 2.5, "", S(1, 1)) is None
assert A("team", .5, "a", S(2, 0, "ende", 90)) is False and A("team", .5, "a", S(0, 1)) is True
assert A("sieg", 0, "h", S(2, 0)) is None and A("sieg", 0, "h", S(2, 0, "ende", 90)) is True and A("sieg", 0, "a", S(1, 1, "ende", 90)) is False
assert A("beide", .5, "", S(1, 1)) is True and A("beide", .5, "", S(1, 0, "ende", 90)) is False
assert A("hz1", .5, "", S(1, 0, "hz1", 30)) is True and A("hz1", .5, "", S(0, 0, "hz1", 30)) is None and A("hz1", .5, "", S(1, 0, "hz2", 60, [(3000, "h")])) is False
assert A("ecken_ueber", 8.5, "", S(h_ecken=5, a_ecken=4)) is True and A("ecken_unter", 8.5, "", S(phase="ende", h_ecken=4, a_ecken=4, h_schuesse=9, h_ball=50, a_ball=50)) is True and A("ecken_ueber", 8.5, "", S(phase="ende")) == "storno"
v = S(2, 1, "ende", 120, [(100, "h"), (5400, "a"), (6500, "h")])          # 1:1 nach 90, 2:1 n.V.
assert A("ueber", 2.5, "", v) is False and A("sieg", 0, "h", v) is False and A("ecken_unter", 9.5, "", v) == "storno"
assert A("ueber", 2.5, "", S(phase="abgesagt")) == "storno"
assert espn.dezimal("+150") == 2.5 and espn.dezimal("-200") == 1.5 and espn.dezimal("EVEN") == 2 and espn.dezimal(None) is None
assert uhr.de(1782900000).utcoffset() is not None and uhr.de(1767225600).hour == 1 and uhr.de(1782864000).hour == 2     # Winter / Sommer
# Ablauf
post, edit, react = [], [], []
N.webhook = lambda n: "x"; N.sende = lambda n, e: post.append((n, e)) or {"id": str(len(post)), "channel_id": "7"}
N.aendere = lambda n, i, e: edit.append((n, i, e)) or True; N.reagiere = lambda *a: react.append(a)
W = wissen.Wissen(); W.erwartung = lambda s, *a: (1.9, 1.6, True); W.erw_ecken_karten = lambda s: (10, 4, False)
m = motor.Motor(speicher.Speicher(":memory:"), W); t0 = time.time()
druck = dict(h_schuesse=9, h_aufs_tor=4, h_ball=55, a_schuesse=8, a_aufs_tor=4, a_ball=45)
spiel = lambda **k: {"1": S(**{**druck, **k})}
m.live(spiel(mi=40, phase="hz1"), t0); assert len(post) == 1 and post[0][0] == "TORWART", post
m.live(spiel(mi=41, phase="hz1"), t0 + 60); assert len(post) == 1                       # kein Doppel
m.werte_aus(spiel(mi=42, h=1), t0 + 120); assert not edit                               # erst abwarten (VAR)
m.werte_aus(spiel(mi=43, h=0), t0 + 180); m.werte_aus(spiel(mi=44, h=1), t0 + 200); m.werte_aus(spiel(mi=45, h=1), t0 + 380); assert not edit
m.werte_aus(spiel(mi=50, h=1), t0 + 500); 
linie = m.db.frage("SELECT * FROM tipps")[0]
m.werte_aus(spiel(mi=90, h=3, phase="ende"), t0 + 4000); assert len(edit) == 1 and "Gewonnen" in edit[0][2]["title"] and react[0][2] == "✅", (edit, linie)
m.werte_aus(spiel(mi=90, h=3, phase="ende"), t0 + 4100); assert len(edit) == 1
m2 = motor.Motor(speicher.Speicher(":memory:"), W); post.clear()                         # hängende Spieluhr -> kein Tipp
W2 = spiel(mi=40, phase="hz1"); m2.uhrstand["1"] = (40, t0 - 600); m2.live(W2, t0); assert not post
viele = {str(i): S(id=str(i), mi=40, phase="hz1", **druck) for i in range(30)}            # Obergrenzen
for i in range(30): m2.uhrstand.clear(); m2.live(viele, t0 + i * 60)
assert len(post) <= motor.MAX_STUNDE and max(sum(p[0] == q for p in post) for q in {p[0] for p in post}) <= motor.MAX_ART_TAG, len(post)
N.sende = lambda *a: None; m3 = motor.Motor(speicher.Speicher(":memory:"), W); m3.live(spiel(mi=40, phase="hz1"), t0); assert not m3.db.frage("SELECT * FROM tipps")   # Discord weg
W.erwartung = lambda s, *a: 1 / 0
espn.spiele = lambda *a, **k: list(spiel(mi=40).values()); import io, contextlib
with contextlib.redirect_stderr(io.StringIO()): assert m3.runde(t0)[0] == 1               # Fehler in einem Teil stoppt nicht alles
print("Alle Prüfungen bestanden")

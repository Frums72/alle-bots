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
# Ablauf (Discord nachgestellt)
import io, contextlib
from livebot import langzeit as L, statistik, bild
assert N.kurz("Über 2,5 Tore") == "über 2.5 Tore" and N.kurz("Heim trifft noch") == "Heim trifft noch"
post, edit = [], []
def sende(k, e, b=None): post.append((k, e, b)); return {"id": str(len(post))}
def aendere(k, i, e, b=None): edit.append((k, i, e, b)); return True
N.sende, N.aendere = sende, aendere; N.BEREIT.update(N.KANAL)
W = wissen.Wissen(); W.erwartung = lambda s, *a: (1.9, 1.6, True); W.erw_ecken_karten = lambda s: (10, 4, False)
neu = lambda: motor.Motor(speicher.Speicher(":memory:"), W)
m = neu(); t0 = time.time()
druck = dict(h_schuesse=9, h_aufs_tor=4, h_ball=55, a_schuesse=8, a_aufs_tor=4, a_ball=45)
spiel = lambda **k: {"1": S(**{**druck, **k})}
m.live(spiel(mi=40, phase="hz1"), t0); assert len(post) == 1 and post[0][0] == "LIVE" and "LIVE FREE BET" in post[0][1]["description"] and "0.5/10" in post[0][1]["description"] and post[0][2][:4] == b"\x89PNG", post
m.live(spiel(mi=41, phase="hz1"), t0 + 60); assert len(post) == 1                       # kein Doppel
m.werte_aus(spiel(mi=41, phase="hz1"), t0 + 60); assert not edit                        # gleicher Stand -> Bild bleibt
m.werte_aus(spiel(mi=42, h=1, phase="hz1"), t0 + 120); assert len(edit) == 1 and "✅" not in edit[0][2]["description"]   # Tor -> neues Bild, noch keine Wertung (VAR)
m.werte_aus(spiel(mi=43, h=0, phase="hz1"), t0 + 180); m.werte_aus(spiel(mi=44, h=1, phase="hz1"), t0 + 200); m.werte_aus(spiel(mi=45, h=1, phase="hz1"), t0 + 380)
assert not any("✅" in e[2]["description"] for e in edit)
m.werte_aus(spiel(mi=90, h=3, phase="ende"), t0 + 4000); assert "✅✅✅✅" in edit[-1][2]["description"]; n = len(edit)
m.werte_aus(spiel(mi=90, h=3, phase="ende"), t0 + 4100); assert len(edit) == n
m.tafel(t0 + 4100); m.tafel(t0 + 4160); assert [p[0] for p in post].count("QUOTE") == 1 and "Gesamt" in post[-1][1]["description"]   # eine Statistik-Nachricht
m.tafelstand = None; m.tafel(t0 + 4200); assert edit[-1][0] == "QUOTE" and [p[0] for p in post].count("QUOTE") == 1                   # danach nur noch ändern
m2 = neu(); post.clear(); W2 = spiel(mi=40, phase="hz1"); m2.uhrstand["1"] = (40, t0 - 600); m2.live(W2, t0); assert not post          # hängende Spieluhr -> kein Tipp
viele = {str(i): S(id=str(i), mi=40, phase="hz1", **druck) for i in range(30)}            # Obergrenzen
for i in range(30): m2.uhrstand.clear(); m2.live(viele, t0 + i * 60)
assert 0 < len(post) <= motor.MAX_STUNDE
v = neu(); post.clear(); W.aufstellung = lambda s: {"h": {"n": 1, "namen": [], "torjaeger": "M. Muster"}, "a": None}; W.bedeutung = lambda s: ["Heim: Platz 1"]; W.news = lambda s: []
sp = {str(i): S(id=str(i), phase="vor", mi=0, start=t0 + 3000) for i in range(6)}
for i in range(5): v.vorher(sp, t0 + i * 610)
assert len(post) == 2 and post[0][0] == "SCHEINE" and "FREE BET" in post[0][1]["description"] and "LIVE" not in post[0][1]["description"] and "M. Muster" in post[0][1]["description"], len(post)   # höchstens 2 je Anstoßzeit
# Langzeit: Tipp, dann Saisonende
x = dict(fertig=False, anteil=.5, saison="2026", oben=2, unten=1, namen={"1": "A", "2": "B", "3": "C"}, logos={"1": "", "2": "", "3": ""}, punkte={"1": 9, "2": 5, "3": 1}, spiele={}, platz={"1": 1, "2": 2, "3": 3},
         meister={"1": .7, "2": .2, "3": .1}, top={"1": .95, "2": .75, "3": .3}, abstieg={"1": .01, "2": .2, "3": .79}, torjaeger={"9": .6}, schuetzen={"9": ("9", "Knipser", "1", 10, 9)})
L.rechne = lambda w, k, *a: x if k in ("ger.1", "eng.1", "esp.1") else None
import datetime
mi = datetime.datetime(2026, 12, 30, 13, tzinfo=datetime.timezone.utc).timestamp(); z = neu(); post.clear(); edit.clear()
z.langzeit(mi); z.langzeit(mi + 4000); assert len(post) == 2 and post[0][0] == "LANGZEIT" and "LANGZEIT BET" in post[0][1]["description"], len(post)
z.live({}, mi); z.werte_aus({}, mi + 40 * 86400); assert not edit                          # Langzeittipps verfallen nicht nach 36 Stunden
x.update(fertig=True, meister={"1": 1, "2": 0, "3": 0}, abstieg={"1": 0, "2": 0, "3": 1}, top={"1": 1, "2": 1, "3": 0}, torjaeger={"9": 1}); z.langzeit(mi + 86400 * 150)
assert len(edit) == 2 and all("✅" in e[2]["description"] for e in edit), edit
# Discord weg: Tipp wird nicht als gesendet gespeichert; Fehler in einem Teil stoppt nicht alles
N.sende = lambda *a: None; m3 = neu(); m3.live(spiel(mi=40, phase="hz1"), t0); assert not m3.db.frage("SELECT * FROM tipps")
bild.spiel = lambda *a, **k: 1 / 0; N.sende = sende; post.clear()
with contextlib.redirect_stderr(io.StringIO()): m3.live(spiel(mi=40, phase="hz1"), t0)
assert len(post) == 1 and post[0][2] is None                                              # Bild kaputt -> Nachricht kommt trotzdem
W.erwartung = lambda s, *a: 1 / 0; espn.spiele = lambda *a, **k: list(spiel(mi=40).values())
with contextlib.redirect_stderr(io.StringIO()): assert m3.runde(t0)[0] == 1
print("Alle Prüfungen bestanden")

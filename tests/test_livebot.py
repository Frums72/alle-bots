"""python tests/test_livebot.py  -  prüft Auswertung und Ablauf ohne Internet und ohne Discord."""
import os, sys, time, json
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from livebot import fussball, motor, nachricht as N, regeln as R, speicher, wissen, uhr
from livebot.bild import tafel as tafel_echt
def S(h=0, a=0, phase="hz2", mi=60, tore=None, **k):
    s = fussball.Spiel(k.pop("id", "1"), "9", "Test", k.pop("start", time.time() - 60 * {"hz1": mi, "pause": 50, "hz2": mi + 16}.get(phase, 115)), phase, mi, fussball.Team("1", "Heim", "", h), fussball.Team("2", "Gast", "", a), kuerzel="ger.1")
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
assert fussball.dezimal("+150") == 2.5 and fussball.dezimal("-200") == 1.5 and fussball.dezimal("EVEN") == 2 and fussball.dezimal(None) is None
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
class A2:
    rest = 7000
    def quoten(self, i): return {}
    def ausfaelle(self, s): return {}
    def statistik(self, s): return s
    def tag(self, d): return []
    def live(self): return []
    def einzel(self, i): return None
neu = lambda: motor.Motor(speicher.Speicher(":memory:"), W, api=A2())
m = neu(); t0 = time.time()
druck = dict(h_schuesse=9, h_aufs_tor=4, h_ball=55, a_schuesse=8, a_aufs_tor=4, a_ball=45)
spiel = lambda **k: {"1": S(**{**druck, **k})}
m.live(spiel(mi=40, phase="hz1"), t0); assert len(post) == 1 and post[0][0] == "LIVE" and "LIVE FREE BET" in post[0][1]["description"] and "0.5/10" in post[0][1]["description"] and post[0][2][:4] == b"\x89PNG", [p[1] for p in post]
m.live(spiel(mi=41, phase="hz1"), t0 + 60); assert len(post) == 1                       # kein Doppel
m.werte_aus(spiel(mi=41, phase="hz1"), t0 + 60); assert not edit                        # gleicher Stand -> Bild bleibt
m.werte_aus(spiel(mi=42, h=1, phase="hz1"), t0 + 120); assert len(edit) == 1 and "✅" not in edit[0][2]["description"]   # Tor -> neues Bild, noch keine Wertung (VAR)
m.werte_aus(spiel(mi=43, h=0, phase="hz1"), t0 + 180); m.werte_aus(spiel(mi=44, h=1, phase="hz1"), t0 + 200); m.werte_aus(spiel(mi=45, h=1, phase="hz1"), t0 + 380)
assert not any("✅" in e[2]["description"] for e in edit)
m.werte_aus(spiel(mi=90, h=3, phase="ende"), t0 + 4000); assert "✅✅✅✅" in edit[-1][2]["description"]; n = len(edit)
m.werte_aus(spiel(mi=90, h=3, phase="ende"), t0 + 4100); assert len(edit) == n
m.tafel(t0 + 4100); m.tafel(t0 + 4160); assert [p[0] for p in post].count("QUOTE") == 1 and "BETTINGLAB HEUTE" in post[-1][1]["description"]   # eine Statistik-Nachricht
m.tafelstand = None; m.tafel(t0 + 4200); assert edit[-1][0] == "QUOTE" and [p[0] for p in post].count("QUOTE") == 1                   # danach nur noch ändern
m2 = neu(); post.clear(); W2 = spiel(mi=40, phase="hz1"); W2["1"].start = t0 - 3600; m2.live(W2, t0); assert not post          # hängende Spieluhr -> kein Tipp
viele = {str(i): S(id=str(i), mi=40, phase="hz1", **druck) for i in range(30)}            # Obergrenzen
for i in range(30): m2.live(viele, t0 + i * 60)
assert 0 < len(post) <= motor.MAX_STUNDE
v = neu(); post.clear(); W.torjaeger_fehlt = lambda s, v: ["Heim: Torjäger M. Muster (9 Tore) fällt aus"]; W.bedeutung = lambda s: ["Heim: Platz 1"]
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
assert len(edit) == 2 and all("✅" in e[2]["description"] and e[3][:4] == b"\x89PNG" for e in edit), [e[2] for e in edit]
# Discord weg: Tipp wird nicht als gesendet gespeichert; Fehler in einem Teil stoppt nicht alles
N.sende = lambda *a: None; m3 = neu(); m3.live(spiel(mi=40, phase="hz1"), t0); assert not m3.db.frage("SELECT * FROM tipps")
bild.spiel = lambda *a, **k: 1 / 0; N.sende = sende; post.clear()
with contextlib.redirect_stderr(io.StringIO()): m3.live(spiel(mi=40, phase="hz1"), t0)
assert len(post) == 1 and post[0][2] is None                                              # Bild kaputt -> Nachricht kommt trotzdem
W.erwartung = lambda s, *a: 1 / 0; m3.plan = spiel(mi=40)
with contextlib.redirect_stderr(io.StringIO()): m3.runde(t0)
W.erwartung = lambda s, *a: (1.9, 1.6, True); W.erw_ecken_karten = lambda s: (10, 4, True)
# Voller Samstag: Tipps kommen, alles wird ausgewertet, das Tageslimit hält
import random
class Sim(A2):
    def __init__(self): self.n = 0; self.art = {}
    @property
    def rest(self): return max(0, 7500 - self.n)
    def z(self, a): self.n += 1; self.art[a] = self.art.get(a, 0) + 1
    def quoten(self, i): self.z("quote"); assert SPIELE[i][0] > UHR[0]; return {"vor_heim": 2.0, "vor_remis": 3.6, "vor_gast": 3.8, "vor_linie": 2.5, "vor_ueber": 1.75, "vor_unter": 2.1, "vor_beide": 1.7}
    def ausfaelle(self, s): self.z("ausfall"); return {}
    def spiel(self, i):
        st, liga = SPIELE[i]; m = (UHR[0] - st) / 60; ph, mi = ("vor", 0) if m < 0 else ("hz1", int(m)) if m < 46 else ("pause", 45) if m < 61 else ("hz2", int(m - 16)) if m < 108 else ("ende", 90)
        tore = [(x * 60, w) for x, w in TORE[i] if x <= mi]
        s = S(sum(w == "h" for _, w in tore), sum(w == "a" for _, w in tore), ph, mi, tore, id=i, start=st); s.kuerzel = liga; s.geholt = UHR[0]; return s
    def statistik(self, s):
        self.z("statistik"); s.voll = True
        for k, v in druck.items(): setattr(s.heim if k[0] == "h" else s.gast, k[2:], v)
        s.heim.ecken = s.gast.ecken = s.minute // 16; s.heim.gelb = s.minute // 25; return s
    def tag(self, d): self.z("tag"); return [self.spiel(i) for i in SPIELE]
    def live(self): self.z("live"); return [s for s in map(self.spiel, SPIELE) if s.laeuft or s.phase == "ende" and UHR[0] - s.start < 118 * 60]
    def einzel(self, i): self.z("einzel"); return self.statistik(self.spiel(i))
random.seed(1); morgens = datetime.datetime(2026, 12, 19, 7, 30, tzinfo=datetime.timezone.utc).timestamp(); UHR = [morgens]; SPIELE = {}; TORE = {}
for h, n in ((5, 6), (6.5, 14), (7, 20), (9.5, 8), (12, 10), (13, 5)):
    for _ in range(n): i = str(100 + len(SPIELE)); SPIELE[i] = (morgens + h * 3600, random.choice(["ger.1", "eng.1", "eng.3", "sco.1", "ita.1", "bel.1"])); TORE[i] = [(random.randint(1, 90), random.choice("ha")) for _ in range(random.randint(0, 5))]
N.sende = sende; bild.spiel = lambda *a, **k: b"x"; bild.tafel = lambda t: b"x"; post.clear(); sim = Sim(); t = motor.Motor(speicher.Speicher(":memory:"), W, api=sim)
with contextlib.redirect_stdout(io.StringIO()):
    while UHR[0] < morgens + 17 * 3600: t.runde(UHR[0]); UHR[0] += 60
alle = t.db.frage("SELECT * FROM tipps"); offen = [x for x in alle if x["status"] == "offen"]
print(f"Samstag im Test: {sim.n} Abfragen {sim.art}, {len(alle)} Tipps ({sum(x['kanal'] == 'LIVE' for x in alle)} live), {len(offen)} offen")
assert sim.n <= 5000 and not offen and sum(x["kanal"] == "LIVE" for x in alle) >= 5 and any(x["art"] == "tagestipp" for x in alle)
zl = sorted(x["zeit"] for x in alle if x["kanal"] == "LIVE")                                  # Takt und Tempo der Auswertung
assert all(b - a >= 300 for a, b in zip(zl, zl[1:])) and all(sum(0 <= b - a < 3600 for b in zl) <= 3 for a in zl) and all(x["chance"] >= .7 for x in alle if x["kanal"] == "LIVE")
warte = max(x["fertig"] - (x["start"] + 108 * 60) for x in alle); assert warte <= 300, warte
print(f"Auswertung spätestens {warte / 60:.0f} Min nach Abpfiff")
# Karten-Tipp: schon im Spiel entschieden -> nicht bis Abpfiff warten; Endstand-Liste ohne Statistik stört nicht
UHR[0] = morgens + 6 * 3600; SPIELE = {"k": (UHR[0], "ger.1")}; TORE = {"k": []}; k = motor.Motor(speicher.Speicher(":memory:"), W, api=Sim()); st = UHR[0]
with contextlib.redirect_stdout(io.StringIO()):
    k.tagesplan(st)
    for sp_, li in (("karten_ueber", 1.5), ("ecken_ueber", 50.5)): k.db.neu(spiel="k", art=sp_[:6].strip("_"), markt=sp_, linie=li, seite="", text="x", chance=.7, zeit=st, start=st, status="offen", embed='{"description":""}', kanal="LIVE", nachricht="1", paarung="A – B", einsatz=.5)
    for i in range(125): UHR[0] = st + i * 60; k.beobachte(UHR[0]); k.werte_aus(k.plan, UHR[0])
e = {x["markt"]: x for x in k.db.frage("SELECT * FROM tipps")}
assert e["karten_ueber"]["status"] == "gewonnen" and e["karten_ueber"]["fertig"] - st < 80 * 60 and e["ecken_ueber"]["status"] == "verloren" and e["ecken_ueber"]["fertig"] - st <= 113 * 60, e
# Tafel: Zeiträume, Serie, offene und letzte Spiele
from livebot import statistik
assert statistik.serie([True, True, True, False, True]) == (1, 3) and statistik.serie([]) == (0, 0) and statistik.serie([False]) == (0, 0)
zr = {n: (a, b) for n, a, b in statistik.zeitraeume(datetime.datetime(2026, 12, 30, 22, 30, tzinfo=datetime.timezone.utc).timestamp())}; iso_ = lambda x: datetime.datetime.fromtimestamp(x, datetime.timezone.utc).isoformat()[:16]
assert iso_(zr["Heute"][0]) == "2026-12-30T05:00" and iso_(zr["Diese Woche"][0]) == "2026-12-28T05:00" and iso_(zr["Dieser Monat"][0]) == "2026-12-01T05:00"
assert iso_(statistik.zeitraeume(datetime.datetime(2026, 7, 5, 12, tzinfo=datetime.timezone.utc).timestamp())[0][1]) == "2026-07-05T04:00"
td = speicher.Speicher(":memory:")
for i, st_ in enumerate(["gewonnen", "verloren", "gewonnen", "gewonnen", "offen", "offen", "offen", "offen"]): td.neu(spiel=str(i), art="tore", text="über 2.5 Tore", paarung=f"Heim {i} – Gast {i}", status=st_, fertig=t0 + i, start=t0 + (i - 5) * 600, zeit=t0, einsatz=.5, embed="{}")
pl = {"4": S(2, 1, "hz2", 63, id="4", start=t0 - 600)}; e_, dd, v1 = statistik.baue(td, t0 + 60, pl)
assert len(dd["offen"]) == 3 and (dd["offen"][0]["stand"], dd["offen"][0]["info"]) == ("2 : 1", "LIVE 63'") and [x["gut"] for x in dd["vorbei"]] == [True, True, False] and (dd["serie"], dd["rekord"]) == (2, 2)
pl["4"].minute = 64; assert statistik.baue(td, t0 + 60, pl)[2] != v1 and tafel_echt(dd)[:4] == b"\x89PNG"      # neue Spielminute -> Tafel wird erneuert
assert tafel_echt(statistik.baue(speicher.Speicher(":memory:"), t0)[1])[:4] == b"\x89PNG"      # noch keine Tipps
# Jeden Tag eine neue Nachricht, die alte wird zum Tagesabschluss
dt = lambda *a: datetime.datetime(*a, tzinfo=datetime.timezone.utc).timestamp()
tm = neu(); post.clear(); edit.clear(); tm.db.merke("tafel", "alt")      # alte Form des Merkers
tip = lambda i, st_, f_: tm.db.neu(spiel=i, art="tore", text="über 2.5 Tore", paarung=f"Heim {i} – Gast {i}", status=st_, fertig=f_, start=f_ - 6000, zeit=f_ - 3000, einsatz=.5, embed="{}", ergebnis="Endstand 2:1", chance=.7)
tip("a", "gewonnen", dt(2026, 12, 29, 21)); tm.tafel(dt(2026, 12, 29, 22)); assert not post and edit[-1][1] == "alt"
tip("b", "verloren", dt(2026, 12, 30, 1)); tm.tafel(dt(2026, 12, 30, 1, 5)); assert not post and "1 von 2 richtig" in edit[-1][2]["description"]      # nach Mitternacht: gleicher Wett-Tag
tm.tafel(dt(2026, 12, 30, 6)); assert not post and "TAGESABSCHLUSS" in edit[-1][2]["description"] and "Dienstag, 29.12." in edit[-1][2]["description"]; z_ = len(edit)
tm.tafel(dt(2026, 12, 30, 6, 30)); assert len(edit) == z_ and not post
tm.tafel(dt(2026, 12, 30, 9)); assert len(post) == 1 and "Mittwoch, 30.12." in post[0][1]["description"] and "Noch kein Ergebnis" in post[0][1]["description"]
tip("c", "gewonnen", dt(2026, 12, 30, 15)); tm.tafel(dt(2026, 12, 30, 15, 1)); assert len(post) == 1 and "✅ Heim c – Gast c **2:1**" in edit[-1][2]["description"] and len(edit[-1][2]["fields"]) == 6
# Einheiten ohne feste Quote: Mindestquote aus dem Tipp (1.02 / 0.7 = 1.46); mit Quote zählt die Quote
ez = lambda st_, q=None, c_=.7: dict(status=st_, quote=q, chance=c_, einsatz=.5)
assert abs(statistik.einheiten([ez("gewonnen")]) - .23) < 1e-9 and abs(statistik.einheiten([ez("gewonnen", 2.0), ez("verloren")])) < 1e-9 and statistik.einheiten([]) is None
d_ = edit[-1][2]; assert "### 💰 +2,30 €" in d_["description"] and "**+2,30 €**" in d_["description"] and d_["fields"][5]["value"] == "**−0,40 €**\naus 15 € Einsatz" and "nur mit Quote" not in d_["footer"]["text"], d_
# Langzeit: die allerersten Tipps auch ohne Mittwoch, danach nur mittwochs; Datenausfall verbraucht die Woche nicht; offene stehen in der Tagesnachricht
x.update(fertig=False, anteil=.5, meister={"1": .7, "2": .2, "3": .1}, top={"1": .95, "2": .75, "3": .3}, abstieg={"1": .01, "2": .2, "3": .79}, torjaeger={"9": .6}); N.sende = sende
lz = neu(); post.clear(); L_alt = L.rechne; L.rechne = lambda *a: None; lz.langzeit(dt(2026, 12, 31, 10)); assert not post and lz.db.merker("lz_woche") is None
L.rechne = L_alt; lz.langzeit(dt(2026, 12, 31, 11, 1)); assert len(post) == 2; lz.langzeit(dt(2027, 1, 5, 13)); assert len(post) == 2
assert "🏆 Langzeit" in statistik.baue(lz.db, dt(2026, 12, 31, 12))[0]["description"] and "Langzeit" not in statistik.baue(lz.db, dt(2026, 12, 31, 12), abschluss=True)[0]["description"]
x.update(fertig=True)
# Einsatz und Highbet
from livebot import regeln as RR
TT = lambda art, c, q=None: RR.Tipp(art, "ueber", 2.5, "", "Über 2,5 Tore", c, quote=q)
assert [RR.einsatz(TT("torflut", c)) for c in (.70, .75, .79, .82, .84)] == [.5, 1, 1.5, 2, 2.5] and RR.einsatz(TT("ecken", .84)) == 1.5 and RR.einsatz(TT("vztore", .75)) == .5
hs = S(2, 1, "hz2", 55); hs.quoten = {"vor_heim": 2}; assert "HIGHBET" in N.tipp(hs, TT("torflut", .83))["description"] and "**2/10**" in N.tipp(hs, TT("torflut", .83))["description"] and "HIGHBET" not in N.tipp(hs, TT("torflut", .8))["description"]
assert "HOT · 3" in N.fertig({"description": "x"}, "gewonnen", "", 3)["description"] and "HOT" not in N.fertig({"description": "x"}, "verloren", "", 3)["description"] and "HOT" not in N.fertig({"description": "x"}, "gewonnen", "", 2)["description"]
hh = [x for x in alle if x["einsatz"] >= 2]; assert len(hh) <= motor.MAX_HIGH and all(x["chance"] >= .82 for x in hh); print(f"{len(hh)} Highbets, Einsätze {sorted({x['einsatz'] for x in alle})}")
# Zuordnung der Teamnamen zwischen beiden Anbietern
w5 = wissen.Wissen(); P = lambda i, h, a: fussball.Spiel(i, "ger.1", "", t0, "vor", 0, fussball.Team("1" + i, h), fussball.Team("2" + i, a), kuerzel="ger.1")
w5.plan = {"ger.1": [P("1", "M'gladbach", "Bayern"), P("2", "Dortmund", "Leipzig"), P("3", "Mainz", "Köln")]}
for h, a, soll in (("Borussia Dortmund", "RB Leipzig", "2"), ("FSV Mainz 05", "1. FC Köln", "3"), ("Borussia Mönchengladbach", "Bayern München", "1"), ("Hamburger SV", "Freiburg", None)):
    e = w5.zuordnen(P("9", h, a)); assert (e.id if e else None) == soll, (h, a, e)
alt = {"author": {"name": "BettingLab"}, "color": 1, "footer": {"text": "BettingLab · 18+"}, "description": "x **FREE BET**\n\n🎯 **über 2.5 Tore** ab 1.56\n⚽ A - B\n🏆 Primeira Liga/Portugal\n💰 0.5/10\n-# 🏁 A: Platz 2"}
neu_ = N.glatt(alt); assert "(Quote ab 1.56)" in neu_["description"] and "Liga / Portugal" in neu_["description"] and "0.5/10" in neu_["description"] and "🏁" not in neu_["description"] and N.glatt(neu_) == neu_
# BSD-Antworten lesen
from livebot import bsd
roh = {"id": 7, "league_id": 5, "league_name": "Bundesliga", "home_team_id": 1, "home_team": "A", "away_team_id": 2, "away_team": "B", "event_date": "2026-12-19T14:30:00Z", "status": "inprogress", "period": "2nd_half", "current_minute": 60, "home_score": 2, "away_score": 1, "home_score_ht": 1, "away_score_ht": 0}
b = bsd.lies(roh); assert (b.phase, b.minute, b.stand, b.kuerzel) == ("hz2", 60, "2:1", "ger.1") and A("hz1", .5, "", b) is True and A("hz1", 1.5, "", b) is False
b = bsd.lies({**roh, "status": "finished", "period": "FT", "current_minute": None, "home_score_ht": None}); assert b.phase == "ende" and A("hz1", .5, "", b) == "storno" and A("ueber", 2.5, "", b) is True
b = bsd.lies({**roh, "status": "2nd_half", "period": "2T"}); assert b.phase == "hz2"
b = bsd.lies({**roh, "status": "aet", "period": "", "home_score": 1, "extra_time_score": {"home": 1, "away": 0}}); assert A("sieg", 0, "h", b) is False and A("ueber", 2.5, "", b) is False
assert bsd.lies({**roh, "league_id": 31}) is None and bsd.lies({**roh, "status": "postponed"}).phase == "abgesagt" and bsd.lies({**roh, "period": None}).phase == "unterbrochen"
# Lernen: falsche Art wird gebremst, gute bleibt, nicht gepostete zählen mit
from livebot import lernen, value as V
ln = lambda p, q, n: [(p, i < q * n, t0 - i * 3600) for i in range(n)]
assert abs(lernen.verschiebung([], t0)) < 1e-9 and lernen.verschiebung(ln(.75, .55, 80), t0) < -.2 and abs(lernen.verschiebung(ln(.75, .75, 80), t0)) < .03 and lernen.verschiebung(ln(.75, 0, 3), t0) > -.1 and lernen.verschiebung(ln(.7, .9, 200), t0) > .2
ld = speicher.Speicher(":memory:"); ld.neu(spiel="alt", art="tore", markt="ueber", linie=2.5, seite="", chance=.7, zeit=t0, start=t0, status="gewonnen", fertig=t0); le = lernen.Lernen(ld); lernen.Lernen(ld); assert le.anzahl() == 1
for i in range(120): le.merke(S(0, 0, id=f"x{i}", start=t0 - 7000), RR.Tipp("tore", "ueber", 2.5, "", "", .78), t0); le.merke(S(id=f"x{i}", start=t0 - 7000), RR.Tipp("torflut", "ueber", .5, "", "", .7), t0)
le.werte_aus({f"x{i}": S(1 + (i % 2) * 2, 0, "ende", 90, id=f"x{i}") for i in range(120)}, t0); assert le.anzahl() == 241 and not le.offen(t0)
g_, b_ = (le.korrigiere(RR.Tipp(a, "ueber", 2.5, "", "", .75), t0 + 4000).chance for a in ("torflut", "tore")); assert g_ > .78 and b_ < motor.MIN_LIVE, (g_, b_)
le.merke(S(id="weg", start=t0 - 41 * 3600), RR.Tipp("tore", "ueber", 2.5, "", "", .7), t0); le.werte_aus({}, t0); assert not le.offen(t0)
assert alle and len(t.db.frage("SELECT * FROM schatten WHERE treffer IS NOT NULL")) > len(alle); print(len(t.db.frage("SELECT * FROM schatten")), "Situationen beobachtet bei", len(alle), "Tipps")
# Quotenvergleich
assert abs(sum(V.fair([2.0, 3.6, 3.9])) - 1) < 1e-6 and V.fair([1.9, 1.9]) == V.fair([1.9, 1.9]) and abs(V.fair([1.9, 1.9])[0] - .5) < 1e-6
def ang(start, heim, gast, h2h, ueber, scharf=((2.0, 3.6, 3.9), (1.95, 1.95)), alt=0):
    z_ = lambda x: datetime.datetime.fromtimestamp(x, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    b_ = lambda k, a, u, z=0: {"key": k, "last_update": z_(start - 3600 - z), "markets": [{"key": "h2h", "outcomes": [{"name": n, "price": p} for n, p in zip((heim, gast, "Draw"), (a[0], a[2], a[1]))]}, {"key": "totals", "outcomes": [{"name": n, "price": p, "point": 2.5} for n, p in zip(("Over", "Under"), u)]}]}
    return {"home_team": heim, "away_team": gast, "commence_time": z_(start), "bookmakers": ([b_("pinnacle", *scharf)] if scharf else []) + [b_("betfair_ex_eu", (9, 9, 9), (9, 9))] + [b_(f"b{i}", h2h, u) for i, u in enumerate(ueber)] + [b_("alt", (5, 5, 5), (5, 5), 4000)]}
vs = S(phase="vor", mi=0, start=t0 + 7200); vs.heim.name, vs.gast.name = "Borussia Dortmund", "RB Leipzig"
vv = V.Value(speicher.Speicher(":memory:")); f_ = lambda ue, **k: vv.tipps(vs, [ang(t0 + 7200, "Dortmund", "RB Leipzig", (1.9, 3.4, 3.7), ue, **k)])
x_ = f_([(2.12, 1.7), (2.10, 1.75), (1.9, 1.85), (1.88, 1.9)]); assert len(x_) == 1 and x_[0].quote == 2.10 and x_[0].text == "Über 2,5 Tore" and abs(x_[0].chance - .5) < 1e-6, x_
assert not f_([(2.12, 1.7), (1.95, 1.75), (1.9, 1.85), (1.88, 1.9)]) and not f_([(2.6, 1.7)] * 4) and not f_([(2.12, 1.7)] * 3)      # Ausreißer, unglaubwürdig, zu wenige Anbieter
assert not vv.tipps(S(phase="vor", start=t0 + 7200), [ang(t0 + 7200, "Dortmund", "RB Leipzig", (1.9, 3.4, 3.7), [(2.1, 1.7)] * 4)]) and RR.einsatz(x_[0]) == 1.5 and "VALUE BET" in N.tipp(vs, x_[0])["description"] and "Value +5 %" in N.tipp(vs, x_[0])["description"] and "Value" not in N.fertig(N.tipp(vs, x_[0]), "gewonnen")["description"].replace("VALUE BET", "")
hs_ = S(phase="vor", start=t0 + 7200); hs_.heim.name, hs_.gast.name = "St. Johnstone", "Heart of Midlothian"; an_ = lambda a, b, d=0: ang(t0 + 7200 + d, a, b, (1.9, 3.4, 3.7), [(2.1, 1.7)] * 4)
assert V.passend([an_("Kilmarnock", "Falkirk"), an_("St Johnstone", "Hearts")], hs_)["away_team"] == "Hearts" and V.passend([an_("Kilmarnock", "Hearts")], hs_) is None and V.passend([an_("St Johnstone", "Hearts", 6000)], hs_) is None
# Ganzer Samstag mit Quotenvergleich: Value-Tipps kommen, Punkte reichen, schlechte Live-Quoten werden abgelehnt
os.environ["ODDS_API_KEY"] = "test"; abfragen = []; UM = {v: k for k, v in V.LIGA.items()}; LIVEQ = [1.60]; VORQ = [2.08]; PLAN = [((5, 6), (6.5, 14), (7, 20), (9.5, 8), (12, 10), (13, 5))]
class Antw:
    def __init__(self, x, code=200): self.x, self.status_code = x, code; self.headers = {"x-requests-remaining": str(500 - sum(abfragen)), "x-requests-last": str(abfragen[-1] if abfragen else 0)}
    def json(self): return self.x
def get_(url, params=None, **k):
    lg = UM[url.split("/")[-2]]; abfragen.append(len(params["markets"].split(","))); aus = []
    for i, (st, l) in SPIELE.items():
        if l != lg or st < UHR[0] - 7200: continue
        e = ang(st, f"Heim", f"Gast", (1.9, 3.4, 3.7), [(VORQ[0], 1.7)] * 5)
        if params["markets"] == "totals":
            for b in e["bookmakers"]: b["last_update"] = "2026-12-19T12:00:00Z"; b["markets"] = [{"key": "totals", "outcomes": [{"name": n, "price": LIVEQ[0], "point": p} for n in ("Over", "Under")]} for p in (.5, 1.5, 2.5, 3.5, 4.5)]
        aus.append(e)
    return Antw(aus)
import types; V.requests = types.SimpleNamespace(get=get_, RequestException=OSError)
def samstag(q):
    abfragen.clear(); LIVEQ[0] = q; random.seed(1); SPIELE.clear(); TORE.clear(); UHR[0] = morgens
    for h, n in PLAN[0]:
        for _ in range(n): i = str(100 + len(SPIELE)); SPIELE[i] = (morgens + h * 3600, random.choice(["ger.1", "eng.1", "eng.3", "sco.1", "ita.1", "bel.1"])); TORE[i] = [(random.randint(1, 90), random.choice("ha")) for _ in range(random.randint(0, 5))]
    m = motor.Motor(speicher.Speicher(":memory:"), W, api=Sim()); m.val.ausgabe = lambda j: 60 - sum(abfragen); aus = io.StringIO()
    with contextlib.redirect_stdout(aus):
        while UHR[0] < morgens + 17 * 3600: m.runde(UHR[0]); UHR[0] += 60
    return m, m.db.frage("SELECT * FROM tipps WHERE art NOT LIKE 'lz_%'"), aus.getvalue()
m_, gut, log_ = samstag(1.60); va = [x for x in gut if x["art"] == "value"]; lv = [x for x in gut if x["kanal"] == "LIVE"]
print(f"Samstag mit Vergleich: {len(va)} Value, {len(lv)} live ({sum(bool(x['quote']) for x in lv)} mit echter Quote), {sum(abfragen)} Punkte"); assert 4 <= len(va) <= motor.VORHER_TAG and sum(abfragen) <= 60 and all(x["status"] != "offen" and x["quote"] for x in va) and any(x["quote"] == 1.6 for x in lv) and sum(x["art"] == "tagestipp" for x in gut) == 1 and len({x["spiel"] for x in gut if x["kanal"] == "SCHEINE"}) == sum(x["kanal"] == "SCHEINE" for x in gut), va
m_, sch, log_ = samstag(1.05); assert "zu klein" in log_ and not any(x["quote"] == 1.05 for x in sch)
# Nur ein Abend mit Spielen und keine Value: mehr Live-Tipps pro Stunde, Vorab-Tipps zu fast fairen Quoten
PLAN[0] = ((12, 6), (12.25, 6), (12.75, 3)); VORQ[0] = 1.98; m_, ab_, log_ = samstag(1.60); lv = sorted(x["zeit"] for x in ab_ if x["kanal"] == "LIVE"); va = [x for x in ab_ if x["art"] == "value"]; dichte = max(sum(0 <= b - a < 3600 for b in lv) for a in lv)
print(f"Kurzer Abend: {len(va)} vorab, {len(lv)} live, höchstens {dichte} pro Stunde"); assert 3 <= len(va) <= motor.VORAB_ZIEL and 3 < dichte <= motor.MAX_KURZ and all(b - a >= 300 for a, b in zip(lv, lv[1:])) and len(lv) <= 14 and all("VALUE" not in x["embed"] for x in va)
VORQ[0] = 1.90; assert not [x for x in samstag(1.6)[1] if x["art"] == "value"]; VORQ[0] = 2.08      # schlechte Quoten: lieber kein Tipp
PLAN[0] = ((5, 6), (6.5, 14), (7, 20), (9.5, 8), (12, 10), (13, 5)); V.requests.get = lambda *a, **k: Antw({"error_code": "OUT_OF_USAGE_CREDITS"}, 401); m_, sch, log_ = samstag(1.6); assert log_.count("OUT_OF_USAGE_CREDITS") <= 4 and "test" not in log_ and any(x["art"] == "vztore" for x in sch) and any(x["kanal"] == "LIVE" for x in sch)
del os.environ["ODDS_API_KEY"]
# Verlängerung, unterbrochen
s = S(3, 2, "ende", 120); s.nach90 = (2, 2); assert A("ueber", 4.5, "", s) is False and A("sieg", 0, "h", s) is False
assert A("hz1", .5, "", S(0, 0, "unterbrochen", 20)) is None
# Ersatzbetrieb: API-Football gesperrt -> Scheine und Auswertung laufen über football-data.org
from livebot import fdorg
class Zu(A2):
    def nein(self, *a): raise fussball.DatenFehler("gesperrt")
    tag = live = einzel = quoten = ausfaelle = statistik = nein
def saison(k): return "2026", [S(3 * f, 1 * f, "ende" if f else "vor", 0, id=str(i), start=morgens + 4 * 3600 + i * 3600) for i in range(4)]
f = 0; W6 = wissen.Wissen(); W6.plan = {"ger.1": saison("ger.1")[1]}; W6.stand = time.time(); W6.erwartung = lambda s, *a: (2.0, 1.5, True); W6.bedeutung = lambda s: []; fdorg.saison = saison; post.clear(); edit.clear()
g = motor.Motor(speicher.Speicher(":memory:"), W6, api=Zu())
with contextlib.redirect_stdout(io.StringIO()):
    for m_ in range(0, 14 * 60, 1):
        if m_ == 9 * 60: f = 1
        g.runde(morgens + m_ * 60)
r = g.db.frage("SELECT * FROM tipps"); print("Ersatzbetrieb:", [(x["art"], x["text"], x["status"]) for x in r])
assert g.ersatz and any(x["art"] == "tagestipp" for x in r) and any(x["art"] == "vztore" for x in r) and all(x["status"] == "gewonnen" and x["quote"] is None for x in r) and len({x["spiel"] for x in r}) == len(r)
assert not any(p[0] == "LIVE" for p in post)
print("Alle Prüfungen bestanden")

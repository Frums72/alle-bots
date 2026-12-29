"""Hauptschleife: Spiele beobachten, Tipps senden, Ergebnisse eintragen.

Der kostenlose Tarif erlaubt 100 Abfragen am Tag. Deshalb: Tagesplan einmal holen, Live-Stände
so oft wie das Budget es erlaubt (dichter, wenn viele wichtige Spiele laufen), und nur bei den
interessantesten Spielen Statistik und Live-Quote dazuholen."""
import copy, json, os, threading, time, traceback
from . import bild, fdorg, fussball, langzeit as L, nachricht as N, regeln as R, statistik, uhr
from .api import Api
from .speicher import Speicher
from .wissen import Wissen

TAKT = 60
MAX_STUNDE = int(os.environ.get("LIVE_MAX_PRO_STUNDE", 6))
MAX_ART_TAG = int(os.environ.get("LIVE_MAX_PRO_ART", 5))
MAX_SPIEL = 2
VORHER_TAG = int(os.environ.get("VORHER_MAX_PRO_TAG", 4))
SPERRE_NACH_TIPP = 8 * 60          # so lange kein zweiter Tipp zum selben Spiel
TOP = {"ger.1", "eng.1", "esp.1", "ita.1", "fra.1", "uefa.champions", "ger.dfb_pokal"}
GUT = {"uefa.europa", "uefa.europa.conf", "ger.2", "ned.1", "por.1", "tur.1", "eng.2"}
RANG = lambda k: 1.0 if k in TOP else .5 if k in GUT else .2
QUOTEN_TAG = 14                    # so viele Spiele am Tag werden vor Anpfiff mit Quote geprüft
AUSSCHLUSS = ("friendly", "u17", "u18", "u19", "u20", "u21", "u23", "women's friendly")


class Motor:
    def __init__(self, speicher=None, wissen=None, pausiert=lambda: False, api=None):
        self.pausiert = pausiert
        self.db = speicher or Speicher(); self.w = wissen or Wissen(); self.api = api or Api(self.db)
        self.plan = {}; self.plan_zeit = 0; self.plan_tag = None; self.ersatz = False      # Spiele von heute; ersatz: nur football-data.org
        self.voll = {}; self.live_zeit = 0; self.geprueft = {}; self.nachschau = {}; self.verletzt = {}
        self.gewonnen_seit = {}; self.letzter_lauf = 0; self.status = "startet"; self.vorher_geprueft = {}; self.bildstand = {}; self.tafelstand = None; self.lz_check = 0

    # ── Daten ───────────────────────────────────────────────────────
    def tagesplan(self, jetzt):
        """Alle Spiele von heute in bekannten Ligen; morgens und dann alle 6 Stunden frisch."""
        d = uhr.de(jetzt); tag = d.strftime("%Y-%m-%d")
        if self.plan_tag == tag and jetzt - self.plan_zeit < (1800 if self.ersatz else 6 * 3600): return
        if d.hour < 9 or jetzt - self.nachschau.get("plan", 0) < 900: return
        self.nachschau["plan"] = jetzt
        try: neu = {s.id: s for s in self.api.tag(tag) if not any(a in (s.liga + " " + s.runde).lower() for a in AUSSCHLUSS)}; ersatz = False
        except fussball.DatenFehler as e: print(f"[Plan] {e} -> nur Scheine über football-data.org"); neu = self.ersatzplan(tag); ersatz = True
        if ersatz != self.ersatz: self.ersatz = ersatz; self.vorher_geprueft = {}
        if self.plan_tag != tag: self.voll = {}; self.geprueft = {}; self.vorher_geprueft = {}
        self.plan, self.plan_tag, self.plan_zeit = neu, tag, jetzt
        print(f"[Plan] {len(neu)} Spiele heute, noch {self.api.rest} Abfragen frei")

    def ersatzplan(self, tag):
        """Spiele von heute aus dem Saisonplan der großen Ligen; eigene Nummern mit 'fd:' davor."""
        aus = {}
        for k, l in list(self.w.plan.items()):
            for s in l:
                if uhr.de(s.start).strftime("%Y-%m-%d") == tag: c = copy.deepcopy(s); c.id = "fd:" + s.id; c.liga = fussball.LIGEN[k][0]; aus[c.id] = c
        return aus

    def ergebnisse_fd(self, jetzt):
        """Endstände für Tipps aus dem Ersatzbetrieb."""
        offen = [t for t in self.db.frage("SELECT spiel, start FROM tipps WHERE status='offen' AND spiel LIKE 'fd:%'") if jetzt - t["start"] > 112 * 60]
        if not offen or jetzt - self.nachschau.get("fd", 0) < 1200: return
        self.nachschau["fd"] = jetzt; ids = {t["spiel"] for t in offen}
        for k in {k for k, l in self.w.plan.items() if any("fd:" + s.id in ids for s in l)}:
            for s in fdorg.saison(k)[1]:
                if "fd:" + s.id in ids: s.id = "fd:" + s.id; s.liga = fussball.LIGEN[k][0]; self.plan[s.id] = s

    def frei(self):
        """Abfragen, die noch für neue Tipps da sind; für die Auswertung offener Tipps bleibt immer etwas übrig."""
        offen = self.db.frage("SELECT COUNT(DISTINCT spiel) n FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%' AND spiel NOT LIKE 'fd:%'")[0]["n"]
        return self.api.rest - offen - 3

    def takt(self, jetzt):
        """Sekunden bis zur nächsten Live-Abfrage; None, wenn gerade nichts Passendes läuft."""
        def gewicht(z):
            r = [RANG(s.kuerzel) for s in self.plan.values() if s.phase not in ("ende", "abgesagt") and 12 * 60 <= z - s.start <= 88 * 60]
            return .4 + min(3, sum(r)) if r else 0
        jetzt_g = gewicht(jetzt)
        if not jetzt_g: return None
        summe = sum(gewicht(jetzt + i * 300) * 300 for i in range(0, 12 * 15))
        # Pro Runde rund 3,5 Abfragen: Live-Liste, dazu Statistik und Quote für ein bis zwei Spiele
        runden = max(1, (self.frei() - self.vorher_bedarf(jetzt)) / 3.5)
        return min(1800, max(240, summe / runden / jetzt_g))

    def vorher_bedarf(self, jetzt):
        heute = (self.db.merker("quoten_zahl") or {}).get(uhr.de(jetzt).strftime("%Y-%m-%d"), 0)
        return min(max(0, QUOTEN_TAG - heute), sum(s.start > jetzt + 1200 for s in self.plan.values()))

    def quoten(self, s, jetzt, alter, zaehlt=True):
        """Quoten vor Anpfiff an das Spiel hängen; gemerkt, damit jede Abfrage nur einmal zählt."""
        if s.id.startswith("fd:"): s.quoten = {}; return True
        m = self.db.merker("quoten") or {}; x = m.get(s.id)
        if not x or jetzt - x[0] > alter:
            if zaehlt:
                tag = uhr.de(jetzt).strftime("%Y-%m-%d"); n = (self.db.merker("quoten_zahl") or {}).get(tag, 0)
                if n >= QUOTEN_TAG or self.frei() <= 0: return False
                self.db.merke("quoten_zahl", {tag: n + 1})
            x = [jetzt, self.api.quoten(s.id)]
            m = {k: v for k, v in m.items() if jetzt - v[0] < 36 * 3600}; m[s.id] = x; self.db.merke("quoten", m)
        s.quoten = x[1]; return True

    def ausfaelle(self, jetzt):
        """Verletzte und Gesperrte des Tages (eine Abfrage am Tag)."""
        if self.ersatz: return {}
        tag = uhr.de(jetzt).strftime("%Y-%m-%d")
        if tag not in self.verletzt:
            self.verletzt = {tag: {}}
            try: self.verletzt[tag] = self.api.verletzte(tag)
            except fussball.DatenFehler as e: print(f"[Vorher] {e}")
        return self.verletzt[tag]

    def haengt(self, s, jetzt):
        """Läuft die Spieluhr der wirklichen Zeit weit hinterher? Dann sind die Daten alt."""
        if s.phase == "pause": return False
        return s.minute + (0 if s.phase == "hz1" else 15) < (jetzt - s.start) / 60 - (12 if s.phase == "hz1" else 20)

    def beobachte(self, jetzt):
        """Live-Liste holen und die ein bis zwei interessantesten Spiele genau ansehen."""
        if self.ersatz: return
        t = self.takt(jetzt)
        if t is None or jetzt - self.live_zeit < t or self.frei() < 1: return
        self.live_zeit = jetzt; da = {s.id: s for s in self.api.live()}
        for i, s in da.items():
            if i in self.plan: self.plan[i] = s
        if self.pausiert() or "LIVE" not in N.BEREIT: return
        tipps = self.db.frage("SELECT spiel, zeit FROM tipps WHERE zeit>? AND art NOT IN ('vztore','tagestipp') AND art NOT LIKE 'lz_%'", jetzt - 6 * 3600)
        if sum(jetzt - x["zeit"] < 3600 for x in tipps) >= MAX_STUNDE: return
        def wert(s):
            rot = any(0 <= s.minute * 60 - x <= 15 * 60 for x, _ in s.rote)
            return RANG(s.kuerzel) + (1 if rot else 0) + (.3 if s.summe == 0 and s.minute >= 25 or s.summe >= 3 else 0) + (.2 if abs(s.heim.tore - s.gast.tore) == 1 else 0) - .4 * self.geprueft.get(s.id, (0, 0))[1]
        kand = [s for s in da.values() if s.id in self.plan and s.laeuft and 10 <= s.minute <= 72 and not self.haengt(s, jetzt) and jetzt - self.geprueft.get(s.id, (0, 0))[0] > 900
                and sum(x["spiel"] == s.id for x in tipps) < MAX_SPIEL]
        self.voll = {}
        for s in sorted(kand, key=wert, reverse=True)[:2 if self.frei() > 15 else 1]:
            if self.frei() < 3: break
            self.geprueft[s.id] = (jetzt, self.geprueft.get(s.id, (0, 0))[1] + 1)
            v = self.api.einzel(s.id)
            if not v: continue
            self.plan[s.id] = v
            if not v.hat_stats: continue
            self.quoten(v, jetzt, 36 * 3600, zaehlt=False); self.voll[s.id] = v
        self.live(self.voll, jetzt)

    def ergebnisse(self, jetzt):
        """Endstände für offene Tipps holen: mehrere Tortipps mit einer Abfrage, Ecken/Karten/Halbzeit einzeln."""
        offen = [t for t in self.db.frage("SELECT * FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%' AND spiel NOT LIKE 'fd:%'") if jetzt - t["start"] > 112 * 60]
        offen = [t for t in offen if jetzt - self.nachschau.get(t["spiel"], 0) > (600 if jetzt - t["start"] < 4 * 3600 else 3 * 3600)]
        if not offen or self.api.rest < 1: return
        einfach = {}
        for t in offen:
            if t["markt"] in ("ueber", "unter", "team", "beide", "sieg"): einfach.setdefault(uhr.de(t["start"]).strftime("%Y-%m-%d"), set()).add(t["spiel"])
        einzeln = {t["spiel"] for t in offen}
        for tag, ids in einfach.items():
            if len(ids) < 3: continue
            for i in ids: self.nachschau[i] = jetzt
            for s in self.api.tag(tag):
                if s.id in ids: self.plan[s.id] = s
            einzeln -= ids - {t["spiel"] for t in offen if t["markt"] not in ("ueber", "unter", "team", "beide", "sieg")}
        for i in list(einzeln)[:4]:
            self.nachschau[i] = jetzt; s = self.api.einzel(i)
            if s: self.plan[i] = s

    # ── Senden ──────────────────────────────────────────────────────
    def karte(self, s, t, status=None):
        """Bild zum Tipp; None, wenn das Zeichnen scheitert (die Nachricht kommt dann ohne Bild)."""
        try:
            form = self.w.form(s) if s.phase == "vor" else None
            return bild.spiel(s, fussball.liga_land(s.kuerzel, s.liga).replace("/", " · "), N.kurz(t["text"]), t["chance"], uhr.de(s.start).strftime("%H:%M"), form, status, t.get("quote"))
        except Exception: traceback.print_exc(); return None

    def eintragen(self, embed, png, **w):
        """Erst eintragen, dann senden: so kommt nach einem Absturz nichts doppelt."""
        i = self.db.neu(embed=json.dumps(embed), kanal=R.ARTEN[w["art"]][1], **w)
        if not i: return None
        m = N.sende(R.ARTEN[w["art"]][1], embed, png)
        if not m: self.db.loesche(i); return None
        self.db.setze(i, nachricht=m.get("id")); return i

    def sende(self, s, t, jetzt, infos=()):
        if self.pausiert() or R.ARTEN[t.art][1] not in N.BEREIT: return False
        i = self.eintragen(N.tipp(s, t, infos), self.karte(s, {"text": t.text, "chance": t.chance, "quote": t.quote}), spiel=s.id, art=t.art, markt=t.markt, linie=t.linie, seite=t.seite, text=N.kurz(t.text),
                           chance=t.chance, quote=t.quote, einsatz=N.einsatz(t), zeit=jetzt, paarung=f"{s.heim.name} – {s.gast.name}", liga=s.liga, stand=s.stand, start=s.start)
        if not i: return False
        self.bildstand[i] = (s.stand, s.phase)
        print(f"[Tipp] {R.ARTEN[t.art][0]}: {s.heim.name} - {s.gast.name} | {t.text} | {t.chance:.0%}")
        return True

    def tagesanfang(self, jetzt):
        d = uhr.de(jetzt); return jetzt - d.hour * 3600 - d.minute * 60 - d.second

    def live(self, alle, jetzt):
        heute = self.tagesanfang(jetzt)
        tipps = self.db.frage("SELECT spiel, art, zeit FROM tipps WHERE zeit>? AND art NOT IN ('vztore','tagestipp') AND art NOT LIKE 'lz_%'", min(heute, jetzt - 6 * 3600))
        stunde = sum(jetzt - t["zeit"] < 3600 for t in tipps); wahl = []
        for s in alle.values():
            if not s.laeuft or any(a in (s.liga + " " + s.runde).lower() for a in AUSSCHLUSS) or self.haengt(s, jetzt): continue
            meine = [t for t in tipps if t["spiel"] == s.id]
            if len(meine) >= MAX_SPIEL or any(jetzt - t["zeit"] < SPERRE_NACH_TIPP for t in meine): continue
            for t in R.live(s, self.w.erwartung(s), self.w.erw_ecken_karten(s)):
                if not R.preis_ok(t) or any(x["art"] == t.art for x in meine): continue
                if sum(x["art"] == t.art and x["zeit"] >= heute for x in tipps) >= MAX_ART_TAG: continue
                # selten + bekannte Liga + gute Quote zuerst
                wert = t.chance + (.15 if s.kuerzel in TOP else 0) \
                    + (.15 if t.art in ("rotkarte", "comeback", "druck", "torflut", "torwart") else 0) + (.1 if t.quote and t.quote * t.chance > 1 else 0)
                wahl.append((wert, s, t))
        gesendet = set(); lq = {}
        for _, s, t in sorted(wahl, key=lambda x: -x[0]):
            if stunde >= MAX_STUNDE or len(gesendet) >= 2: break
            if s.id in gesendet or sum(x["art"] == t.art and x["zeit"] >= heute for x in tipps) >= MAX_ART_TAG: continue
            if s.id not in lq:
                if self.api.rest < 1: break
                lq[s.id] = self.api.live_quoten(s.id, s.stand)
            t = R.mit_live_quote(t, lq[s.id])          # ohne echte, brauchbare Quote kein Live-Tipp
            if t and self.sende(s, t, jetzt):
                gesendet.add(s.id); stunde += 1; tipps.append({"spiel": s.id, "art": t.art, "zeit": jetzt})

    def hintergrund(self, s, jetzt):
        """Zusatzzeilen vor dem Spiel, wichtigste zuerst (die Nachricht zeigt nur die erste)."""
        weg = self.ausfaelle(jetzt).get(s.id, {})
        aus = [f"⚠️ {x}" for x in self.w.torjaeger_fehlt(s, weg)]
        n = [f"{t.name} {len(weg[t.id])}" for t in (s.heim, s.gast) if weg.get(t.id)]
        if n: aus.append("🏥 Ausfälle: " + ", ".join(n))
        return aus[:4]

    def vorher(self, alle, jetzt):
        """Rund eine Stunde vor Anpfiff, wichtigste Ligen zuerst."""
        if self.pausiert() or "SCHEINE" not in N.BEREIT: return
        heute = self.db.frage("SELECT zeit, start FROM tipps WHERE art='vztore' AND zeit>=?", self.tagesanfang(jetzt))
        if len(heute) >= VORHER_TAG or any(jetzt - t["zeit"] < 600 for t in heute): return
        for s in sorted(alle.values(), key=lambda s: -RANG(s.kuerzel)):
            if s.phase != "vor" or not 5 * 60 < s.start - jetzt < 65 * 60 or s.id in self.vorher_geprueft: continue
            if sum(abs(t["start"] - s.start) < 1800 for t in heute) >= 2: continue      # höchstens 2 zur selben Anstoßzeit
            z = self.w.zuordnen(s)      # dasselbe Spiel kann unter zwei Nummern laufen
            if self.db.frage("SELECT id FROM tipps WHERE spiel IN (?,?) AND art IN ('vztore','tagestipp')", s.id, "fd:" + z.id if z else s.id): continue
            if not self.quoten(s, jetzt, 3 * 3600): return
            self.vorher_geprueft[s.id] = jetzt
            w = [t for t in R.vorher(s, self.w.erwartung(s)) if t.chance >= .61 and R.preis_ok(t)]
            if not s.quoten: w = R.ohne_quote(w)
            if w and self.sende(s, w[0], jetzt, self.hintergrund(s, jetzt)): return

    def tagestipp(self, alle, jetzt):
        d = uhr.de(jetzt); tag = d.strftime("%Y-%m-%d")
        if not 10 <= d.hour < 13 or self.db.merker("tagestipp") == tag or self.pausiert() or "SCHEINE" not in N.BEREIT or self.plan_tag != tag: return
        wahl = []; kand = [s for s in alle.values() if s.phase == "vor" and s.start - jetzt > 3600]
        for s in sorted(kand, key=lambda s: (-RANG(s.kuerzel), s.start))[:6]:
            if self.ersatz: wahl += [(t.chance, s, t) for t in R.ohne_quote(R.vorher(s, self.w.erwartung(s)))]; continue
            if not self.quoten(s, jetzt, 3 * 3600) or not self.w.markt(s): continue
            for t in R.vorher(s, self.w.erwartung(s)):
                if t.quote and t.quote >= 1.40 and R.preis_ok(t): wahl.append((t.chance * t.quote + .3 * t.chance, s, t))
        if not wahl: self.db.merke("tagestipp", tag); print("[Tagestipp] heute kein passendes Spiel"); return
        _, s, t = max(wahl, key=lambda x: x[0]); t.art = "tagestipp"
        if self.sende(s, t, jetzt, self.hintergrund(s, jetzt)): self.db.merke("tagestipp", tag)

    # ── Auswertung ──────────────────────────────────────────────────
    def werte_aus(self, alle, jetzt):
        for t in self.db.frage("SELECT * FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%'"):
            s = alle.get(t["spiel"])
            # Ecken, Karten und Halbzeit-Tore nur mit vollständigen Daten abrechnen
            if s and s.phase == "ende" and not s.voll and t["markt"] not in ("ueber", "unter", "team", "beide", "sieg"): s = None
            r = R.auswerten(t["markt"], t["linie"], t["seite"], s) if s else None
            if s is None or r is None:
                self.gewonnen_seit.pop(t["id"], None)
                if s: self.frisch(s, t)
                if jetzt - t["start"] > 36 * 3600: r = "storno"
                else: continue
            # Während das Spiel läuft 4 Minuten warten: Ein Tor kann noch zurückgenommen werden
            if s and s.phase not in ("ende", "abgesagt") and r != "storno":
                z = s.geholt or jetzt          # zählt nur, wenn eine spätere Abfrage den Stand bestätigt
                ab, wert = self.gewonnen_seit.setdefault(t["id"], (z, r))
                if wert != r: self.gewonnen_seit[t["id"]] = (z, r); continue
                if z - ab < 230: continue
            status = {True: "gewonnen", False: "verloren"}.get(r, "storno")
            if s:
                h, a, _ = R.tore_90(s); erg = f"{'Endstand' if s.phase == 'ende' else 'Stand'} {h}:{a}"
                if t["markt"].startswith("ecken"): erg += f", {s.ecken} Ecken"
                if t["markt"].startswith("karten"): erg += f", {s.karten} Karten"
                if t["markt"] == "hz1": erg = f"Halbzeit-Tore: {sum(1 for x, _ in s.tore if x <= 2700)}"
                if s.phase == "abgesagt": erg = "Spiel abgesagt oder abgebrochen"
            else: erg = "kein Ergebnis verfügbar"
            self.db.setze(t["id"], status=status, fertig=jetzt, ergebnis=erg); self.gewonnen_seit.pop(t["id"], None)
            self.bildstand.pop(t["id"], None)
            N.aendere(t["kanal"], t["nachricht"], N.fertig(json.loads(t["embed"]), status, f"{s.heim.name} {h}:{a} {s.gast.name}" if s and s.phase != "abgesagt" else ""), self.karte(s, t, status) if s else None)
            print(f"[Auswertung] {status}: {t['paarung']} | {t['text']} | {erg}")

    def stil(self, jetzt):
        """Offene Tipps nach einem Update einmal auf den neuen Stil bringen."""
        if self.nachschau.get("stil") or not self.plan: return
        self.nachschau["stil"] = jetzt
        for t in self.db.frage("SELECT * FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%'"):
            alt = json.loads(t["embed"]); neu = N.glatt(alt); s = self.plan.get(t["spiel"])
            if neu == alt or not s: continue
            if N.aendere(t["kanal"], t["nachricht"], neu, self.karte(s, t)): self.db.setze(t["id"], embed=json.dumps(neu)); print(f"[Stil] erneuert: {t['paarung']}")

    def frisch(self, s, t):
        """Spielstand im Bild nachziehen, sobald sich etwas ändert (Tor, Anpfiff, Halbzeit)."""
        neu = (s.stand, s.phase); alt = self.bildstand.get(t["id"])
        self.bildstand[t["id"]] = neu
        if alt and alt != neu and s.phase != "abgesagt":
            png = self.karte(s, t)
            if png: N.aendere(t["kanal"], t["nachricht"], json.loads(t["embed"]), png)

    # ── Langzeitwetten ──────────────────────────────────────────────
    def lz_auswahl(self, k, x):
        """Mögliche Langzeittipps einer Liga: [(Art, ID, Text, Chance, Rangliste)]"""
        liga = fussball.LIGEN[k][0]; nm = x["namen"]; aus = []
        def liste(p): return [(nm[t], f"Platz {x['platz'][t]} · {x['punkte'][t]} Pkt", x["logos"][t], p[t]) for t in sorted(p, key=lambda t: -p[t])[:5]]
        for art, p, text in (("lz_meister", x["meister"], "{} wird Meister"), ("lz_top", x["top"], "{} landet in den Top " + str(x["oben"])), ("lz_abstieg", x["abstieg"], "{} steigt direkt ab")):
            t = max(p, key=p.get); l = liste(p)
            if art != "lz_meister":      # nicht das Offensichtlichste, sondern den stärksten noch spannenden Tipp
                m = [u for u in p if p[u] <= .80]; t = max(m, key=p.get) if m else t
                if nm[t] not in [z[0] for z in l]: l = l[:4] + [(nm[t], f"Platz {x['platz'][t]} · {x['punkte'][t]} Pkt", x["logos"][t], p[t])]
            aus.append((art, t, text.format(nm[t]), p[t], l, [z[0] for z in l].index(nm[t])))
        p, s = x["torjaeger"], x["schuetzen"]
        if p:
            o = sorted(p, key=lambda i: -p[i])[:5]
            aus.append(("lz_torjaeger", o[0], f"{s[o[0]][1]} wird Torschützenkönig", p[o[0]], [(s[i][1], f"{s[i][3]} Tore", x["logos"].get(s[i][2], ""), p[i]) for i in o], 0))
        return aus

    @staticmethod
    def lz_bild(t, status):
        """Das Bild vom Tipp noch einmal, jetzt mit Ergebnis."""
        try: return bild.rangliste(*json.loads(t["daten"])["bild"], status)
        except Exception: return None

    def langzeit(self, jetzt):
        """Mittwochs zwei neue Langzeittipps; einmal täglich prüfen, ob eine Saison zu Ende ist."""
        d = uhr.de(jetzt); woche = "%d-%02d" % d.isocalendar()[:2]
        if not self.pausiert() and "LANGZEIT" in N.BEREIT and d.weekday() == 2 and 12 <= d.hour < 20 and self.db.merker("lz_woche") != woche and jetzt - self.lz_check > 3600:
            self.lz_check = jetzt; wahl = []
            for k in L.LIGEN:
                try: x = L.rechne(self.w, k)
                except fussball.DatenFehler as e: print(f"[Langzeit] {e}"); continue
                if not x or x["fertig"] or "meister" not in x or not .25 <= x["anteil"] <= .92: continue
                for a in self.lz_auswahl(k, x):
                    if .50 <= a[3] <= .80 and not self.db.frage("SELECT id FROM tipps WHERE spiel=? AND art=?", f"lz:{k}:{x['saison']}", a[0]): wahl.append((a[3] + (.15 if k in ("ger.1", "eng.1", "esp.1", "ita.1") else 0), k, x, a))
            n, arten, ligen = 0, set(), set()
            for _, k, x, (art, wer, text, p, l, h) in sorted(wahl, key=lambda w: -w[0]):
                if n >= 2 or art in arten or k in ligen: continue
                t = R.Tipp(art, art, 0, wer, text, p); titel = {"lz_meister": "Wer wird Meister?", "lz_top": f"Top {x['oben']}", "lz_abstieg": "Direkter Abstieg", "lz_torjaeger": "Torschützenkönig"}[art]
                unter = f"{fussball.liga_land(k).split('/')[-1]} · {x['anteil']:.0%} der Saison gespielt"
                try: png = bild.rangliste(f"{fussball.LIGEN[k][0]}: {titel}", unter, l, h)
                except Exception: traceback.print_exc(); png = None
                if self.eintragen(N.langzeit(text, t, fussball.liga_land(k), "bis Saisonende"), png, spiel=f"lz:{k}:{x['saison']}", art=art, markt=art, linie=0, seite=wer, text=text, chance=p, quote=None, einsatz=N.einsatz(t),
                                  zeit=jetzt, paarung=fussball.LIGEN[k][0], liga=fussball.LIGEN[k][0], stand="", start=jetzt, daten=json.dumps({"titel": titel, "bild": [f"{fussball.LIGEN[k][0]}: {titel}", unter, l, h]})):
                    n += 1; arten.add(art); ligen.add(k); print(f"[Langzeit] {text} | {p:.0%}")
            if n or not wahl: self.db.merke("lz_woche", woche)
        if d.hour >= 11 and self.db.merker("lz_tag") != d.strftime("%Y-%m-%d"):
            offen = self.db.frage("SELECT * FROM tipps WHERE status='offen' AND art LIKE 'lz_%'")
            for k in {t["spiel"].split(":")[1] for t in offen}:
                try: x = L.rechne(self.w, k, 50)
                except fussball.DatenFehler as e: print(f"[Langzeit] {e}"); continue
                for t in offen:
                    _, liga, saison = t["spiel"].split(":")
                    if liga != k or not x: continue
                    if x.get("saison") and str(x["saison"]) != saison: status = "storno"
                    elif not x["fertig"]: continue
                    else: status = "gewonnen" if x[{"lz_meister": "meister", "lz_top": "top", "lz_abstieg": "abstieg", "lz_torjaeger": "torjaeger"}[t["art"]]].get(t["seite"], 0) > 0 else "verloren"
                    self.db.setze(t["id"], status=status, fertig=jetzt, ergebnis="Saison beendet")
                    N.aendere(t["kanal"], t["nachricht"], N.fertig(json.loads(t["embed"]), status), self.lz_bild(t, status))
            self.db.merke("lz_tag", d.strftime("%Y-%m-%d"))

    # ── Live-Statistik ──────────────────────────────────────────────
    def tafel(self, jetzt):
        """Eine einzige Nachricht im Kanal Trefferquote, die sich nach jedem Tipp und jeder Auswertung erneuert."""
        if "QUOTE" not in N.BEREIT: return
        embed, daten, stand = statistik.baue(self.db, jetzt)
        if stand == self.tafelstand: return
        try: png = bild.tafel(*daten)
        except Exception: traceback.print_exc(); png = None
        i = self.db.merker("tafel"); r = N.aendere("QUOTE", i, embed, png) if i else False
        if r is False:
            m = N.sende("QUOTE", embed, png); r = bool(m)
            if m: self.db.merke("tafel", m.get("id"))
        if r: self.tafelstand = stand

    # ── Schleife ────────────────────────────────────────────────────
    def runde(self, jetzt=None):
        jetzt = jetzt or time.time(); self.status = ""
        for f in (self.tagesplan, self.ergebnisse, self.ergebnisse_fd, self.stil, self.beobachte, lambda j: self.werte_aus(self.plan, j), lambda j: self.vorher(self.plan, j), lambda j: self.tagestipp(self.plan, j), self.langzeit, self.tafel):
            try: f(jetzt)
            except fussball.DatenFehler as e: self.status = f"Fehler: {e}"; print(f"[Live-Bot] {e}")
            except Exception: traceback.print_exc()      # ein Fehler in einem Teil stoppt die anderen nicht
        n = sum(12 * 60 < jetzt - s.start < 110 * 60 and s.phase not in ("ende", "abgesagt") for s in self.plan.values())
        self.status = self.status or f"{len(self.plan)} Spiele heute, {n} laufen, " + ("Ersatzbetrieb ohne Live" if self.ersatz else f"{self.api.rest} Abfragen frei")
        return n

    def laufe(self):
        try:      # öffentliche Adresse ohne Schlüssel: kommt dieser Server bei der neuen Quelle durch?
            import requests
            r = requests.get("https://sports.bzzoiro.com/api/v2/coverage/", timeout=15); print(f"[BSD] Testabruf: HTTP {r.status_code}, {len(r.content)} Bytes, JSON: {'ja' if r.text[:1] == '{' else 'nein'}")
        except Exception as e: print(f"[BSD] Testabruf: {type(e).__name__}")
        print("[Live-Bot] startet"); offen = N.starte(); geprueft = time.time()
        while True:
            try:
                if not offen and time.time() - geprueft > 280: offen = N.starte(); geprueft = time.time()   # wartet auf Kanal-Freigabe
                alt = time.time() - self.w.stand
                if alt > 86400 or (alt > 3600 and not self.w.plan) or (alt > 7200 and uhr.de(time.time()).hour == 6): self.w.lade()
                self.runde(); self.letzter_lauf = time.time()
                if int(time.time() // 600) != getattr(self, "_log", 0): self._log = int(time.time() // 600); print(f"[Live-Bot] {self.status}")
            except Exception: traceback.print_exc()
            time.sleep(TAKT)


def starte(**k):
    m = Motor(**k); threading.Thread(target=m.laufe, daemon=True, name="Live-Bot").start(); return m

"""Hauptschleife: Spiele beobachten, Tipps senden, Ergebnisse eintragen.

Jede Minute eine Live-Liste, dazu Statistiken der interessantesten Spiele. Quoten werden kurz vor
Anpfiff geholt. Fällt die Hauptquelle aus, laufen Scheine und Langzeit über football-data.org weiter.
"""
import copy, json, math, os, threading, time, traceback
from . import bild, fdorg, fussball, langzeit as L, nachricht as N, regeln as R, statistik, uhr, value as V
from .bsd import Bsd
from .lernen import Lernen
from .speicher import Speicher
from .wissen import Wissen

TAKT = 60
MAX_STUNDE = int(os.environ.get("LIVE_MAX_PRO_STUNDE", 3))
MAX_KURZ = 6                        # ... und so viele, wenn heute nur kurz gespielt wird
ZIEL_TAG = 12                       # so viele Live-Tipps soll ein Tag ungefähr bringen
MAX_ART_TAG = int(os.environ.get("LIVE_MAX_PRO_ART", 5))
MAX_SPIEL = 1                       # ein Live-Tipp pro Spiel
ABSTAND = 5 * 60                    # so lange Pause zwischen zwei Live-Tipps
MAX_HIGH = 2                        # Highbets am Tag
MIN_LIVE = .70                      # nur Live-Tipps ab dieser Chance
VORHER_TAG = int(os.environ.get("VORHER_MAX_PRO_TAG", 6))
VORAB_ZIEL = 4                      # so viele Tipps vorab, auch ohne Value: dann nur zu fast fairen Quoten
FAST_FAIR = .985
OHNE_VERGLEICH = 2                  # davon höchstens so viele ohne Quotenvergleich (im Rückblick rund 7 % Minus)
LIVE_AB = .97                       # echte Live-Quote mal Chance mindestens so hoch
TOP = {"ger.1", "eng.1", "esp.1", "ita.1", "fra.1", "uefa.champions", "ger.dfb_pokal"}
GUT = {"uefa.europa", "uefa.europa.conf", "ger.2", "ned.1", "por.1", "tur.1", "eng.2"}
RANG = lambda k: 1.0 if k in TOP else .5 if k in GUT else .2
SPAR = 1000                        # ab so wenig Restabfragen wird seltener geschaut
AUSSCHLUSS = ("friendly", "u17", "u18", "u19", "u20", "u21", "u23", "women's friendly")


class Motor:
    def __init__(self, speicher=None, wissen=None, pausiert=lambda: False, api=None):
        self.pausiert = pausiert
        self.db = speicher or Speicher(); self.w = wissen or Wissen(); self.api = api or Bsd(); self.lern = Lernen(self.db); self.val = V.Value(self.db); self.abgelehnt = {}
        self.plan = {}; self.plan_zeit = 0; self.plan_tag = None; self.ersatz = False      # Spiele von heute; ersatz: nur football-data.org
        self.voll = {}; self.live_zeit = 0; self.geprueft = {}; self.nachschau = {}; self.gezaehlt = {}
        self.gewonnen_seit = {}; self.letzter_lauf = 0; self.status = "startet"; self.vorher_geprueft = {}; self.bildstand = {}; self.tafelstand = None; self.lz_check = 0

    # ── Daten ───────────────────────────────────────────────────────
    def tagesplan(self, jetzt):
        """Alle Spiele von heute in bekannten Ligen, alle 30 Minuten frisch."""
        d = uhr.de(jetzt); tag = d.strftime("%Y-%m-%d")
        if self.plan_tag == tag and jetzt - self.plan_zeit < (600 if self.ersatz else 1800): return
        if d.hour < 9 or jetzt - self.nachschau.get("plan", 0) < 600: return
        self.nachschau["plan"] = jetzt
        try: neu = {s.id: s for s in self.api.tag(tag) if not any(a in (s.liga + " " + s.runde).lower() for a in AUSSCHLUSS)}; ersatz = False
        except fussball.DatenFehler as e: print(f"[Plan] {e} -> nur Scheine über football-data.org"); neu = self.ersatzplan(tag); ersatz = True
        if ersatz != self.ersatz: self.ersatz = ersatz; self.vorher_geprueft = {}
        if self.plan_tag != tag: self.voll = {}; self.geprueft = {}; self.vorher_geprueft = {}
        self.plan, self.plan_tag, self.plan_zeit = neu, tag, jetzt
        print(f"[Plan] {len(neu)} Spiele heute" + ("" if ersatz else f", noch {self.api.rest} Abfragen frei"))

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

    def quoten(self, s, jetzt, alter):
        """Quoten an das Spiel hängen. Nach Anpfiff nur noch die vorher gemerkten."""
        if s.id.startswith("fd:"): s.quoten = {}; return
        m = self.db.merker("quoten") or {}; x = m.get(s.id)
        if s.start > jetzt + 30 and (not x or jetzt - x[0] > alter):
            try: x = [jetzt, self.api.quoten(s.id)]
            except fussball.DatenFehler as e: print(f"[Quoten] {e}"); x = x or [0, {}]
            else: m = {k: v for k, v in m.items() if jetzt - v[0] < 36 * 3600}; m[s.id] = x; self.db.merke("quoten", m)
        s.quoten = x[1] if x else {}

    def vorquoten(self, jetzt):
        """In der letzten Stunde vor Anpfiff die Quoten jedes Spiels sichern: Grundlage für die Live-Rechnung."""
        if self.ersatz: return
        m = self.db.merker("quoten") or {}
        for s in sorted((s for s in self.plan.values() if s.phase == "vor" and 60 < s.start - jetzt < 65 * 60 and m.get(s.id, [0])[0] < s.start - 70 * 60), key=lambda s: s.start)[:12]: self.quoten(s, jetzt, 0)

    def haengt(self, s, jetzt):
        """Läuft die Spieluhr der wirklichen Zeit weit hinterher oder kam lange nichts Neues? Dann sind die Daten alt."""
        if s.alter > 240: return True
        if s.phase == "pause": return False
        return s.minute + (0 if s.phase == "hz1" else 15) < (jetzt - s.start) / 60 - (12 if s.phase == "hz1" else 20)

    def pro_stunde(self, jetzt):
        """Wenig Spielzeit am Tag? Dann mehr Live-Tipps pro Stunde, damit trotzdem genug zusammenkommt."""
        zeit = {z for s in self.plan.values() if s.phase not in ("ende", "abgesagt") for z in range(int(max(jetzt, s.start + 600) // 600), int((s.start + 93 * 60) // 600))}
        da = self.db.frage("SELECT COUNT(*) n FROM tipps WHERE zeit>=? AND " + R.NUR_LIVE, self.tagesanfang(jetzt))[0]["n"]
        return max(MAX_STUNDE, min(MAX_KURZ, math.ceil((ZIEL_TAG - da) / max(1, len(zeit) / 6)))) if zeit else MAX_STUNDE

    def beobachte(self, jetzt):
        """Live-Liste holen und bis zu zehn der interessantesten Spiele genau ansehen."""
        if self.ersatz or not any(-300 < jetzt - s.start < 170 * 60 and s.phase not in ("ende", "abgesagt") for s in self.plan.values()): return
        spar = self.api.rest < SPAR
        if jetzt - self.live_zeit < (240 if spar else 50): return
        self.live_zeit = jetzt; da = {s.id: s for s in self.api.live() if s.id in self.plan}
        for i, s in da.items():      # fertige Spiele mit Statistik nicht durch die knappe Liste ersetzen
            alt = self.plan[i]
            if not (s.phase == alt.phase == "ende" and alt.voll and s.stand == alt.stand): self.plan[i] = s
        self.nachzaehlen(jetzt)
        if self.pausiert() or "LIVE" not in N.BEREIT: return
        tipps = self.db.frage("SELECT spiel, zeit FROM tipps WHERE zeit>? AND " + R.NUR_LIVE, jetzt - 6 * 3600)
        # Gerade kein Platz für einen Tipp? Dann mit übrigen Abfragen trotzdem zuschauen und lernen
        zu = sum(jetzt - x["zeit"] < 3600 for x in tipps) >= self.pro_stunde(jetzt) or any(jetzt - x["zeit"] < ABSTAND for x in tipps)
        if zu and self.api.rest < 3000: return
        def wert(s): return RANG(s.kuerzel) + min(1, (jetzt - self.geprueft.get(s.id, 0)) / 900) + (.3 if s.summe == 0 and s.minute >= 25 or s.summe >= 3 else 0) + (.2 if abs(s.heim.tore - s.gast.tore) == 1 else 0)
        kand = [s for s in da.values() if s.laeuft and 10 <= s.minute <= 78 and not self.haengt(s, jetzt) and jetzt - self.geprueft.get(s.id, 0) > (600 if zu else 170) and (zu or sum(x["spiel"] == s.id for x in tipps) < MAX_SPIEL)]
        self.voll = {}
        for s in sorted(kand, key=wert, reverse=True)[:4 if zu else 3 if spar else 10]:
            self.geprueft[s.id] = jetzt; self.api.statistik(s)
            if s.hat_stats: self.quoten(s, jetzt, 0); self.voll[s.id] = s
        self.live(self.voll, jetzt)

    def nachzaehlen(self, jetzt):
        """Spiele mit offenen Ecken- oder Karten-Tipps: Statistik alle zwei Minuten und direkt nach Abpfiff holen."""
        for i in {t["spiel"] for t in self.db.frage("SELECT spiel FROM tipps WHERE status='offen' AND (markt LIKE 'ecken%' OR markt LIKE 'karten%')")}:
            s = self.plan.get(i)
            if not s or s.voll or s.phase in ("vor", "abgesagt") or (s.phase != "ende" and jetzt - self.gezaehlt.get(i, 0) < 110): continue
            self.gezaehlt[i] = jetzt
            try: self.api.statistik(s)
            except fussball.DatenFehler as e: print(f"[Auswertung] {e}")

    def ergebnisse(self, jetzt):
        """Endstände für offene Tipps holen, die nicht schon über die Live-Liste kamen (Ecken und Karten immer einzeln)."""
        offen = {t["spiel"] for t in self.db.frage("SELECT * FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%' AND spiel NOT LIKE 'fd:%'")
                 if jetzt - t["start"] > 105 * 60 and jetzt - self.nachschau.get(t["spiel"], 0) > (300 if jetzt - t["start"] < 4 * 3600 else 3600)}
        for i in list(offen)[:8]:
            s = self.plan.get(i)
            if s and s.laeuft and jetzt - s.geholt < 300: continue
            self.nachschau[i] = jetzt; s = self.api.einzel(i)
            if s: self.plan[i] = s

    # ── Senden ──────────────────────────────────────────────────────
    def karte(self, s, t, status=None):
        """Bild zum Tipp; None, wenn das Zeichnen scheitert (die Nachricht kommt dann ohne Bild)."""
        try:
            form = self.w.form(s) if s.phase == "vor" else None
            return bild.spiel(s, fussball.liga_land(s.kuerzel, s.liga).replace("/", " · "), N.kurz(t["text"]), t["chance"], uhr.de(s.start).strftime("%H:%M"), form, status, t.get("quote"), t["einsatz"] if R.ist_high(t["einsatz"], t["art"]) else 0)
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
        i = self.eintragen(N.tipp(s, t, infos), self.karte(s, {"text": t.text, "chance": t.chance, "quote": t.quote, "art": t.art, "einsatz": N.einsatz(t)}), spiel=s.id, art=t.art, markt=t.markt, linie=t.linie, seite=t.seite, text=N.kurz(t.text),
                           chance=t.chance, quote=t.quote, einsatz=N.einsatz(t), zeit=jetzt, paarung=f"{s.heim.name} – {s.gast.name}", liga=s.liga, stand=s.stand, start=s.start)
        if not i: return False
        self.bildstand[i] = (s.stand, s.phase)
        print(f"[Tipp] {R.ARTEN[t.art][0]}: {s.heim.name} - {s.gast.name} | {t.text} | {t.chance:.0%}")
        return True

    def tagesanfang(self, jetzt):
        d = uhr.de(jetzt); return jetzt - d.hour * 3600 - d.minute * 60 - d.second

    def live(self, alle, jetzt):
        heute = self.tagesanfang(jetzt); moeglich = {}
        for s in alle.values():
            if not s.laeuft or any(a in (s.liga + " " + s.runde).lower() for a in AUSSCHLUSS) or self.haengt(s, jetzt): continue
            moeglich[s.id] = R.live(s, self.w.erwartung(s), self.w.erw_ecken_karten(s))
            for t in moeglich[s.id]: self.lern.merke(s, t, jetzt); self.lern.korrigiere(t, jetzt)
        tipps = self.db.frage("SELECT spiel, art, zeit, einsatz FROM tipps WHERE zeit>? AND " + R.NUR_LIVE, min(heute, jetzt - 6 * 3600))
        if sum(jetzt - t["zeit"] < 3600 for t in tipps) >= self.pro_stunde(jetzt) or any(jetzt - t["zeit"] < ABSTAND for t in tipps): return
        wahl = []; high = sum(R.ist_high(t["einsatz"], t["art"]) and t["zeit"] >= heute for t in tipps)
        for s in (alle[i] for i in moeglich):
            meine = [t for t in tipps if t["spiel"] == s.id]
            if len(meine) >= MAX_SPIEL: continue
            for t in moeglich[s.id]:
                if jetzt - self.abgelehnt.get((s.id, t.art), 0) < 480 or t.chance < MIN_LIVE or not R.preis_ok(t) or any(x["art"] == t.art for x in meine): continue
                if sum(x["art"] == t.art and x["zeit"] >= heute for x in tipps) >= MAX_ART_TAG: continue
                # selten + bekannte Liga + gute Quote zuerst
                wert = t.chance + (.15 if s.kuerzel in TOP else 0) \
                    + (.15 if t.art in ("rotkarte", "comeback", "druck", "torflut", "torwart") else 0) + (.1 if t.quote and t.quote * t.chance > 1 else 0)
                if R.ist_high(R.einsatz(t), t.art):      # Highbet: selten, nur mit Vorab-Quoten als Grundlage, dann aber zuerst
                    if high >= MAX_HIGH or not s.quoten or s.minute > 70: continue
                    wert += 1
                wahl.append((wert, s, t))
        for n, (_, s, t) in enumerate(sorted(wahl, key=lambda x: -x[0])):      # nur der beste Tipp der Runde
            if n < 2:      # echte Live-Quote ansehen: zu klein heißt kein Tipp
                try: t.quote = self.val.live_quote(s, t, jetzt)
                except fussball.DatenFehler as e: print(f"[Value] {e}")
                if not R.preis_ok(t, LIVE_AB): self.abgelehnt[s.id, t.art] = jetzt; print(f"[Value] kein Tipp, Quote {t.quote} zu klein für {t.chance:.0%}: {s.heim.name} - {s.gast.name}, {t.text}"); continue
            if self.sende(s, t, jetzt): return

    def hintergrund(self, s, jetzt):
        """Zusatzzeilen vor dem Spiel, wichtigste zuerst (die Nachricht zeigt nur die erste)."""
        try: weg = {} if s.id.startswith("fd:") else self.api.ausfaelle(s)
        except fussball.DatenFehler as e: print(f"[Vorher] {e}"); weg = {}
        aus = [f"⚠️ {x}" for x in self.w.torjaeger_fehlt(s, weg)]
        n = [f"{t.name} {len(weg[t.id])}" for t in (s.heim, s.gast) if weg.get(t.id)]
        if n: aus.append("🏥 Ausfälle: " + ", ".join(n))
        return aus[:4]

    def vorher(self, alle, jetzt):
        """Rund eine Stunde vor Anpfiff, wichtigste Ligen zuerst."""
        if self.pausiert() or "SCHEINE" not in N.BEREIT: return
        heute = self.db.frage("SELECT zeit, start, art FROM tipps WHERE art IN ('vztore','value') AND zeit>=?", self.tagesanfang(jetzt))
        if len(heute) >= VORHER_TAG or sum(t["art"] == "vztore" for t in heute) >= OHNE_VERGLEICH or any(jetzt - t["zeit"] < 600 for t in heute): return
        for s in sorted(alle.values(), key=lambda s: -RANG(s.kuerzel)):
            if s.phase != "vor" or not 5 * 60 < s.start - jetzt < 65 * 60 or s.id in self.vorher_geprueft: continue
            if sum(abs(t["start"] - s.start) < 1800 for t in heute) >= 2: continue      # höchstens 2 zur selben Anstoßzeit
            if self.schon_vorab(s) or self.val.liga(s.kuerzel, jetzt, 6 * 3600, neu=False): continue      # im Vergleich war dort keine Value
            self.quoten(s, jetzt, 1800)
            self.vorher_geprueft[s.id] = jetzt
            w = R.vorher(s, self.w.erwartung(s))
            for t in w[:1]: self.lern.merke(s, t, jetzt)
            w = [t for t in (self.lern.korrigiere(t, jetzt) for t in w) if t.chance >= .61 and R.preis_ok(t)]
            if not s.quoten: w = R.ohne_quote(w)
            if w and self.sende(s, w[0], jetzt, self.hintergrund(s, jetzt)): return

    def schon_vorab(self, s):
        z = self.w.zuordnen(s)      # dasselbe Spiel kann unter zwei Nummern laufen
        return bool(self.db.frage("SELECT id FROM tipps WHERE spiel IN (?,?) AND art IN ('vztore','value','tagestipp')", s.id, "fd:" + z.id if z else s.id))

    def value(self, alle, jetzt):
        """Quoten der Anbieter vergleichen und den besten Value-Tipp posten. Je Runde höchstens eine Liga abfragen."""
        d = uhr.de(jetzt)
        if self.pausiert() or self.ersatz or "SCHEINE" not in N.BEREIT or not 10 <= d.hour < 23 or not self.val.an(): return
        if d.hour < 13 and self.db.merker("tagestipp") != d.strftime("%Y-%m-%d"): return      # erst der Tipp des Tages
        heute = self.db.frage("SELECT zeit, start FROM tipps WHERE art IN ('vztore','value') AND zeit>=?", self.tagesanfang(jetzt))
        if len(heute) >= VORHER_TAG or any(jetzt - t["zeit"] < 600 for t in heute): return
        bald = [s for s in alle.values() if s.phase == "vor" and 10 * 60 < s.start - jetzt < 3 * 3600 and s.kuerzel in V.LIGA and not self.schon_vorab(s)]
        ligen = {}
        for s in bald: ligen.setdefault(s.kuerzel, []).append(s)
        wahl = []; frei = True
        for k in sorted(ligen, key=lambda k: (-RANG(k), -len(ligen[k]))):
            l = self.val.liga(k, jetzt, neu=False)
            if l is None and frei and jetzt - self.val.lager.get(k, (0,))[0] > (2400 if self.val.ausgabe(jetzt) > 20 else 7200):
                l = self.val.liga(k, jetzt); frei = l is None
                if l: print(f"[Value] {k}: " + (", ".join(self.val.bericht(s, l) for s in ligen[k])))      # die Prüfung selbst kostet nichts
            for s in ligen[k] if l else []:
                if sum(abs(t["start"] - s.start) < 1800 for t in heute) < 4:
                    w = self.val.tipps(s, l)
                    if not w and len(heute) < VORAB_ZIEL and s.start - jetzt < 100 * 60: w = [t for t in self.val.tipps(s, l, FAST_FAIR) if t.chance >= .5]
                    wahl += [(t.chance * t.quote, s, t) for t in w[:1]]
        for _, s, t in sorted(wahl, key=lambda x: -x[0]):
            self.lern.merke(s, t, jetzt)
            if self.sende(s, t, jetzt, self.hintergrund(s, jetzt)): return

    def tagestipp(self, alle, jetzt):
        d = uhr.de(jetzt); tag = d.strftime("%Y-%m-%d")
        if not 10 <= d.hour < 13 or self.db.merker("tagestipp") == tag or self.pausiert() or "SCHEINE" not in N.BEREIT or self.plan_tag != tag: return
        wahl = []; kand = [s for s in alle.values() if s.phase == "vor" and s.start - jetzt > 3600]
        if not self.ersatz:      # zuerst echte Value aus dem Quotenvergleich (höchstens drei Ligen ansehen)
            for k in sorted({s.kuerzel for s in kand if s.kuerzel in V.LIGA}, key=lambda k: (-RANG(k), k))[:3]:
                try: l = self.val.liga(k, jetzt)
                except fussball.DatenFehler as e: print(f"[Value] {e}"); break
                for s in kand:
                    if s.kuerzel == k and l: wahl += [(t.chance * t.quote + .1 * t.chance, s, t) for t in self.val.tipps(s, l, 1.0) if t.chance >= .45]
        for s in [] if wahl else sorted(kand, key=lambda s: (-RANG(s.kuerzel), s.start))[:12]:
            if self.ersatz: wahl += [(t.chance, s, t) for t in R.ohne_quote(R.vorher(s, self.w.erwartung(s)))]; continue
            self.quoten(s, jetzt, 3 * 3600)
            if not self.w.markt(s): continue
            for t in R.vorher(s, self.w.erwartung(s)):
                if t.quote and t.quote >= 1.40 and R.preis_ok(t): wahl.append((t.chance * t.quote + .3 * t.chance, s, t))
        if not wahl: self.db.merke("tagestipp", tag); print("[Tagestipp] heute kein passendes Spiel"); return
        _, s, t = max(wahl, key=lambda x: x[0]); t.art = "tagestipp"
        if self.sende(s, t, jetzt, self.hintergrund(s, jetzt)): self.db.merke("tagestipp", tag)

    # ── Auswertung ──────────────────────────────────────────────────
    def lerne(self, jetzt):
        """Alle beobachteten Tipps auswerten, auch die nicht geposteten."""
        self.lern.werte_aus(self.plan, jetzt, self.api.statistik if not self.ersatz and self.api.rest > 1500 else None); self.lern.rechne(jetzt)

    def werte_aus(self, alle, jetzt):
        for t in self.db.frage("SELECT * FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%'"):
            s = alle.get(t["spiel"])
            # Ecken und Karten nur mit vollständigen Daten abrechnen
            if s and s.phase != "abgesagt" and not s.voll and t["markt"].startswith(("ecken", "karten")):
                if s.phase != "ende": self.frisch(s, t); continue      # nächste Statistik abwarten, Zwischenstand behalten
                s = None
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
            N.aendere(t["kanal"], t["nachricht"], N.fertig(json.loads(t["embed"]), status, f"{s.heim.name} {h}:{a} {s.gast.name}" if s and s.phase != "abgesagt" else "", statistik.aktuelle_serie(self.db)), self.karte(s, t, status) if s else None)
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
        """Mittwochs zwei neue Langzeittipps (die allerersten sofort); einmal täglich prüfen, ob eine Saison zu Ende ist."""
        d = uhr.de(jetzt); woche = "%d-%02d" % d.isocalendar()[:2]
        letzte = self.db.merker("lz_woche")
        if not self.pausiert() and "LANGZEIT" in N.BEREIT and (d.weekday() == 2 and 12 <= d.hour < 20 and letzte != woche or letzte is None and 9 <= d.hour < 22) and jetzt - self.lz_check > 3600:
            self.lz_check = jetzt; wahl = []; geprueft = 0
            for k in L.LIGEN:
                try: x = L.rechne(self.w, k)
                except fussball.DatenFehler as e: print(f"[Langzeit] {e}"); continue
                if not x or x["fertig"] or "meister" not in x or not .25 <= x["anteil"] <= .92: continue
                geprueft += 1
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
            print(f"[Langzeit] {geprueft} Ligen gerechnet, {len(wahl)} mögliche Tipps, {n} gesendet")
            if n or geprueft and not wahl: self.db.merke("lz_woche", woche)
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
        for t in self.db.frage("SELECT id, spiel FROM tipps WHERE daten IS NULL AND art NOT LIKE 'lz_%'"):      # Wappen merken: der Tagesplan ist morgen weg
            s = self.plan.get(t["spiel"])
            if s: self.db.setze(t["id"], daten=json.dumps({"wh": s.heim.logo, "wg": s.gast.logo}))
        tag = statistik.wett_tag(jetzt).isoformat(); m = self.db.merker("tafel")
        if m and not isinstance(m, dict): m = {"id": m, "tag": tag}; self.db.merke("tafel", m)      # ältere Form
        if m and m["tag"] != tag:      # neuer Tag: alte Nachricht wird zum Tagesabschluss und bleibt stehen
            if not m.get("zu"):
                embed, daten, _ = statistik.baue(self.db, uhr.mittag(m["tag"]), abschluss=True)
                if N.aendere("QUOTE", m["id"], embed, self.tafelbild(daten)) is None and uhr.de(jetzt).hour < 9: return      # Discord gerade nicht erreichbar -> nächste Runde
                m["zu"] = True; self.db.merke("tafel", m)
            if uhr.de(jetzt).hour < 9: return
            m = None; self.tafelstand = None
        embed, daten, stand = statistik.baue(self.db, jetzt, self.plan)
        if stand == self.tafelstand: return
        png = self.tafelbild(daten); r = N.aendere("QUOTE", m["id"], embed, png) if m else False
        if r is False:
            neu = N.sende("QUOTE", embed, png); r = bool(neu)
            if neu: self.db.merke("tafel", {"id": neu.get("id"), "tag": tag})
        if r: self.tafelstand = stand

    @staticmethod
    def tafelbild(daten):
        try: return bild.tafel(daten)
        except Exception: traceback.print_exc(); return None

    # ── Schleife ────────────────────────────────────────────────────
    def runde(self, jetzt=None):
        jetzt = jetzt or time.time(); self.status = ""
        for f in (self.tagesplan, self.vorquoten, self.ergebnisse, self.ergebnisse_fd, self.stil, self.beobachte, lambda j: self.werte_aus(self.plan, j), self.lerne, lambda j: self.tagestipp(self.plan, j), lambda j: self.value(self.plan, j), lambda j: self.vorher(self.plan, j), self.langzeit, self.tafel):
            try: f(jetzt)
            except fussball.DatenFehler as e: self.status = f"Fehler: {e}"; print(f"[Live-Bot] {e}")
            except Exception: traceback.print_exc()      # ein Fehler in einem Teil stoppt die anderen nicht
        n = sum(12 * 60 < jetzt - s.start < 110 * 60 and s.phase not in ("ende", "abgesagt") for s in self.plan.values())
        self.status = self.status or f"{len(self.plan)} Spiele heute, {n} laufen, " + ("Ersatzbetrieb ohne Live" if self.ersatz else f"{self.api.rest} Abfragen frei")
        return n

    def laufe(self):
        print("[Live-Bot] startet"); self.val.pruefe(); offen = N.starte(); geprueft = time.time()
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

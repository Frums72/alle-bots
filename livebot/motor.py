"""Hauptschleife: jede Minute alle Spiele holen, Tipps senden, Ergebnisse eintragen."""
import datetime as D, json, os, threading, time, traceback
from . import bild, espn, langzeit as L, nachricht as N, regeln as R, statistik, uhr
from .speicher import Speicher
from .wissen import Wissen

TAKT = 60
MAX_STUNDE = int(os.environ.get("LIVE_MAX_PRO_STUNDE", 6))
MAX_ART_TAG = int(os.environ.get("LIVE_MAX_PRO_ART", 5))
MAX_SPIEL = 2
VORHER_TAG = int(os.environ.get("VORHER_MAX_PRO_TAG", 4))
SPERRE_NACH_TIPP = 8 * 60          # so lange kein zweiter Tipp zum selben Spiel
AUSSCHLUSS = ("friendly", "u17", "u18", "u19", "u20", "u21", "u23", "women's friendly")


class Motor:
    def __init__(self, speicher=None, wissen=None, pausiert=lambda: False):
        self.pausiert = pausiert
        self.db = speicher or Speicher(); self.w = wissen or Wissen()
        self.uhrstand = {}; self.gewonnen_seit = {}; self.fehler = 0; self.letzter_lauf = 0; self.status = "startet"; self.vorher_geprueft = {}; self.bildstand = {}; self.tafelstand = None; self.lz_check = 0

    # ── Daten ───────────────────────────────────────────────────────
    def spiele(self, jetzt):
        """Heutige Spiele; nachts zusätzlich die von gestern (ESPN rechnet in US-Zeit)."""
        alle = {s.id: s for s in espn.spiele(ligen_namen=self.w.ligen_namen)}
        us = D.datetime.fromtimestamp(jetzt, D.timezone.utc) - D.timedelta(hours=5)
        if us.hour < 8:
            for s in espn.spiele(datum=(us - D.timedelta(days=1)).strftime("%Y%m%d"), ligen_namen=self.w.ligen_namen): alle.setdefault(s.id, s)
        fehlen = [t for t in self.db.frage("SELECT DISTINCT spiel, start FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%'") if t["spiel"] not in alle]
        for tag in {(D.datetime.fromtimestamp(t["start"], D.timezone.utc) - D.timedelta(hours=5)).strftime("%Y%m%d") for t in fehlen}:
            for s in espn.spiele(datum=tag, ligen_namen=self.w.ligen_namen): alle.setdefault(s.id, s)
        return alle

    def haengt(self, s, jetzt):
        """Steht die Spieluhr seit über 4 Minuten? Dann sind die Daten alt."""
        if s.phase == "pause": return False
        alt = self.uhrstand.get(s.id)
        if not alt or alt[0] != s.minute: self.uhrstand[s.id] = (s.minute, jetzt); return False
        return jetzt - alt[1] > 240

    # ── Senden ──────────────────────────────────────────────────────
    def karte(self, s, t, status=None):
        """Bild zum Tipp; None, wenn das Zeichnen scheitert (die Nachricht kommt dann ohne Bild)."""
        try:
            form = None
            if s.phase == "vor":
                f = lambda x: "".join({"🟢": "S", "🟡": "U", "🔴": "N"}[c] for c in (self.w.formzeile(x, s.start) or [""])[0])
                form = {"h": f(s.heim.id), "a": f(s.gast.id)}
            return bild.spiel(s, espn.liga_land(s.kuerzel, s.liga).replace("/", " · "), N.kurz(t["text"]), t["chance"], uhr.de(s.start).strftime("%H:%M"), form, status)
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
        i = self.eintragen(N.tipp(s, t, infos), self.karte(s, {"text": t.text, "chance": t.chance}), spiel=s.id, art=t.art, markt=t.markt, linie=t.linie, seite=t.seite, text=N.kurz(t.text),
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
                wert = t.chance + (.15 if s.kuerzel in ("ger.1", "eng.1", "esp.1", "ita.1", "fra.1", "uefa.champions", "ger.dfb_pokal", "uefa.europa", "ger.2") else 0) \
                    + (.15 if t.art in ("rotkarte", "comeback", "druck", "torflut", "torwart") else 0) + (.1 if t.quote and t.quote * t.chance > 1 else 0)
                wahl.append((wert, s, t))
        gesendet = set()
        for _, s, t in sorted(wahl, key=lambda x: -x[0]):
            if stunde >= MAX_STUNDE or len(gesendet) >= 2: break
            if s.id in gesendet or sum(x["art"] == t.art and x["zeit"] >= heute for x in tipps) >= MAX_ART_TAG: continue
            if self.sende(s, t, jetzt):
                gesendet.add(s.id); stunde += 1; tipps.append({"spiel": s.id, "art": t.art, "zeit": jetzt})

    def hintergrund(self, s, elf=None):
        """Bis zu 4 kurze Zusatzzeilen vor dem Spiel - nur echte Daten, nichts Erfundenes."""
        aus = [f"🏁 {x}" for x in self.w.bedeutung(s)[:2]]
        for seite, t in (("h", s.heim), ("a", s.gast)):
            x = (elf or {}).get(seite)
            if x and x["torjaeger"]: aus.append(f"⚠️ {t.name}: Torjäger {x['torjaeger']} nicht in der Startelf")
        for n in self.w.news(s)[:1]:
            if n["link"].startswith("https://"): aus.append(f"{'🔁' if n['transfer'] else '📰'} [{n['titel'].replace('[', '(').replace(']', ')')[:90]}]({n['link']})")
        return aus[:4]

    def vorher(self, alle, jetzt):
        """Rund eine Stunde vor Anpfiff, sobald die Startelf da ist (spätestens 20 Min. vorher)."""
        heute = self.db.frage("SELECT zeit, start FROM tipps WHERE art='vztore' AND zeit>=?", self.tagesanfang(jetzt))
        if len(heute) >= VORHER_TAG or any(jetzt - t["zeit"] < 600 for t in heute): return
        for s in sorted(alle.values(), key=lambda s: s.start):
            bis = s.start - jetzt
            if sum(abs(t["start"] - s.start) < 1800 for t in heute) >= 2: continue      # höchstens 2 zur selben Anstoßzeit
            if s.phase != "vor" or not 5 * 60 < bis < 65 * 60 or not s.kuerzel or self.vorher_geprueft.get(s.id, 0) > jetzt - 600: continue
            if self.db.frage("SELECT id FROM tipps WHERE spiel=? AND art IN ('vztore','tagestipp')", s.id): continue
            if not [t for t in R.vorher(s, self.w.erwartung(s)) if t.chance >= .61 and R.preis_ok(t)]: continue
            self.vorher_geprueft[s.id] = jetzt
            try: elf = self.w.aufstellung(s)
            except espn.EspnFehler as e: print(f"[Vorher] {e}"); elf = {}
            if not elf and bis > 20 * 60: continue
            w = [t for t in R.vorher(s, self.w.erwartung(s, (elf.get("h") or {}).get("n"), (elf.get("a") or {}).get("n"))) if t.chance >= .61 and R.preis_ok(t)]
            if w and self.sende(s, w[0], jetzt, self.hintergrund(s, elf)): return

    def tagestipp(self, alle, jetzt):
        d = uhr.de(jetzt)
        if not 10 <= d.hour < 13 or self.db.merker("tagestipp") == d.strftime("%Y-%m-%d"): return
        wahl = []
        for s in alle.values():
            if s.phase == "vor" and s.kuerzel and 3600 < s.start - jetzt < 15 * 3600 and self.w.markt(s):
                for t in R.vorher(s, self.w.erwartung(s)):
                    if t.quote and t.quote >= 1.40 and R.preis_ok(t): wahl.append((t.chance * t.quote + .3 * t.chance, s, t))
        if not wahl:
            if d.hour == 12: self.db.merke("tagestipp", d.strftime("%Y-%m-%d")); print("[Tagestipp] heute kein passendes Spiel")
            return
        _, s, t = max(wahl, key=lambda x: x[0]); t.art = "tagestipp"
        if self.sende(s, t, jetzt, self.hintergrund(s)): self.db.merke("tagestipp", d.strftime("%Y-%m-%d"))

    # ── Auswertung ──────────────────────────────────────────────────
    def werte_aus(self, alle, jetzt):
        for t in self.db.frage("SELECT * FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%'"):
            s = alle.get(t["spiel"]); r = R.auswerten(t["markt"], t["linie"], t["seite"], s) if s else None
            if s is None or r is None:
                self.gewonnen_seit.pop(t["id"], None)
                if s: self.frisch(s, t)
                if jetzt - t["start"] > 36 * 3600: r = "storno"
                else: continue
            # Während das Spiel läuft 4 Minuten warten: Ein Tor kann noch zurückgenommen werden
            if s and s.phase not in ("ende", "abgesagt") and r != "storno":
                ab, wert = self.gewonnen_seit.setdefault(t["id"], (jetzt, r))
                if wert != r: self.gewonnen_seit[t["id"]] = (jetzt, r); continue
                if jetzt - ab < 240: continue
            status = {True: "gewonnen", False: "verloren"}.get(r, "storno")
            if s:
                h, a, _ = R.tore_90(s); erg = f"{'Endstand' if s.phase == 'ende' else 'Stand'} {h}:{a}"
                if t["markt"].startswith("ecken"): erg += f", {s.ecken} Ecken"
                if t["markt"].startswith("karten"): erg += f", {s.gelb} Gelbe"
                if t["markt"] == "hz1": erg = f"Halbzeit-Tore: {sum(1 for x, _ in s.tore if x <= 2700)}"
                if s.phase == "abgesagt": erg = "Spiel abgesagt oder abgebrochen"
            else: erg = "kein Ergebnis verfügbar"
            self.db.setze(t["id"], status=status, fertig=jetzt, ergebnis=erg); self.gewonnen_seit.pop(t["id"], None)
            self.bildstand.pop(t["id"], None)
            N.aendere(t["kanal"], t["nachricht"], N.fertig(json.loads(t["embed"]), status, erg), self.karte(s, t, status) if s else None)
            print(f"[Auswertung] {status}: {t['paarung']} | {t['text']} | {erg}")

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
        liga = espn.LIGEN[k][0]; nm = x["namen"]; aus = []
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

    def langzeit(self, jetzt):
        """Mittwochs zwei neue Langzeittipps; einmal täglich prüfen, ob eine Saison zu Ende ist."""
        d = uhr.de(jetzt); woche = "%d-%02d" % d.isocalendar()[:2]
        if not self.pausiert() and "LANGZEIT" in N.BEREIT and d.weekday() == 2 and 12 <= d.hour < 20 and self.db.merker("lz_woche") != woche and jetzt - self.lz_check > 3600:
            self.lz_check = jetzt; wahl = []
            for k in L.LIGEN:
                try: x = L.rechne(self.w, k, jetzt)
                except espn.EspnFehler as e: print(f"[Langzeit] {e}"); continue
                if not x or x["fertig"] or "meister" not in x or not .25 <= x["anteil"] <= .92: continue
                for a in self.lz_auswahl(k, x):
                    if .50 <= a[3] <= .80 and not self.db.frage("SELECT id FROM tipps WHERE spiel=? AND art=?", f"lz:{k}:{x['saison']}", a[0]): wahl.append((a[3] + (.15 if k in ("ger.1", "eng.1", "esp.1", "ita.1") else 0), k, x, a))
            n, arten, ligen = 0, set(), set()
            for _, k, x, (art, wer, text, p, l, h) in sorted(wahl, key=lambda w: -w[0]):
                if n >= 2 or art in arten or k in ligen: continue
                t = R.Tipp(art, art, 0, wer, text, p); titel = {"lz_meister": "Wer wird Meister?", "lz_top": f"Top {x['oben']}", "lz_abstieg": "Direkter Abstieg", "lz_torjaeger": "Torschützenkönig"}[art]
                try: png = bild.rangliste(f"{espn.LIGEN[k][0]}: {titel}", f"{L.LAEUFE:,} Mal durchgespielt · {x['anteil']:.0%} der Saison gespielt".replace(",", "."), l, h)
                except Exception: traceback.print_exc(); png = None
                if self.eintragen(N.langzeit(text, t, espn.liga_land(k), "bis Saisonende"), png, spiel=f"lz:{k}:{x['saison']}", art=art, markt=art, linie=0, seite=wer, text=text, chance=p, quote=None, einsatz=N.einsatz(t),
                                  zeit=jetzt, paarung=espn.LIGEN[k][0], liga=espn.LIGEN[k][0], stand="", start=jetzt, daten=json.dumps({"titel": titel})):
                    n += 1; arten.add(art); ligen.add(k); print(f"[Langzeit] {text} | {p:.0%}")
            if n or not wahl: self.db.merke("lz_woche", woche)
        if d.hour >= 11 and self.db.merker("lz_tag") != d.strftime("%Y-%m-%d"):
            offen = self.db.frage("SELECT * FROM tipps WHERE status='offen' AND art LIKE 'lz_%'")
            for k in {t["spiel"].split(":")[1] for t in offen}:
                try: x = L.rechne(self.w, k, jetzt, 50)
                except espn.EspnFehler as e: print(f"[Langzeit] {e}"); continue
                for t in offen:
                    _, liga, saison = t["spiel"].split(":")
                    if liga != k or not x: continue
                    if x.get("saison") and str(x["saison"]) != saison: status = "storno"
                    elif not x["fertig"]: continue
                    else: status = "gewonnen" if x[{"lz_meister": "meister", "lz_top": "top", "lz_abstieg": "abstieg", "lz_torjaeger": "torjaeger"}[t["art"]]].get(t["seite"], 0) > 0 else "verloren"
                    self.db.setze(t["id"], status=status, fertig=jetzt, ergebnis="Saison beendet")
                    N.aendere(t["kanal"], t["nachricht"], N.fertig(json.loads(t["embed"]), status, "Saison beendet"))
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
        jetzt = jetzt or time.time(); alle = self.spiele(jetzt)
        for f in (lambda: self.werte_aus(alle, jetzt), lambda: self.live(alle, jetzt), lambda: self.vorher(alle, jetzt), lambda: self.tagestipp(alle, jetzt), lambda: self.langzeit(jetzt), lambda: self.tafel(jetzt)):
            try: f()
            except Exception: traceback.print_exc()      # ein Fehler in einem Teil stoppt die anderen nicht
        n = sum(s.laeuft for s in alle.values()); self.status = f"{len(alle)} Spiele, {n} live"
        return n, min((s.start - jetzt for s in alle.values() if s.phase == "vor" and s.start > jetzt), default=3600)

    def laufe(self):
        print("[Live-Bot] startet, lade Vergangenheit ...");
        offen = N.starte(); geprueft = time.time()
        while True:
            pause = TAKT
            try:
                if not offen and time.time() - geprueft > 280: offen = N.starte(); geprueft = time.time()   # wartet auf Kanal-Freigabe
                if not self.w.stand and not espn.erreichbar():
                    # ESPN sperrt diesen Server: nicht dagegen anrennen, nur alle 6 Stunden höflich nachsehen
                    self.status = "keine Spieldaten (ESPN sperrt diesen Server)"; print(f"[Live-Bot] {self.status}"); time.sleep(6 * 3600); continue
                if time.time() - self.w.stand > 86400 or (self.w.stand and uhr.de(time.time()).hour == 6 and time.time() - self.w.stand > 7200): self.w.lade()
                n, naechstes = self.runde(); self.fehler = 0; self.letzter_lauf = time.time()
                if not n and naechstes > 70 * 60: pause = 300
                if int(time.time() // 600) != getattr(self, "_log", 0): self._log = int(time.time() // 600); print(f"[Live-Bot] {self.status}")
            except Exception as e:
                self.fehler += 1; pause = min(900, 60 * self.fehler); self.status = f"Fehler: {e if isinstance(e, espn.EspnFehler) else type(e).__name__}"
                print(f"[Live-Bot] {self.status} - neuer Versuch in {pause}s")
                if not isinstance(e, espn.EspnFehler): traceback.print_exc()
            time.sleep(pause)


def starte(**k):
    m = Motor(**k); threading.Thread(target=m.laufe, daemon=True, name="Live-Bot").start(); return m

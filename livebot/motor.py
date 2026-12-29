"""Hauptschleife: jede Minute alle Spiele holen, Tipps senden, Ergebnisse eintragen."""
import datetime as D, json, os, threading, time, traceback
from . import espn, nachricht as N, regeln as R, uhr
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
        self.uhrstand = {}; self.gewonnen_seit = {}; self.fehler = 0; self.letzter_lauf = 0; self.status = "startet"; self.vorher_geprueft = {}

    # ── Daten ───────────────────────────────────────────────────────
    def spiele(self, jetzt):
        """Heutige Spiele; nachts zusätzlich die von gestern (ESPN rechnet in US-Zeit)."""
        alle = {s.id: s for s in espn.spiele(ligen_namen=self.w.ligen_namen)}
        us = D.datetime.fromtimestamp(jetzt, D.timezone.utc) - D.timedelta(hours=5)
        if us.hour < 8:
            for s in espn.spiele(datum=(us - D.timedelta(days=1)).strftime("%Y%m%d"), ligen_namen=self.w.ligen_namen): alle.setdefault(s.id, s)
        fehlen = [t for t in self.db.frage("SELECT DISTINCT spiel, start FROM tipps WHERE status='offen'") if t["spiel"] not in alle]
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
    def sende(self, s, t, jetzt, extra=()):
        kanal = R.ARTEN[t.art][3]
        if self.pausiert() or not N.webhook(kanal): return False
        e = N.tipp(s, t, extra)
        # erst eintragen, dann senden: so kann nach einem Absturz nichts doppelt kommen
        i = self.db.neu(spiel=s.id, art=t.art, markt=t.markt, linie=t.linie, seite=t.seite, text=t.text, chance=t.chance, quote=t.quote, zeit=jetzt,
                        paarung=f"{s.heim.name} – {s.gast.name}", liga=s.liga, stand=s.stand, start=s.start, webhook=kanal, embed=json.dumps(e))
        if not i: return False
        m = N.sende(kanal, e)
        if not m: self.db.loesche(i); return False
        self.db.setze(i, nachricht=m.get("id"), kanal=m.get("channel_id"))
        print(f"[Tipp] {R.ARTEN[t.art][1]}: {s.heim.name} - {s.gast.name} | {t.text} | {t.chance:.0%}")
        return True

    def tagesanfang(self, jetzt):
        d = uhr.de(jetzt); return jetzt - d.hour * 3600 - d.minute * 60 - d.second

    def live(self, alle, jetzt):
        heute = self.tagesanfang(jetzt)
        tipps = self.db.frage("SELECT spiel, art, zeit FROM tipps WHERE zeit>? AND art NOT IN ('vztore','tagestipp')", min(heute, jetzt - 6 * 3600))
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
        """Zusatzinfos vor dem Spiel - nur echte Daten, nichts Erfundenes."""
        f = []
        for t in (s.heim, s.gast):
            z = self.w.formzeile(t.id, s.start)
            if z: f.append(f"{t.name}: {z[0]}  Ø {R.de(z[1])} : {R.de(z[2])} Tore")
        aus = []
        for seite, t in (("h", s.heim), ("a", s.gast)):
            x = (elf or {}).get(seite)
            if not x: continue
            if x["torjaeger"]: aus.append(f"⚠️ {t.name}: Torjäger **{x['torjaeger']}** nicht in der Startelf")
            rest = [n for n in x["namen"] if n != x["torjaeger"]]
            if rest: aus.append(f"{t.name} ohne: {', '.join(rest[:5])}")
        nr = [f"{'🔁' if n['transfer'] else '📰'} [{n['titel'].replace('[', '(').replace(']', ')')}]({n['link']})" if n["link"].startswith("https://") else n["titel"] for n in self.w.news(s)]
        return [("📈 Letzte Spiele", "\n".join(f)), ("🏁 Worum geht's?", "\n".join(self.w.bedeutung(s))), ("🩹 Aufstellung", "\n".join(aus)), ("🗞️ Aus den Nachrichten", "\n".join(nr))]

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
        for t in self.db.frage("SELECT * FROM tipps WHERE status='offen'"):
            s = alle.get(t["spiel"]); r = R.auswerten(t["markt"], t["linie"], t["seite"], s) if s else None
            if s is None or r is None:
                self.gewonnen_seit.pop(t["id"], None)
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
            e, zeichen = N.fertig(json.loads(t["embed"]), status, erg)
            self.db.setze(t["id"], status=status, fertig=jetzt, ergebnis=erg); self.gewonnen_seit.pop(t["id"], None)
            N.aendere(t["webhook"], t["nachricht"], e); N.reagiere(t["kanal"], t["nachricht"], zeichen)
            print(f"[Auswertung] {status}: {t['paarung']} | {t['text']} | {erg}")

    def bericht(self, jetzt):
        d = uhr.de(jetzt); tag = d.strftime("%Y-%m-%d")
        if d.hour < 9 or self.db.merker("bericht") == tag: return
        ende = self.tagesanfang(jetzt) + 6 * 3600          # Fußballtag endet um 6 Uhr früh
        z = lambda ab: self.db.frage("SELECT * FROM tipps WHERE zeit>=? AND zeit<? AND status IN ('gewonnen','verloren')", ab, ende)
        gestern = z(ende - 86400)
        if gestern:
            w = z(ende - 7 * 86400); g = sum(x["status"] == "gewonnen" for x in w)
            if N.sende("BILANZ", N.bilanz(f"📋 Bilanz vom {uhr.de(ende - 86400).strftime('%d.%m.')}", gestern, f"Letzte 7 Tage: **{g}/{len(w)}** richtig ({round(100 * g / len(w))} %)")) is None and N.webhook("BILANZ"): return
        self.db.merke("bericht", tag)

    # ── Schleife ────────────────────────────────────────────────────
    def runde(self, jetzt=None):
        jetzt = jetzt or time.time(); alle = self.spiele(jetzt)
        for f in (lambda: self.werte_aus(alle, jetzt), lambda: self.live(alle, jetzt), lambda: self.vorher(alle, jetzt), lambda: self.tagestipp(alle, jetzt), lambda: self.bericht(jetzt)):
            try: f()
            except Exception: traceback.print_exc()      # ein Fehler in einem Teil stoppt die anderen nicht
        n = sum(s.laeuft for s in alle.values()); self.status = f"{len(alle)} Spiele, {n} live"
        return n, min((s.start - jetzt for s in alle.values() if s.phase == "vor" and s.start > jetzt), default=3600)

    def laufe(self):
        print("[Live-Bot] startet, lade Vergangenheit ...")
        while True:
            pause = TAKT
            try:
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

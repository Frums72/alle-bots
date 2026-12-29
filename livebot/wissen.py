"""Hintergrundwissen: Teamstärken, Tabelle, Aufstellung, Nachrichten."""
import datetime as D, math, threading, time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from . import espn, modell as M

TAG = 86400
KO = ("final", "round-of", "knockout", "playoff", "play-off", "quarter", "semi", "relegation", "promotion")


class Wissen:
    def __init__(self):
        self.lock = threading.RLock()
        self.verlauf = defaultdict(list)      # Team -> (tag, für, gegen, erw_für, erw_gegen)
        self.letzte = defaultdict(list)       # Team -> (start, gegner, tore, gegentore, heim)
        self.ecken = defaultdict(list); self.karten = defaultdict(list)
        self.liga = defaultdict(lambda: [1.45, 1.20, 30.0]); self.liga_ek = defaultdict(lambda: [10.0, 4.0, 30.0])
        self.ligen_namen = {}
        self.stand = 0.0
        self._cache = {}

    # ── Vergangenheit ───────────────────────────────────────────────
    def lade(self, monate=8, jetzt=None):
        heute = D.datetime.fromtimestamp(jetzt or time.time(), D.timezone.utc)
        ms = []
        j, m = heute.year, heute.month
        for _ in range(monate):
            ms.append(f"{j}{m:02d}"); m -= 1
            if m == 0: j, m = j - 1, 12
        def eins(x):
            try: return espn.spiele(x[0], x[1])
            except espn.EspnFehler as e: return e
        with ThreadPoolExecutor(4) as p:
            teile = list(p.map(eins, [(l, x) for l in espn.LIGEN for x in ms]))
        fehler = [t for t in teile if isinstance(t, Exception)]
        alle = {s.id: s for t in teile if isinstance(t, list) for s in t}
        if len(fehler) > len(teile) / 3 or not alle:
            raise espn.EspnFehler(f"Verlauf: {len(fehler)} von {len(teile)} Abrufen fehlgeschlagen")
        self.uebernimm(sorted(alle.values(), key=lambda s: s.start))
        print(f"[Wissen] {sum(s.phase == 'ende' for s in alle.values())} vergangene Spiele, {len(self.verlauf)} Teams, {len(fehler)} Abrufe fehlgeschlagen")

    def uebernimm(self, spiele):
        neu = Wissen()
        for s in spiele:
            if s.kuerzel: neu.ligen_namen[s.liga_id] = s.kuerzel
            if s.phase == "ende": neu._lerne(s)
        with self.lock:
            for k in ("verlauf", "letzte", "ecken", "karten", "liga", "liga_ek", "ligen_namen"):
                setattr(self, k, getattr(neu, k))
            self.stand = time.time(); self._cache = {}

    def _lerne(self, s):
        tag, h, a = s.start / TAG, s.heim, s.gast
        lh, la, n = self.liga[s.liga_id]
        v = [M.verdiente_tore(t.tore, t.schuesse, t.aufs_tor, s.schuesse > 0) for t in (h, a)]
        self.verlauf[h.id].append((tag, v[0], v[1], lh, la)); self.verlauf[a.id].append((tag, v[1], v[0], la, lh))
        n = min(n + 1, 300); self.liga[s.liga_id] = [lh + (h.tore - lh) / n, la + (a.tore - la) / n, n]
        self.letzte[h.id].append((s.start, a.name, h.tore, a.tore, True)); self.letzte[a.id].append((s.start, h.name, a.tore, h.tore, False))
        if s.schuesse:
            ce, ck, ne = self.liga_ek[s.liga_id]; ne = min(ne + 1, 300)
            self.liga_ek[s.liga_id] = [ce + (s.ecken - ce) / ne, ck + (s.gelb - ck) / ne, ne]
            for t in (h, a): self.ecken[t.id].append(s.ecken); self.karten[t.id].append(s.gelb)

    # ── Erwartung vor dem Spiel ─────────────────────────────────────
    def markt(self, s):
        q = s.quoten
        if not all(q.get(k) for k in ("vor_heim", "vor_remis", "vor_gast")):
            return None
        z = [1 / q[k] for k in ("vor_heim", "vor_remis", "vor_gast")]; g = sum(z)
        if q.get("vor_linie") and q["vor_linie"] % 1 == .5 and q.get("vor_ueber") and q.get("vor_unter"):
            a, b = 1 / q["vor_ueber"], 1 / q["vor_unter"]; p = a / (a + b); l = q["vor_linie"]
            lo, hi = .4, 7.0
            for _ in range(40):
                m = (lo + hi) / 2
                lo, hi = (m, hi) if M.p_mehr_als(m, l) < p else (lo, m)
            p25 = M.p_mehr_als(lo, 2.5)
        else:
            return None
        return M.markt_erwartung(p25, z[0] / g, z[2] / g)

    def erwartung(self, s, ausfall_h=None, ausfall_a=None):
        """(Tore Heim, Tore Gast, sicher?)  sicher = Quote oder genug eigene Daten vorhanden."""
        with self.lock:
            tag = s.start / TAG
            lh, la, _ = self.liga[s.liga_id]
            ah, dh, wh = M.staerke(self.verlauf[s.heim.id], tag); aa, da, wa = M.staerke(self.verlauf[s.gast.id], tag)
        mh, ma = lh * ah * da, la * aa * dh
        # Fehlen mehr Stammkräfte als üblich (2), trifft ein Team im Test rund 2 % seltener je Spieler
        f = lambda n: math.exp(-0.02 * (max(0, min(5, n)) - 2)) if n is not None else 1.0
        mh *= f(ausfall_h); ma *= f(ausfall_a)
        mk = self.markt(s)
        h, a = M.mische(mh, ma, mk)
        return h, a, bool(mk) or (wh > 4 and wa > 4)

    def erw_ecken_karten(self, s):
        with self.lock:
            ce, ck, _ = self.liga_ek[s.liga_id]
            def mittel(d, l):
                v = d[s.heim.id][-12:] + d[s.gast.id][-12:]
                return (sum(v) + 12 * l) / (len(v) + 12), len(v)
            e, n = mittel(self.ecken, ce); k, _ = mittel(self.karten, ck)
        return e, k, n >= 10

    def formzeile(self, team_id, vor=None):
        with self.lock:
            l = [x for x in self.letzte[team_id] if vor is None or x[0] < vor][-5:]
        if not l: return None
        z = "".join("🟢" if t > g else "🟡" if t == g else "🔴" for _, _, t, g, _ in l)
        return z, sum(x[2] for x in l) / len(l), sum(x[3] for x in l) / len(l), len(l)

    # ── Tabelle / Bedeutung ─────────────────────────────────────────
    def _gemerkt(self, schl, sek, f):
        x = self._cache.get(schl)
        if x and time.time() - x[0] < sek: return x[1]
        try: w = f()
        except espn.EspnFehler as e:
            print(f"[Wissen] {e}"); w = None
        self._cache[schl] = (time.time(), w)
        return w

    def bedeutung(self, s):
        """Worum geht es? Text je Team bzw. fürs ganze Spiel."""
        aus = []
        if any(k in s.runde.lower() for k in KO):
            aus.append("K.-o.-Spiel" + (f" ({s.notiz})" if s.notiz else ""))
        elif s.notiz:
            aus.append(s.notiz)
        if not s.kuerzel or "uefa" in s.kuerzel or "pokal" in s.kuerzel or s.kuerzel == "eng.fa" or aus:
            return aus
        for grp in self._gemerkt(("tab", s.kuerzel), 6 * 3600, lambda: espn.tabelle(s.kuerzel)) or []:
            for t in (s.heim, s.gast):
                x = lage(grp, t.id)
                if x: aus.append(f"{t.name}: {x}")
        return aus

    def news(self, s, stunden=72):
        if not s.kuerzel: return []
        l = self._gemerkt(("news", s.kuerzel), 3600, lambda: espn.nachrichten(s.kuerzel)) or []
        ab = time.time() - stunden * 3600; aus = []
        for n in l:
            # nur Meldungen, die klar zu einem der Teams gehören (keine Sammel-Artikel)
            if n["zeit"] >= ab and n["art"] in ("Story", "HeadlineNews") and len(n["teams"]) <= 3 and n["teams"] & {s.heim.id, s.gast.id}:
                aus.append(n)
        return aus[:2]

    # ── Aufstellung ─────────────────────────────────────────────────
    def aufstellung(self, s, d=None):
        """Fehlende Stammspieler laut heutiger Startelf (None = noch nicht da)."""
        d = d or espn.details(s.id)
        aus = {}
        for r in d.get("rosters", []):
            seite = "h" if r.get("homeAway") == "home" else "a"
            elf = {str(p["athlete"]["id"]) for p in r.get("roster", []) if p.get("starter")}
            if len(elf) != 11: continue
            team = s.heim if seite == "h" else s.gast
            haeufig = defaultdict(lambda: [0, ""]); n = 0
            for ev in self._letzte_ids(d, team.id)[:4]:
                x = self._gemerkt(("elf", ev, team.id), 7 * TAG, lambda: self._elf(ev, team.id))
                if x:
                    n += 1
                    for i, name in x.items(): haeufig[i][0] += 1; haeufig[i][1] = name
            fehlt = [v[1] for i, v in haeufig.items() if n >= 3 and v[0] >= n - 1 and i not in elf]
            tj = team.torjaeger
            aus[seite] = {"n": len(fehlt) if n >= 3 else None, "namen": fehlt,
                          "torjaeger": tj[1] if tj and tj[2] >= 4 and tj[0] and str(tj[0]) not in elf else None,
                          "formation": r.get("formation") or ""}
        return aus

    @staticmethod
    def _letzte_ids(d, team_id):
        for x in d.get("lastFiveGames", []):
            if str((x.get("team") or {}).get("id")) == team_id:
                return [str(e["id"]) for e in sorted(x.get("events", []), key=lambda e: e.get("gameDate", ""), reverse=True)]
        return []

    @staticmethod
    def _elf(ev, team_id):
        for r in espn.details(ev).get("rosters", []):
            if str(r["team"]["id"]) == team_id:
                return {str(p["athlete"]["id"]): p["athlete"].get("shortName") or p["athlete"].get("displayName", "?") for p in r.get("roster", []) if p.get("starter")}
        return {}


def lage(grp, team_id):
    """Kurzer Text zur Tabellenlage, z.B. 'Platz 17, mitten im Abstiegskampf'."""
    ich = next((x for x in grp if x["id"] == team_id), None)
    if not ich or not ich["spiele"]: return None
    n = len(grp); rest = max(0, 2 * (n - 1) - ich["spiele"]) if n <= 20 else None
    text = f"Platz {ich['platz']}"
    if ich["spiele"] < 8: return text + " (Saison noch jung)"
    ab = [x for x in grp if "relegat" in x["zone"].lower() and "round" not in x["zone"].lower()]
    eu = [x for x in grp if any(k in x["zone"].lower() for k in ("champions", "europa", "conference", "libertadores", "promotion", "afc"))]
    p = ich["punkte"]; druck = []; offen = False
    if ab:
        hoch = max(x["punkte"] for x in ab); luft = p - hoch
        if ich in ab: druck.append("mitten im Abstiegskampf")
        elif luft <= 4: druck.append(f"nur {luft} Punkte Luft nach unten" if luft != 1 else "nur 1 Punkt Luft nach unten")
        offen |= rest is not None and abs(luft) <= 3 * rest
    fuehrung = grp[0]["punkte"] - p
    if ich is grp[0]:
        druck.append("Tabellenführer")
    elif fuehrung <= 5: druck.append("im Titelrennen")
    elif eu and ich not in eu and min(x["punkte"] for x in eu) - p <= 4: druck.append("dicht an den vorderen Plätzen dran")
    elif ich in eu: druck.append("verteidigt einen der vorderen Plätze")
    if rest is not None and rest <= 5 and not offen:
        oben = [x["punkte"] - p for x in grp if x["zone"] != ich["zone"] and x["platz"] < ich["platz"]]
        unten = [p - x["punkte"] for x in grp if x["zone"] != ich["zone"] and x["platz"] > ich["platz"]]
        if all(d > 3 * rest for d in oben + unten): return text + ", es geht um nichts mehr"
    return text + (", " + ", ".join(druck) if druck else ", gesichertes Mittelfeld")

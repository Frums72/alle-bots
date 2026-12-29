"""Hintergrundwissen: Teamstärken, Form, Tabelle."""
import copy, json, math, os, threading, time
from collections import defaultdict
import difflib, re, unicodedata
from . import fdorg, fussball, modell as M

TAG = 86400
EK = json.load(open(os.path.join(os.path.dirname(__file__), "liga.json")))      # Liga -> übliche Ecken und Karten je Spiel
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
        self.plan = {}                         # Liga -> alle Spiele der Saison (football-data.org)
        self.jahr = {}; self.schuetzen = {}

    # ── Vergangenheit ───────────────────────────────────────────────
    def lade(self):
        """Spielpläne der großen Ligen holen (eine Abfrage je Liga). Ohne sie läuft der Bot weiter, nur ohne Form und Langzeit."""
        plan, jahr, tor = {}, {}, {}
        for k in fdorg.LIGA:
            try:
                jahr[k], plan[k] = fdorg.saison(k)
                if k in fdorg.ZONEN: tor[k] = fdorg.schuetzen(k)
            except fussball.DatenFehler as e: print(f"[Wissen] {e}")
        if plan: self.uebernimm(plan, jahr, tor)
        print(f"[Wissen] {len(plan)} Ligen, {sum(s.phase == 'ende' for p in plan.values() for s in p)} gespielte Spiele dieser Saison")
        self.stand = time.time(); return bool(plan)

    def uebernimm(self, plan, jahr=None, tor=None):
        neu = Wissen()
        for s in sorted((s for p in plan.values() for s in p if s.phase == "ende"), key=lambda s: s.start): neu._lerne(s)
        with self.lock:
            for k in ("verlauf", "letzte", "ecken", "karten", "liga", "liga_ek"): setattr(self, k, getattr(neu, k))
            self.plan, self.jahr, self.schuetzen = plan, jahr or {}, tor or {}; self._cache = {}

    def zuordnen(self, s):
        """Die Team-Nummern beider Anbieter unterscheiden sich: gleiches Spiel über Liga, Anstoß und Namen finden."""
        kand = [x for x in self.plan.get(s.kuerzel, []) if abs(x.start - s.start) < 3 * 3600]
        if not kand: return None
        w = lambda x: min(aehnlich(x.heim.name, s.heim.name), aehnlich(x.gast.name, s.gast.name)) + aehnlich(x.heim.name, s.heim.name) + aehnlich(x.gast.name, s.gast.name)
        b = max(kand, key=w)
        return b if w(b) >= 1.5 or (len(kand) == 1 and w(b) >= .9) else None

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
        """(Tore Heim, Tore Gast, sicher?)  Quote zuerst; ohne Quote zählt die eigene Stärke-Rechnung."""
        z = self.zuordnen(s) if self.plan else None
        if self.plan and not z:                       # keine Vergangenheit bekannt -> allein nach Quote
            mk = self.markt(s); return (*mk, True) if mk else (1.45, 1.20, False)
        if z: z = copy.copy(z); z.quoten = s.quoten; s = z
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
        """(Ecken, Karten, genug Daten?)"""
        if s.kuerzel in EK and not self.ecken: return (*EK[s.kuerzel], True)
        with self.lock:
            ce, ck, _ = self.liga_ek[s.liga_id]
            def mittel(d, l):
                v = d[s.heim.id][-12:] + d[s.gast.id][-12:]
                return (sum(v) + 12 * l) / (len(v) + 12), len(v)
            e, n = mittel(self.ecken, ce); k, _ = mittel(self.karten, ck)
        return e, k, n >= 10

    def form(self, s):
        """{'h': 'SUNSS', 'a': ...} aus Sicht der Teams, ältestes Spiel zuerst"""
        z = self.zuordnen(s)
        if not z: return None
        with self.lock: f = lambda t: "".join("S" if a > b else "U" if a == b else "N" for x, _, a, b, _ in [y for y in self.letzte[t.id] if y[0] < s.start][-5:])
        return {"h": f(z.heim), "a": f(z.gast)}

    # ── Tabelle / Bedeutung ─────────────────────────────────────────
    def _gemerkt(self, schl, sek, f):
        x = self._cache.get(schl)
        if x and time.time() - x[0] < sek: return x[1]
        try: w = f()
        except fussball.DatenFehler as e:
            print(f"[Wissen] {e}"); w = None
        self._cache[schl] = (time.time(), w)
        return w

    def bedeutung(self, s):
        """Worum geht es? Text je Team bzw. fürs ganze Spiel."""
        if any(k in s.runde.lower() for k in KO): return ["K.-o.-Spiel: Wer verliert, ist raus" if "relegation" not in s.runde.lower() else "Relegation"]
        z = self.zuordnen(s); aus = []
        if not z or s.kuerzel not in fdorg.ZONEN: return aus
        for grp in self._gemerkt(("tab", s.kuerzel), 6 * 3600, lambda: fdorg.tabelle(s.kuerzel)) or []:
            for t, n in ((z.heim, s.heim.name), (z.gast, s.gast.name)):
                x = lage(grp, t.id)
                if x: aus.append(f"{n}: {x}")
        return aus

    def torjaeger_fehlt(self, s, verletzte):
        """Texte, wenn der beste Torschütze eines Teams auf der Ausfall-Liste steht."""
        z = self.zuordnen(s); aus = []
        if not z: return aus
        for a, b in ((z.heim, s.heim), (z.gast, s.gast)):
            tj = next((x for x in self.schuetzen.get(s.kuerzel, []) if x[2] == a.id and x[3] >= 4), None)
            if tj and any(nachname(tj[1]) == nachname(n) for n in verletzte.get(b.id, [])): aus.append(f"{b.name}: Torjäger {tj[1]} ({tj[3]} Tore) fällt aus")
        return aus


FUELL = {"fc", "afc", "cf", "sc", "ac", "as", "ss", "sv", "vfl", "vfb", "tsg", "fsv", "rc", "cd", "ud", "sd", "cp", "club", "de", "1", "04", "05", "1899", "bsc", "ca", "us", "calcio", "city", "town", "united"}


def normal(n): return re.sub(r"[^a-z0-9 ]", " ", unicodedata.normalize("NFKD", n.replace("ø", "o").replace("ß", "ss")).encode("ascii", "ignore").decode().lower()).split()


def nachname(n): return (normal(n) or [""])[-1]


def aehnlich(a, b):
    """0 bis 1: Wie wahrscheinlich ist es derselbe Verein?"""
    x, y = normal(a), normal(b); kx, ky = set(x) - FUELL or set(x), set(y) - FUELL or set(y)
    if kx & ky: return 1.0 if set(x) == set(y) else .9
    return difflib.SequenceMatcher(None, " ".join(x), " ".join(y)).ratio()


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

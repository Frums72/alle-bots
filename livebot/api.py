"""API-Football (api-sports.io), kostenloser Tarif: 100 Abfragen am Tag, 10 pro Minute. Jede Abfrage wird gezählt."""
import datetime as D, os, threading, time
import requests
from .fussball import DatenFehler, Spiel, Team

BASIS = "https://v3.football.api-sports.io"
LIGA = {39: "eng.1", 40: "eng.2", 41: "eng.3", 42: "eng.4", 78: "ger.1", 79: "ger.2", 81: "ger.dfb_pokal", 140: "esp.1", 141: "esp.2", 135: "ita.1", 136: "ita.2", 61: "fra.1", 62: "fra.2",
        88: "ned.1", 94: "por.1", 144: "bel.1", 179: "sco.1", 203: "tur.1", 218: "aut.1", 207: "sui.1", 119: "den.1", 113: "swe.1", 103: "nor.1", 197: "gre.1", 253: "usa.1", 71: "bra.1",
        128: "arg.1", 262: "mex.1", 307: "ksa.1", 98: "jpn.1", 188: "aus.1", 2: "uefa.champions", 3: "uefa.europa", 848: "uefa.europa.conf", 45: "eng.fa"}
PHASE = {"NS": "vor", "TBD": "vor", "1H": "hz1", "HT": "pause", "2H": "hz2", "ET": "verl", "BT": "verl", "P": "verl", "FT": "ende", "AET": "ende", "PEN": "ende",
         "PST": "abgesagt", "CANC": "abgesagt", "ABD": "abgesagt", "AWD": "abgesagt", "WO": "abgesagt"}      # SUSP/INT: unterbrochen


class Api:
    def __init__(self, db):
        self.db = db; self.limit = 100; self.gesperrt = 0; self.zuletzt = []; self.lock = threading.RLock()

    # ── Abfragen zählen ─────────────────────────────────────────────
    def _tag(self): return D.datetime.fromtimestamp(time.time(), D.timezone.utc).strftime("%Y-%m-%d")

    def verbraucht(self):
        m = self.db.merker("api") or {}
        return m.get("n", 0) if m.get("tag") == self._tag() else 0

    @property
    def rest(self): return max(0, self.limit - self.verbraucht())

    def hole(self, pfad, **params):
        k = os.environ.get("API_FOOTBALL_KEY", "").strip()
        if not k: raise DatenFehler("API_FOOTBALL_KEY fehlt bei Railway")
        with self.lock:
            if time.time() < self.gesperrt: raise DatenFehler("Zugang gesperrt oder Schlüssel ungültig, siehe dashboard.api-football.com")
            if self.rest <= 0: raise DatenFehler("Tagesmenge an Abfragen aufgebraucht")
            self.zuletzt = [t for t in self.zuletzt if time.time() - t < 61]
            if len(self.zuletzt) >= 6: time.sleep(max(0, 61.5 - (time.time() - self.zuletzt[0])))
            self.zuletzt.append(time.time()); self.db.merke("api", {"tag": self._tag(), "n": self.verbraucht() + 1})
            try: r = requests.get(f"{BASIS}/{pfad}", params=params, headers={"x-apisports-key": k}, timeout=25)
            except requests.RequestException as e: raise DatenFehler(f"API-Football: {type(e).__name__}")
            try:      # der Zähler des Anbieters gilt, falls der Schlüssel noch woanders benutzt wird
                self.limit = int(r.headers["x-ratelimit-requests-limit"]); weg = self.limit - int(r.headers["x-ratelimit-requests-remaining"])
                if weg > self.verbraucht(): self.db.merke("api", {"tag": self._tag(), "n": weg})
            except (KeyError, ValueError): pass
            if r.status_code != 200: raise DatenFehler(f"API-Football {pfad}: HTTP {r.status_code}")
            try: d = r.json()
            except ValueError: raise DatenFehler(f"API-Football {pfad}: unlesbare Antwort")
            f = d.get("errors")
            if f:
                if isinstance(f, dict) and "requests" in f: self.db.merke("api", {"tag": self._tag(), "n": self.limit})
                if isinstance(f, dict) and ("access" in f or "token" in f): self.gesperrt = time.time() + 6 * 3600      # nicht dagegen anrennen
                if isinstance(f, dict) and "rateLimit" in f: time.sleep(61)
                raise DatenFehler(f"API-Football {pfad}: {str(f)[:160]}")
            return d.get("response") or []

    # ── Spiele ──────────────────────────────────────────────────────
    def tag(self, datum): return [s for s in map(lies, self.hole("fixtures", date=datum)) if s]
    def live(self): return [s for s in map(lies, self.hole("fixtures", live="all")) if s]

    def einzel(self, id_):
        """Ein Spiel mit allem: Statistik, Aufstellung, Ereignisse - kostet nur eine Abfrage."""
        r = self.hole("fixtures", id=id_)
        return lies(r[0], alle=True) if r else None

    def verletzte(self, datum):
        """Spiel-ID -> Team-ID -> Namen der sicher Fehlenden"""
        aus = {}
        for x in self.hole("injuries", date=datum):
            if x["player"].get("type") == "Missing Fixture": aus.setdefault(str(x["fixture"]["id"]), {}).setdefault(str(x["team"]["id"]), []).append(x["player"]["name"])
        return aus

    # ── Quoten ──────────────────────────────────────────────────────
    def quoten(self, id_):
        """Quoten vor Anpfiff (Bet365, sonst der erste Anbieter mit Sieg- und Torquote)."""
        r = self.hole("odds", fixture=id_)
        if not r: return {}
        for b in sorted(r[0].get("bookmakers", []), key=lambda b: b["id"] != 8):
            w = {x["id"]: {v["value"]: zahl(v["odd"]) for v in x["values"]} for x in b["bets"]}
            if 1 not in w or 5 not in w or not w[5].get("Over 2.5"): continue
            return {"vor_heim": w[1].get("Home"), "vor_remis": w[1].get("Draw"), "vor_gast": w[1].get("Away"), "vor_linie": 2.5, "vor_ueber": w[5].get("Over 2.5"), "vor_unter": w[5].get("Under 2.5"),
                    "vor_beide": w.get(8, {}).get("Yes"), "anbieter": b["name"]}
        return {}

    def live_quoten(self, id_, stand):
        """{(Markt, Linie, Seite): Quote} - nur, was gerade wirklich wettbar ist und zum gleichen Spielstand gehört."""
        r = self.hole("odds/live", fixture=id_)
        if not r: return {}
        t = r[0].get("teams") or {}; g = [(t.get(k) or {}).get("goals") for k in ("home", "away")]
        return lies_live(r[0]) if f"{g[0]}:{g[1]}" == stand else {}


def zahl(x):
    try: return float(x)
    except (TypeError, ValueError): return None


# Name bei API-Football -> (Markt über, Markt unter, Seite)
TORE = {"Match Goals": ("ueber", "unter", ""), "Over/Under Line": ("ueber", "unter", ""), "Home Team Goals": ("team", None, "h"), "Away Team Goals": ("team", None, "a"),
        "Over/Under (1st Half)": ("hz1", None, ""), "Total Corners": ("ecken_ueber", "ecken_unter", ""), "Asian Corners": ("ecken_ueber", "ecken_unter", ""), "Total Cards": ("karten_ueber", "karten_unter", "")}


def lies_live(x):
    st = x.get("status") or {}; aus = {}
    if st.get("stopped") or st.get("blocked") or st.get("finished"): return {}
    for o in x.get("odds", []):
        for v in o.get("values", []):
            q = zahl(v.get("odd"))
            if v.get("suspended") or not q or q <= 1.01: continue
            if o["name"] in TORE and v["value"] in ("Over", "Under"):
                u, n, seite = TORE[o["name"]]; m = u if v["value"] == "Over" else n; l = zahl(v.get("handicap"))
                if m and l is not None and l % 1 == .5: aus.setdefault((m, l, seite), q)
            elif o["name"] == "Fulltime Result" and v["value"] in ("Home", "Away"): aus[("sieg", 0, "h" if v["value"] == "Home" else "a")] = q
            elif o["name"] == "Both Teams to Score" and v["value"] == "Yes": aus[("beide", .5, "")] = q
    return aus


def lies(x, alle=False):
    """Antwort -> Spiel. None für Ligen, die der Bot nicht kennt (außer alle=True)."""
    f, l, t = x["fixture"], x["league"], x["teams"]; slug = LIGA.get(l["id"], "")
    if not slug and not alle: return None
    st = f["status"]; g = x.get("goals") or {}; sc = x.get("score") or {}
    T = {k: Team(str(t[k]["id"]), t[k]["name"], t[k].get("logo") or "", int(g.get(k) or 0)) for k in ("home", "away")}; h, a = T["home"], T["away"]
    s = Spiel(str(f["id"]), str(l["id"]), l["name"], float(f["timestamp"]), PHASE.get(st["short"], "unterbrochen"), int(st.get("elapsed") or 0), h, a, runde=l.get("round") or "", kuerzel=slug, geholt=time.time(), voll=alle)
    if st["short"] in ("AET", "PEN", "ET", "BT", "P") and (sc.get("fulltime") or {}).get("home") is not None: s.nach90 = (sc["fulltime"]["home"], sc["fulltime"]["away"])
    for e in x.get("events") or []:
        w = "h" if str(e["team"]["id"]) == h.id else "a"; sek = 60 * int(e["time"].get("elapsed") or 0); d = e.get("detail") or ""; tm = h if w == "h" else a
        if e["type"] == "Goal" and "Missed" not in d and "Shootout" not in (e.get("comments") or ""): s.tore.append((sek, w))
        elif e["type"] == "Card" and "Red" in d: tm.rot += 1; s.rote.append((sek, w))
        elif e["type"] == "Card": tm.gelb += 1
    for y in x.get("statistics") or []:
        tm = h if str(y["team"]["id"]) == h.id else a; w = {z["type"]: zahl(str(z["value"]).rstrip("%")) or 0 for z in y["statistics"]}
        tm.schuesse, tm.aufs_tor, tm.ecken, tm.fouls, tm.ball = int(w.get("Total Shots", 0)), int(w.get("Shots on Goal", 0)), int(w.get("Corner Kicks", 0)), int(w.get("Fouls", 0)), w.get("Ball Possession", 0)
    return s

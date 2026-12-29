"""Datenquelle: öffentliche ESPN-Schnittstelle (kostenlos, ohne Schlüssel).

Achtung: ESPN dokumentiert sie nicht offiziell. Fällt sie aus, liefert dieses
Modul eine EspnFehler-Ausnahme und der Bot sendet einfach nichts.
"""
import datetime as D, time
from dataclasses import dataclass, field
import requests

BASIS = "https://site.api.espn.com/apis/site/v2/sports/soccer"
TABELLE = "https://site.web.api.espn.com/apis/v2/sports/soccer"

# Wettbewerbe mit Vergangenheitsdaten: Kürzel -> (Name, Land)
LIGEN = {
    "eng.1": ("Premier League", "🏴󠁧󠁢󠁥󠁮󠁧󠁿"), "eng.2": ("Championship", "🏴󠁧󠁢󠁥󠁮󠁧󠁿"), "eng.3": ("League One", "🏴󠁧󠁢󠁥󠁮󠁧󠁿"),
    "eng.4": ("League Two", "🏴󠁧󠁢󠁥󠁮󠁧󠁿"), "ger.1": ("Bundesliga", "🇩🇪"), "ger.2": ("2. Bundesliga", "🇩🇪"),
    "esp.1": ("La Liga", "🇪🇸"), "esp.2": ("La Liga 2", "🇪🇸"), "ita.1": ("Serie A", "🇮🇹"), "ita.2": ("Serie B", "🇮🇹"),
    "fra.1": ("Ligue 1", "🇫🇷"), "fra.2": ("Ligue 2", "🇫🇷"), "ned.1": ("Eredivisie", "🇳🇱"), "por.1": ("Primeira Liga", "🇵🇹"),
    "bel.1": ("Pro League", "🇧🇪"), "sco.1": ("Premiership", "🏴󠁧󠁢󠁳󠁣󠁴󠁿"), "tur.1": ("Süper Lig", "🇹🇷"),
    "aut.1": ("Bundesliga Österreich", "🇦🇹"), "sui.1": ("Super League Schweiz", "🇨🇭"), "den.1": ("Superliga", "🇩🇰"),
    "swe.1": ("Allsvenskan", "🇸🇪"), "nor.1": ("Eliteserien", "🇳🇴"), "gre.1": ("Super League", "🇬🇷"),
    "usa.1": ("MLS", "🇺🇸"), "bra.1": ("Série A Brasilien", "🇧🇷"), "arg.1": ("Liga Profesional", "🇦🇷"),
    "mex.1": ("Liga MX", "🇲🇽"), "ksa.1": ("Saudi Pro League", "🇸🇦"), "jpn.1": ("J1 League", "🇯🇵"), "aus.1": ("A-League", "🇦🇺"),
    "uefa.champions": ("Champions League", "🇪🇺"), "uefa.europa": ("Europa League", "🇪🇺"),
    "uefa.europa.conf": ("Conference League", "🇪🇺"), "ger.dfb_pokal": ("DFB-Pokal", "🇩🇪"), "eng.fa": ("FA Cup", "🏴󠁧󠁢󠁥󠁮󠁧󠁿"),
}
_s = requests.Session()
_s.headers["User-Agent"] = "python-requests"


LAND = {"eng": "England", "ger": "Deutschland", "esp": "Spanien", "ita": "Italien", "fra": "Frankreich", "ned": "Niederlande", "por": "Portugal", "bel": "Belgien",
        "sco": "Schottland", "tur": "Türkei", "aut": "Österreich", "den": "Dänemark", "swe": "Schweden", "nor": "Norwegen", "gre": "Griechenland", "usa": "USA", "bra": "Brasilien",
        "arg": "Argentinien", "mex": "Mexiko", "uefa": "Europa", "ksa": "Saudi-Arabien", "jpn": "Japan", "aus": "Australien", "sui": "Schweiz"}


def liga_land(kuerzel, sonst=""):
    """'Bundesliga/Deutschland'"""
    land = LAND.get(kuerzel.split(".")[0], "")
    return (LIGEN[kuerzel][0] + (f"/{land}" if land else "")) if kuerzel in LIGEN else sonst


class EspnFehler(Exception):
    pass


def hole(url, versuche=3, **params):
    letzter = None
    for i in range(versuche):
        try:
            r = _s.get(url, params=params, timeout=25)
            if r.status_code == 200:
                return r.json()
            letzter = f"HTTP {r.status_code}"
            if r.status_code in (400, 404):
                break
        except (requests.RequestException, ValueError) as e:
            letzter = type(e).__name__
        time.sleep(1.5 * (i + 1))
    raise EspnFehler(f"{url.rsplit('/soccer/', 1)[-1]}: {letzter}")


def erreichbar():
    """Ein einzelner Testabruf mit klarer Meldung im Log. True, wenn ESPN antwortet."""
    try:
        r = _s.get(f"{BASIS}/all/scoreboard", params={"limit": 1000}, timeout=25)
        print(f"[ESPN] Testabruf: HTTP {r.status_code}, {len(r.content)} Bytes, Server {r.headers.get('Server', '-')}" + ("" if r.ok else f", Antwort: {' '.join(r.text[:200].split())}"))
        return r.ok
    except requests.RequestException as e:
        print(f"[ESPN] Testabruf: {type(e).__name__}"); return False


@dataclass
class Team:
    id: str = ""
    name: str = "?"
    logo: str = ""
    tore: int = 0
    schuesse: int = 0
    aufs_tor: int = 0
    ecken: int = 0
    fouls: int = 0
    ball: float = 0.0
    gelb: int = 0
    rot: int = 0
    form: str = ""
    farbe: str = ""
    torjaeger: tuple = ()      # (Spieler-ID, Name, Tore)


@dataclass
class Spiel:
    id: str
    liga_id: str
    liga: str
    start: float
    phase: str                 # vor | hz1 | pause | hz2 | verl | ende | abgesagt
    minute: int
    heim: Team
    gast: Team
    quoten: dict = field(default_factory=dict)
    tore: list = field(default_factory=list)      # (Sekunde, 'h'/'a')  Reihenfolge wie gespielt
    rote: list = field(default_factory=list)      # (Sekunde, 'h'/'a')
    runde: str = ""
    notiz: str = ""
    kuerzel: str = ""

    @property
    def summe(self): return self.heim.tore + self.gast.tore
    @property
    def stand(self): return f"{self.heim.tore}:{self.gast.tore}"
    @property
    def ecken(self): return self.heim.ecken + self.gast.ecken
    @property
    def gelb(self): return self.heim.gelb + self.gast.gelb
    @property
    def schuesse(self): return self.heim.schuesse + self.gast.schuesse
    @property
    def hat_stats(self): return self.schuesse > 0 and self.heim.ball + self.gast.ball > 50
    @property
    def laeuft(self): return self.phase in ("hz1", "pause", "hz2")


def dezimal(a):
    """Amerikanische Quote (+150 / -120) in deutsche Dezimalquote."""
    try:
        a = float(str(a).upper().replace("EVEN", "100"))
    except (TypeError, ValueError):
        return None
    return round(1 + (a / 100 if a > 0 else 100 / -a), 2) if abs(a) >= 100 else None


def _quoten(o):
    if not o:
        return {}
    def q(block, seite, art):
        return dezimal((((o.get(block) or {}).get(seite) or {}).get(art) or {}).get("odds"))
    def linie(art):
        try:
            return float(str((((o.get("total") or {}).get("over") or {}).get(art) or {}).get("line")).lstrip("ou"))
        except ValueError:
            return None
    aus = {"anbieter": (o.get("provider") or {}).get("name", "Buchmacher")}
    for art, name in (("close", "vor"), ("current", "live"), ("live", "live")):
        for block, seite, feld in (("total", "over", "ueber"), ("total", "under", "unter"), ("moneyline", "home", "heim"),
                                   ("moneyline", "draw", "remis"), ("moneyline", "away", "gast")):
            w = q(block, seite, art)
            if w:
                aus[f"{name}_{feld}"] = w
        if linie(art) is not None:
            aus[f"{name}_linie"] = linie(art)
    if "vor_remis" not in aus:
        w = dezimal((o.get("drawOdds") or {}).get("moneyLine"))
        if w and "live_heim" not in aus:
            aus["vor_remis"] = w
    return aus


def _phase(st):
    t = st.get("type", {})
    n, z = t.get("name", ""), t.get("state")
    if any(x in n for x in ("POSTPONED", "CANCEL", "ABANDON", "SUSPEND", "FORFEIT")):
        return "abgesagt"
    if z == "pre":
        return "vor"
    if z == "post":
        return "ende"
    if "HALFTIME" in n and "EXTRA" not in n:
        return "pause"
    p = st.get("period", 0)
    return "hz1" if p == 1 else "hz2" if p == 2 and "END_OF_REG" not in n else "verl"


def _zahl(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def zeit(t):
    return D.datetime.strptime(t[:16], "%Y-%m-%dT%H:%M").replace(tzinfo=D.timezone.utc).timestamp()


def lies_spiel(e, kuerzel="", ligen_namen=None):
    c = e["competitions"][0]
    liga_id = next((x[2:] for x in e.get("uid", "").split("~") if x.startswith("l:")), "")
    kuerzel = kuerzel or (ligen_namen or {}).get(liga_id, "")
    name = " ".join(reversed(LIGEN[kuerzel])) if kuerzel in LIGEN else (c.get("altGameNote") or "Fußball").split(",")[0]
    T = {}
    for t in c["competitors"]:
        w = {s.get("name"): _zahl(s.get("displayValue")) for s in t.get("statistics", [])}
        tj = ()
        for l in t.get("leaders", []):
            if l.get("name") in ("goals", "goalsLeaders") and l.get("leaders"):
                a = l["leaders"][0]
                tj = (a.get("athlete", {}).get("id", ""), a.get("athlete", {}).get("shortName", ""), int(_zahl(a.get("value"))))
                break
        T[t["homeAway"]] = Team(str(t["team"].get("id", "")), t["team"].get("displayName", "?"), t["team"].get("logo", ""),
                                int(_zahl(t.get("score"))), int(w.get("totalShots", 0)), int(w.get("shotsOnTarget", 0)),
                                int(w.get("wonCorners", 0)), int(w.get("foulsCommitted", 0)), w.get("possessionPct", 0.0),
                                form=t.get("form") or "", farbe=t["team"].get("color") or "", torjaeger=tj)
    h, a = T["home"], T["away"]
    s = Spiel(str(e["id"]), liga_id, name, zeit(e["date"]), _phase(e["status"]), int(_zahl(e["status"].get("clock")) // 60),
              h, a, _quoten((c.get("odds") or [None])[0]), runde=(e.get("season") or {}).get("slug", ""),
              notiz=" · ".join(n.get("headline", "") for n in c.get("notes", []) if n.get("headline")), kuerzel=kuerzel)
    for d in c.get("details", []):
        tid = str((d.get("team") or {}).get("id", ""))
        seite = "h" if tid == h.id else "a" if tid == a.id else None
        if not seite or d.get("shootout"):
            continue
        sek = _zahl((d.get("clock") or {}).get("value"))
        if d.get("scoringPlay"):
            s.tore.append((sek, seite))
        team = h if seite == "h" else a
        if d.get("redCard"):
            team.rot += 1; s.rote.append((sek, seite))
        elif d.get("yellowCard"):
            team.gelb += 1
    return s


def spiele(kuerzel="all", datum=None, ligen_namen=None):
    p = {"limit": 1000}
    if datum:
        p["dates"] = datum
    d = hole(f"{BASIS}/{kuerzel}/scoreboard", **p)
    aus = []
    for e in d.get("events", []):
        try:
            aus.append(lies_spiel(e, "" if kuerzel == "all" else kuerzel, ligen_namen))
        except (KeyError, IndexError, ValueError, TypeError) as f:
            print(f"[ESPN] Spiel {e.get('id')} übersprungen: {type(f).__name__}")
    return aus


def details(spiel_id):
    return hole(f"{BASIS}/all/summary", event=spiel_id)


def tabelle(kuerzel):
    """Liste (Gruppen) von Listen: dict(id, platz, punkte, spiele, zone)."""
    d = hole(f"{TABELLE}/{kuerzel}/standings")
    aus = []
    for g in d.get("children", []):
        z = []
        for e in (g.get("standings") or {}).get("entries", []):
            w = {x.get("name"): x.get("value") for x in e.get("stats", [])}
            z.append({"id": str(e["team"]["id"]), "platz": int(w.get("rank") or 0), "punkte": int(w.get("points") or 0),
                      "spiele": int(w.get("gamesPlayed") or 0), "zone": (e.get("note") or {}).get("description", "")})
        if z:
            aus.append(sorted(z, key=lambda x: x["platz"]))
    return aus


def nachrichten(kuerzel):
    aus = []
    for a in hole(f"{BASIS}/{kuerzel}/news", limit=50).get("articles", []):
        kat = a.get("categories", [])
        aus.append({"titel": a.get("headline", ""), "zeit": zeit(a["published"]) if a.get("published") else 0, "art": a.get("type"),
                    "teams": {str(k.get("teamId")) for k in kat if k.get("type") == "team"},
                    "transfer": any("transfer" in (k.get("description") or "").lower() for k in kat) or "transfer" in a.get("headline", "").lower(),
                    "link": (((a.get("links") or {}).get("web") or {}).get("href") or "")})
    return aus

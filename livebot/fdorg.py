"""football-data.org (kostenloser Tarif): Spielplan, Tabelle und Torjäger der großen Ligen. Höchstens 10 Abfragen pro Minute."""
import os, time
import requests
from .fussball import DatenFehler, Spiel, Team, zeit

BASIS = "https://api.football-data.org/v4"
LIGA = {"ger.1": "BL1", "eng.1": "PL", "esp.1": "PD", "ita.1": "SA", "fra.1": "FL1", "ned.1": "DED", "por.1": "PPL", "eng.2": "ELC", "uefa.champions": "CL", "bra.1": "BSA"}
# Plätze: (Champions League bzw. Aufstieg, direkter Abstieg)
ZONEN = {"ger.1": (4, 2), "eng.1": (4, 3), "esp.1": (4, 3), "ita.1": (4, 3), "fra.1": (3, 2), "ned.1": (2, 2), "por.1": (2, 2), "eng.2": (2, 3), "bra.1": (4, 4)}
PHASE = {"SCHEDULED": "vor", "TIMED": "vor", "IN_PLAY": "hz2", "PAUSED": "pause", "FINISHED": "ende", "POSTPONED": "vor", "SUSPENDED": "vor", "CANCELLED": "abgesagt", "AWARDED": "ende"}
_letzte = [0.0]


def hole(pfad, **params):
    for _ in range(2):
        time.sleep(max(0, 6.5 - (time.time() - _letzte[0]))); _letzte[0] = time.time()
        try: r = requests.get(f"{BASIS}/{pfad}", params=params, headers={"X-Auth-Token": os.environ.get("FOOTBALLDATA_KEY", "").strip()}, timeout=25)
        except requests.RequestException as e: raise DatenFehler(f"football-data: {type(e).__name__}")
        if r.status_code == 429: time.sleep(30); continue
        if r.status_code != 200: raise DatenFehler(f"football-data {pfad}: HTTP {r.status_code}")
        return r.json()
    raise DatenFehler(f"football-data {pfad}: zu viele Abfragen")


def _team(t, tore=0): return Team(str(t.get("id") or ""), t.get("shortName") or t.get("name") or "?", t.get("crest") or "", int(tore or 0))


def saison(kuerzel):
    """(Startjahr, alle Spiele der laufenden Saison)"""
    d = hole(f"competitions/{LIGA[kuerzel]}/matches"); aus = []; jahr = ""
    for m in d.get("matches", []):
        jahr = (m.get("season") or {}).get("startDate", jahr)[:4]; e = m.get("score") or {}
        if not (m["homeTeam"].get("id") and m["awayTeam"].get("id")): continue
        n = e.get("regularTime") or e.get("fullTime") or {}
        s = Spiel(str(m["id"]), kuerzel, kuerzel, zeit(m["utcDate"]), PHASE.get(m["status"], "vor"), 0, _team(m["homeTeam"], n.get("home")), _team(m["awayTeam"], n.get("away")), kuerzel=kuerzel)
        aus.append(s)
    return jahr, sorted(aus, key=lambda s: s.start)


def tabelle(kuerzel):
    d = hole(f"competitions/{LIGA[kuerzel]}/standings"); aus = []
    for g in d.get("standings", []):
        if g.get("type") != "TOTAL": continue
        n = len(g["table"]); oben, unten = ZONEN.get(kuerzel, (0, 0)); z = []
        for x in g["table"]:
            p = x["position"]
            z.append({"id": str(x["team"]["id"]), "name": x["team"].get("shortName") or x["team"]["name"], "logo": x["team"].get("crest") or "", "platz": p, "punkte": x["points"], "spiele": x["playedGames"], "tore": x["goalsFor"],
                      "diff": x["goalDifference"], "zone": "champions" if p <= oben else "relegation" if p > n - unten else ""})
        aus.append(z)
    return aus


def schuetzen(kuerzel):
    """[(ID, Name, Team-ID, Tore, Spiele)]"""
    return [(str(x["player"]["id"]), x["player"]["name"], str(x["team"]["id"]), int(x["goals"] or 0), int(x.get("playedMatches") or 0)) for x in hole(f"competitions/{LIGA[kuerzel]}/scorers", limit=25).get("scorers", [])]

"""Datenquelle BSD (sports.bzzoiro.com), kostenloser Tarif: 7.500 Abfragen am Tag."""
import datetime as D, os, threading, time
import requests
from . import uhr
from .fussball import DatenFehler, Spiel, Team

BASIS = "https://sports.bzzoiro.com"
LIGA = {1: "eng.1", 12: "eng.2", 86: "eng.3", 87: "eng.4", 39: "eng.fa", 5: "ger.1", 94: "ger.2", 43: "ger.dfb_pokal", 3: "esp.1", 38: "esp.2", 4: "ita.1", 100: "ita.2", 6: "fra.1", 89: "fra.2", 10: "ned.1",
        2: "por.1", 14: "bel.1", 13: "sco.1", 11: "tur.1", 96: "aut.1", 15: "sui.1", 84: "den.1", 26: "swe.1", 54: "nor.1", 24: "gre.1", 18: "usa.1", 9: "bra.1", 85: "arg.1", 19: "mex.1", 20: "mex.1",
        17: "ksa.1", 49: "jpn.1", 104: "aus.1", 7: "uefa.champions", 8: "uefa.europa", 83: "uefa.europa.conf"}
PHASE = {"notstarted": "vor", "delayed": "vor", "1st_half": "hz1", "halftime": "pause", "2nd_half": "hz2", "extra_time": "verl", "extratime": "verl", "penalties": "verl", "aet": "ende", "finished": "ende", "FT": "ende",
         "postponed": "abgesagt", "cancelled": "abgesagt"}


def iso(t): return D.datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp()


class Bsd:
    def __init__(self): self.rest = 7500; self.gesperrt = 0; self.lock = threading.RLock()

    def hole(self, pfad, **params):
        k = os.environ.get("BSD_API_KEY", "").strip()
        if not k: raise DatenFehler("BSD_API_KEY fehlt bei Railway")
        with self.lock:
            if time.time() < self.gesperrt: raise DatenFehler("BSD: Pause nach Ablehnung oder Tageslimit")
            try: r = requests.get(f"{BASIS}/api/v2/{pfad}", params=params, headers={"Authorization": f"Token {k}"}, timeout=20)
            except requests.RequestException as e: raise DatenFehler(f"BSD: {type(e).__name__}")
            for teil in r.headers.get("Ratelimit", "").split(";"):      # "football";r=7499;t=11611
                if teil.strip().startswith("r="): self.rest = int(teil.strip()[2:])
            if r.status_code == 429:
                try: w = float(r.headers.get("Retry-After", 60))
                except ValueError: w = 60
                self.gesperrt = time.time() + min(6 * 3600, max(30, w))
            elif r.status_code in (401, 403): self.gesperrt = time.time() + 1800      # nicht dagegen anrennen
            if r.status_code != 200: raise DatenFehler(f"BSD {pfad}: HTTP {r.status_code}")
            try: return r.json()
            except ValueError: raise DatenFehler(f"BSD {pfad}: unlesbare Antwort")

    # ── Spiele ──────────────────────────────────────────────────────
    def tag(self, datum):
        """Alle Spiele eines deutschen Kalendertags in bekannten Ligen."""
        t = D.date.fromisoformat(datum); mitte = D.datetime(t.year, t.month, t.day, 12, tzinfo=D.timezone.utc).timestamp(); d = uhr.de(mitte); ab = mitte - d.hour * 3600
        z = lambda x: D.datetime.fromtimestamp(x, D.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"); aus = []; o = 0
        while True:
            r = self.hole("events/", date_from=z(ab), date_to=z(ab + 86399), limit=200, offset=o); x = r.get("results") or []
            aus += [s for s in map(lies, x) if s]; o += len(x)
            if not x or not r.get("next") or o >= 1000: return aus

    def live(self): return [s for s in map(lies, self.hole("events/live/", limit=200).get("events") or []) if s]

    def statistik(self, s):
        """Schüsse, Ecken, Karten usw. zum Spiel dazuholen."""
        x = self.hole(f"events/{s.id}/stats/").get("stats") or {}
        for t, k in ((s.heim, "home"), (s.gast, "away")):
            w = lambda n: (x.get(k) or {}).get(n) or 0
            t.schuesse, t.aufs_tor, t.ecken, t.fouls, t.gelb, t.rot = (int(w(n)) for n in ("total_shots", "shots_on_target", "corner_kicks", "fouls", "yellow_cards", "red_cards")); t.ball = float(w("ball_possession"))
        if s.heim.rot + s.gast.rot:
            for e in self.hole(f"events/{s.id}/incidents/").get("incidents") or []:
                if e.get("type") == "card" and "red" in (e.get("card_type") or "").lower() and not e.get("rescinded"): s.rote.append((60 * int(e.get("minute") or 0), "h" if e.get("is_home") else "a"))
        s.voll = True; return s

    def einzel(self, id_):
        s = lies(self.hole(f"events/{id_}/"), alle=True)
        return self.statistik(s) if s and s.phase != "vor" else s

    def ausfaelle(self, s):
        """Team-ID -> Namen der Verletzten und Gesperrten"""
        u = self.hole(f"events/{s.id}/lineups/").get("unavailable_players") or {}
        return {t.id: [p["name"] for p in u.get(k) or [] if p.get("status") in ("injured", "suspended", "missing")] for t, k in ((s.heim, "home"), (s.gast, "away"))}

    def quoten(self, id_):
        """Durchschnittsquoten der Anbieter. Nur vor Anpfiff brauchbar: im Spiel hinken sie hinterher."""
        q = self.hole(f"events/{id_}/odds/").get("odds") or {}
        if not (q.get("home_win") and q.get("over_25_goals")): return {}
        return {"vor_heim": q["home_win"], "vor_remis": q.get("draw"), "vor_gast": q.get("away_win"), "vor_linie": 2.5, "vor_ueber": q["over_25_goals"], "vor_unter": q.get("under_25_goals"), "vor_beide": q.get("btts_yes")}


def lies(x, alle=False):
    """Antwort -> Spiel. None für Ligen, die der Bot nicht kennt (außer alle=True)."""
    slug = LIGA.get(x.get("league_id"), "")
    if not slug and not alle: return None
    st, per = x.get("status") or "", x.get("period") or ""
    phase = PHASE.get(per if st == "inprogress" else st, "unterbrochen")
    h, a = (Team(str(x.get(f"{k}_team_id")), x.get(f"{k}_team") or "?", f"{BASIS}/img/team/{x.get(f'{k}_team_id')}/", int(x.get(f"{k}_score") or 0)) for k in ("home", "away"))
    s = Spiel(str(x["id"]), str(x.get("league_id")), x.get("league_name") or slug, iso(x["event_date"]), phase, int(x.get("current_minute") or (90 if phase == "ende" else 45 if phase == "pause" else 0)), h, a,
              runde=" ".join(x.get(k) or "" for k in ("round_name", "stage_name")).strip(), kuerzel=slug, geholt=time.time())
    if x.get("last_updated") and s.laeuft: s.alter = time.time() - iso(x["last_updated"])
    # Der Anbieter liefert immer den Stand nach 90 Minuten; Tore der Verlängerung stehen getrennt
    if phase == "verl" or st == "aet" or x.get("extra_time_score") or x.get("penalty_shootout"): s.nach90 = (h.tore, a.tore)
    # Tore je Halbzeit: für "Tor in Halbzeit 1" reicht der Halbzeitstand
    for w, t, k in (("h", h, "home_score_ht"), ("a", a, "away_score_ht")):
        n = t.tore if phase in ("hz1", "pause") or x.get(k) is None else min(t.tore, int(x[k]))
        s.tore += [(2700, w)] * n + [(2760, w)] * (t.tore - n)
    if phase not in ("vor", "hz1", "pause") and x.get("home_score_ht") is None: s.tore = [] if s.summe else s.tore      # Halbzeitstand unbekannt -> nicht raten
    s.tore.sort(); return s

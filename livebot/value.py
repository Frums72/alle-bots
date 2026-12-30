"""Value finden: Quoten vieler Anbieter vergleichen (the-odds-api.com, ODDS_API_KEY bei Railway).

Fairer Preis: der schärfste Anbieter ohne seine Marge, sonst der Mittelwert aller. Value ist da, wenn die
ZWEITBESTE Quote darüber liegt: so zählt kein einzelner Ausreißer und die Quote ist wirklich zu bekommen.
Kostenlos sind 500 Punkte im Monat; ausgabe() verteilt sie auf die Tage.
"""
import calendar, datetime as D, os, statistics, time
import requests
from . import uhr
from .fussball import DatenFehler
from .regeln import Tipp, de
from .wissen import aehnlich

LIGA = {"ger.1": "soccer_germany_bundesliga", "eng.1": "soccer_epl", "esp.1": "soccer_spain_la_liga", "ita.1": "soccer_italy_serie_a", "fra.1": "soccer_france_ligue_one", "uefa.champions": "soccer_uefa_champs_league",
        "uefa.europa": "soccer_uefa_europa_league", "uefa.europa.conf": "soccer_uefa_europa_conference_league", "ger.2": "soccer_germany_bundesliga2", "ger.dfb_pokal": "soccer_germany_dfb_pokal", "eng.2": "soccer_efl_champ", "eng.fa": "soccer_fa_cup",
        "ned.1": "soccer_netherlands_eredivisie", "por.1": "soccer_portugal_primeira_liga", "tur.1": "soccer_turkey_super_league", "bel.1": "soccer_belgium_first_div", "eng.3": "soccer_england_league1", "eng.4": "soccer_england_league2",
        "sco.1": "soccer_spl", "esp.2": "soccer_spain_segunda_division", "ita.2": "soccer_italy_serie_b", "fra.2": "soccer_france_ligue_two", "gre.1": "soccer_greece_super_league", "aut.1": "soccer_austria_bundesliga", "sui.1": "soccer_switzerland_superleague",
        "den.1": "soccer_denmark_superliga", "aus.1": "soccer_australia_aleague", "swe.1": "soccer_sweden_allsvenskan", "nor.1": "soccer_norway_eliteserien", "usa.1": "soccer_usa_mls", "bra.1": "soccer_brazil_campeonato", "arg.1": "soccer_argentina_primera_division", "mex.1": "soccer_mexico_ligamx"}
SCHARF = "pinnacle"; BOERSE = ("betfair", "matchbook", "smarkets", "sx_bet", "betopenly", "novig", "prophetx", "polymarket", "kalshi")
AB, HOECHSTENS = 1.02, 1.15       # darüber stimmt meist etwas nicht (alte Quote, falsches Spiel)


def fair(quoten):
    """Marge herausrechnen (Potenz-Verfahren: Außenseitern wird mehr abgezogen)."""
    lo, hi = .5, 3.0
    for _ in range(50):
        k = (lo + hi) / 2
        lo, hi = (k, hi) if sum((1 / q) ** k for q in quoten) > 1 else (lo, k)
    return [(1 / q) ** lo for q in quoten]


def _zeit(t): return D.datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp()


def preise(ev, max_alter):
    """{(Markt, Linie): {Anbieter: [Quoten in fester Reihenfolge]}}, nur frische"""
    aus = {}; alle = [(b["key"], m, _zeit(m.get("last_update") or b["last_update"])) for b in ev.get("bookmakers") or [] for m in b.get("markets") or []]
    neu = max((z for *_, z in alle), default=0)
    for b, m, z in alle:
        if neu - z > max_alter: continue
        q = {}
        for o in m["outcomes"]: q.setdefault(o.get("point"), {})[o["name"]] = float(o["price"])
        for linie, w in q.items():
            namen = (ev["home_team"], "Draw", ev["away_team"]) if m["key"] == "h2h" else ("Over", "Under") if m["key"] == "totals" else ()
            if namen and all(w.get(n, 0) > 1 for n in namen): aus.setdefault((m["key"], linie), {})[b] = [w[n] for n in namen]
    return aus


def bewerte(ev, max_alter=1200):
    """[(Markt, Linie, Seite 0/1/2, faire Chance, zweitbeste Quote, scharf?)]"""
    aus = []
    for (m, l), b in preise(ev, max_alter).items():
        spiel = {k: q for k, q in b.items() if k != SCHARF and not k.startswith(BOERSE)}
        if len(spiel) < 4: continue
        if SCHARF in b: f = fair(b[SCHARF])
        else: f = [statistics.median(z) for z in zip(*(fair(q) for q in spiel.values()))]; g = sum(f); f = [x / g for x in f]
        for i, p in enumerate(f): aus.append((m, l, i, p, sorted((q[i] for q in spiel.values()), reverse=True)[1], SCHARF in b))
    return aus


def passend(liste, s):
    """Dasselbe Spiel beim anderen Anbieter finden (Anstoß und beide Namen)."""
    k = [(*sorted((aehnlich(e["home_team"], s.heim.name), aehnlich(e["away_team"], s.gast.name))), e) for e in liste if abs(_zeit(e["commence_time"]) - s.start) < 2 * 3600]
    u, o, e = max(k, key=lambda x: x[:2], default=(0, 0, None))
    if u >= .72: return e
    # Spitzname ("Hearts"): genau ein Spiel hat denselben anderen Verein zur selben Zeit
    k = [x for x in k if x[1] == 1 and x[0] >= .35 and abs(_zeit(x[2]["commence_time"]) - s.start) < 900]
    return k[0][2] if len(k) == 1 else None


class Value:
    def __init__(self, db): self.db = db; self.lager = {}; self.gesperrt = 0

    def an(self): return bool(os.environ.get("ODDS_API_KEY", "").strip()) and time.time() >= self.gesperrt

    def pruefe(self):
        """Beim Start: Ist der Schlüssel gültig, wie viele Punkte sind da? Kostet nichts."""
        if not self.an(): print("[Value] kein ODDS_API_KEY, Quotenvergleich aus"); return
        try: r = requests.get("https://api.the-odds-api.com/v4/sports", params={"apiKey": os.environ["ODDS_API_KEY"].strip()}, timeout=20)
        except requests.RequestException as e: print(f"[Value] nicht erreichbar: {type(e).__name__}"); return
        if r.status_code != 200:
            self.gesperrt = time.time() + 6 * 3600
            try: code = r.json().get("error_code", "")
            except ValueError: code = ""
            print(f"[Value] Schlüssel abgelehnt: HTTP {r.status_code} {code}"); return
        da = {x["key"] for x in r.json()}; rest = r.headers.get("x-requests-remaining", "?")
        try: m = self.db.merker("odds") or {}; tag = uhr.de(time.time()).strftime("%Y-%m-%d"); self.db.merke("odds", {"tag": tag, "rest": int(float(rest)), "weg": m.get("weg", 0) if m.get("tag") == tag else 0})
        except ValueError: pass
        print(f"[Value] Schlüssel ok, noch {rest} Punkte im Monat, {sum(v in da for v in LIGA.values())} von {len(LIGA)} Ligen gerade verfügbar")

    def ausgabe(self, jetzt):
        """Wie viele Punkte sind heute noch übrig?"""
        d = uhr.de(jetzt); m = self.db.merker("odds") or {}; tag = d.strftime("%Y-%m-%d")
        rest = m.get("rest", 500) if m.get("tag", "")[:7] == tag[:7] else 500; weg = m.get("weg", 0) if m.get("tag") == tag else 0
        return min(rest, (rest + weg) / (calendar.monthrange(d.year, d.month)[1] - d.day + 1) - weg)

    def hole(self, k, jetzt, maerkte="h2h,totals"):
        """Alle Spiele einer Liga mit den Quoten der Anbieter. Der Schlüssel steht in der Adresse, deshalb wird die nie geloggt."""
        try: r = requests.get(f"https://api.the-odds-api.com/v4/sports/{LIGA[k]}/odds", params={"apiKey": os.environ.get("ODDS_API_KEY", "").strip(), "regions": "eu", "markets": maerkte, "oddsFormat": "decimal"}, timeout=20)
        except requests.RequestException as e: raise DatenFehler(f"Quotenvergleich: {type(e).__name__}")
        tag = uhr.de(jetzt).strftime("%Y-%m-%d"); m = self.db.merker("odds") or {}
        try: rest = int(float(r.headers["x-requests-remaining"])); kosten = int(float(r.headers.get("x-requests-last", 0)))
        except (KeyError, ValueError): rest, kosten = None, 0
        if rest is not None: self.db.merke("odds", {"tag": tag, "rest": rest, "weg": (m.get("weg", 0) if m.get("tag") == tag else 0) + kosten})
        if r.status_code != 200:
            try: code = r.json().get("error_code", "")
            except ValueError: code = ""
            if r.status_code in (401, 403, 429): self.gesperrt = time.time() + (60 if r.status_code == 429 else 6 * 3600)
            raise DatenFehler(f"Quotenvergleich {k}: HTTP {r.status_code} {code}")
        x = r.json()
        print(f"[Value] {k}: {len(x)} Spiele, {max((len(e.get('bookmakers') or []) for e in x), default=0)} Anbieter, noch {rest} Punkte im Monat"); return x

    def liga(self, k, jetzt, alter=1200, neu=True):
        x = self.lager.get(k)
        if x and jetzt - x[0] < alter: return x[1]
        if not neu or not self.an() or k not in LIGA or self.ausgabe(jetzt) < 2: return None
        self.lager[k] = (jetzt, []); self.lager[k] = (jetzt, self.hole(k, jetzt)); return self.lager[k][1]

    def tipps(self, s, liste, ab=AB):
        """Spielbare Tipps eines Spiels mit Value, bester zuerst."""
        e = passend(liste or [], s); aus = []
        for m, l, i, p, q, scharf in bewerte(e) if e else []:
            ev = p * q
            if not (1.45 <= q <= 3.2 and p >= .33 and ab + (0 if scharf else .01) <= ev <= HOECHSTENS): continue
            if m == "h2h":
                if i == 1: continue
                t = Tipp("value", "sieg", 0, "hxa"[i], f"Sieg {(s.heim if i == 0 else s.gast).name}", p, quote=q)
            else:
                if l is None or l % 1 != .5: continue
                t = Tipp("value", "ueber" if i == 0 else "unter", l, "", f"{'Über' if i == 0 else 'Unter'} {de(l)} Tore", p, quote=q)
            aus.append(t)
        return sorted(aus, key=lambda t: -(t.chance * t.quote + .05 * t.chance))

    def bericht(self, s, liste):
        """Kurz fürs Log: gefunden? beste Value (Quote mal Chance)?"""
        e = passend(liste, s); b = bewerte(e) if e else []
        if not b: return f"{s.heim.name}-{s.gast.name} " + ("keine Quoten" if e else "NICHT GEFUNDEN")
        m, l, i, p, q, scharf = max(b, key=lambda x: x[3] * x[4])
        return f"{s.heim.name}-{s.gast.name} {p * q:.3f} ({'1X2'[i] if m == 'h2h' else ('Über ', 'Unter ')[i] + str(l)} @ {q:.2f}, fair {1 / p:.2f}{'' if scharf else ', Mittelwert'})"

    def live_quote(self, s, t, jetzt):
        """Echte Live-Quote für 'Über x Tore'. None, wenn es keine passende gibt."""
        if t.markt != "ueber" or s.kuerzel not in LIGA or not self.an() or self.ausgabe(jetzt) < (4 if uhr.de(jetzt).hour < 18 else 1): return None      # nachmittags Punkte für die Vorschau aufheben
        e = passend(self.hole(s.kuerzel, jetzt, "totals"), s)
        b = preise(e, 180).get(("totals", t.linie), {}) if e else {}
        q = sorted((x[0] for k, x in b.items() if not k.startswith(BOERSE)), reverse=True)
        if len(q) < 3 or q[1] * t.chance > 1.25: return None      # so viel zu gut: Quote ist vermutlich noch vom Stand vor dem Tor
        return q[1]

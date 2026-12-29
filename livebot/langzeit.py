"""Langzeitwetten: spielt die Rest-Saison tausendfach durch (Meister, Top 4, Abstieg, Torschützenkönig)."""
import datetime as D, json, time
from . import espn, modell as M

# nur Ligen mit normaler Tabelle (Hin- und Rückrunde, keine Play-offs um den Titel): Plätze oben, direkte Absteiger
LIGEN = {"ger.1": (4, 2), "eng.1": (4, 3), "esp.1": (4, 3), "ita.1": (4, 3), "fra.1": (3, 2), "ned.1": (2, 2), "por.1": (2, 2), "tur.1": (2, 3), "ger.2": (2, 2)}
UNSICHER = 0.06          # so stark kann sich eine Teamstärke bis Saisonende noch ändern (an 2025/26 geprüft)
LAEUFE = 20000


def simuliere(punkte, diff, rest, laeufe=LAEUFE, unsicher=UNSICHER, seed=1):
    """punkte/diff: Team -> Wert; rest: [(heim, gast, tore_h, tore_a)]. Gibt (teams, Platz je Lauf, Tore je Team und Lauf) zurück."""
    import numpy as np
    r = np.random.default_rng(seed); teams = list(punkte); ix = {t: i for i, t in enumerate(teams)}; n = len(teams)
    P = np.tile(np.array([punkte[t] for t in teams], float), (laeufe, 1)); G = np.tile(np.array([diff[t] for t in teams], float), (laeufe, 1)); T = np.zeros((laeufe, n))
    an = np.exp(r.normal(0, unsicher, (laeufe, n))); ab = np.exp(r.normal(0, unsicher, (laeufe, n)))
    for h, a, mh, ma in rest:
        i, j = ix[h], ix[a]; x = r.poisson(mh * an[:, i] * ab[:, j]); y = r.poisson(ma * an[:, j] * ab[:, i])
        P[:, i] += 3 * (x > y) + (x == y); P[:, j] += 3 * (y > x) + (x == y); G[:, i] += x - y; G[:, j] += y - x; T[:, i] += x; T[:, j] += y
    wert = P * 1e4 + G * 10 + r.random((laeufe, n))
    platz = (-wert).argsort(1).argsort(1) + 1
    return teams, platz, T


def torjaeger(liste, team_tore_bisher, teams, T, seed=2):
    """liste: [(id, name, team, tore, spiele)] -> {id: Chance auf die Torjägerkanone}. Geteilte Kanone zählt anteilig."""
    import numpy as np
    r = np.random.default_rng(seed); ix = {t: i for i, t in enumerate(teams)}; n = T.shape[0]; ids, W = [], []
    for pid, _, team, tore, sp in liste:
        if team not in ix or not team_tore_bisher.get(team): continue
        # Anteil an den Team-Toren, zur Mitte gezogen (Serien reißen), Ausfälle durch Verletzung/Rotation eingerechnet
        anteil = (tore + 2) / (team_tore_bisher[team] + 10)
        ids.append(pid); W.append(tore + r.poisson(T[:, ix[team]] * min(.6, anteil) * r.beta(6, 1.2, n)))
    if not ids: return {}
    W = np.array(W); mx = W.max(0); sieger = W == mx
    return {i: float(p) for i, p in zip(ids, (sieger / sieger.sum(0)).mean(1))}


def schuetzen(kuerzel):
    d = espn.hole(f"{espn.BASIS}/{kuerzel}/statistics")
    for s in d.get("stats", []):
        if s.get("name") != "goalsLeaders": continue
        aus = []
        for x in s.get("leaders", [])[:25]:
            a = x["athlete"]; st = {y.get("name"): y.get("value") for y in a.get("statistics", [])}
            t = x.get("team") or a.get("team") or {}
            sp = st.get("appearances") or x.get("shortDisplayValue", "M: 0").split(",")[0].replace("M:", "").strip()
            aus.append((str(a["id"]), a["displayName"], str(t.get("id", "")), int(x["value"]), int(float(sp or 0))))
        return aus
    return []


def monate(jetzt, n=8):
    d = D.datetime.fromtimestamp(jetzt, D.timezone.utc); j, m = d.year, d.month
    for _ in range(n):
        yield f"{j}{m:02d}"; m += 1
        if m > 12: j, m = j + 1, 1


def rechne(wissen, kuerzel, jetzt=None, laeufe=LAEUFE):
    """Alle Chancen einer Liga oder None, wenn Saison zu früh/zu spät ist oder Daten fehlen."""
    jetzt = jetzt or time.time()
    d = espn.hole(f"{espn.TABELLE}/{kuerzel}/standings"); g = d.get("children", [])
    if len(g) != 1: return None
    pkt, diff, gesp, tore, namen, logos = {}, {}, {}, {}, {}, {}
    for e in g[0]["standings"]["entries"]:
        w = {x.get("name"): x.get("value") or 0 for x in e["stats"]}; t = e["team"]; i = str(t["id"])
        pkt[i], diff[i], gesp[i], tore[i] = int(w["points"]), int(w["pointDifferential"]), int(w["gamesPlayed"]), int(w["pointsFor"])
        namen[i] = t.get("displayName", "?"); logos[i] = ((t.get("logos") or [{}])[0]).get("href", "")
    n = len(pkt); soll = n * (n - 1); rest = []; saison = d.get("children")[0]["standings"].get("season")
    for m in monate(jetzt):
        for s in espn.spiele(kuerzel, m):
            if s.phase == "vor" and s.heim.id in pkt and s.gast.id in pkt and s.start > jetzt - 7200: rest.append((s.heim.id, s.gast.id, *wissen.erwartung(s)[:2]))
    gespielt = sum(gesp.values()) / 2
    # Spielplan muss (fast) vollständig sein, sonst stimmt die Rechnung nicht
    if abs(gespielt + len(rest) - soll) > max(3, .02 * soll):
        print(f"[Langzeit] {kuerzel}: Spielplan unvollständig ({gespielt:.0f} + {len(rest)} statt {soll})")
        return dict(fertig=False, saison=saison, grund=f"Spielplan unvollständig: {gespielt:.0f} + {len(rest)} statt {soll}")
    teams, platz, T = simuliere(pkt, diff, rest, laeufe)
    oben, unten = LIGEN[kuerzel]; s = schuetzen(kuerzel); tj = torjaeger(s, tore, teams, T)
    return dict(fertig=not rest and gespielt >= soll, anteil=gespielt / soll, saison=saison, oben=oben, unten=unten, namen=namen, logos=logos, punkte=pkt, spiele=gesp,
                meister={t: float((platz[:, i] == 1).mean()) for i, t in enumerate(teams)},
                top={t: float((platz[:, i] <= oben).mean()) for i, t in enumerate(teams)},
                abstieg={t: float((platz[:, i] > n - unten).mean()) for i, t in enumerate(teams)},
                torjaeger=tj, schuetzen={x[0]: x for x in s}, platz={t: 1 + sum((pkt[u], diff[u]) > (pkt[t], diff[t]) for u in teams) for t in teams})

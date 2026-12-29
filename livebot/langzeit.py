"""Langzeitwetten: spielt die Rest-Saison tausendfach durch (Meister, Top 4, Abstieg, Torschützenkönig)."""
from . import fdorg

# nur Ligen mit normaler Tabelle (Hin- und Rückrunde, keine Play-offs um den Titel): Plätze oben, direkte Absteiger
LIGEN = {k: v for k, v in fdorg.ZONEN.items() if k not in ("eng.2", "bra.1")}          # dort entscheiden Play-offs bzw. läuft das Jahr anders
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


def rechne(wissen, kuerzel, laeufe=LAEUFE):
    """Alle Chancen einer Liga; None, wenn Daten fehlen."""
    if not wissen.plan.get(kuerzel): return None
    g = fdorg.tabelle(kuerzel)
    if len(g) != 1: return None
    g = {x["id"]: x for x in g[0]}; n = len(g); soll = n * (n - 1)
    rest = [(s.heim.id, s.gast.id, *wissen.erwartung(s)[:2]) for s in wissen.plan[kuerzel] if s.phase not in ("ende", "abgesagt") and s.heim.id in g and s.gast.id in g]
    gespielt = sum(x["spiele"] for x in g.values()) / 2; saison = wissen.jahr.get(kuerzel, "")
    # Spielplan muss (fast) vollständig sein, sonst stimmt die Rechnung nicht
    if abs(gespielt + len(rest) - soll) > max(3, .02 * soll):
        print(f"[Langzeit] {kuerzel}: Spielplan unvollständig ({gespielt:.0f} + {len(rest)} statt {soll})"); return dict(fertig=False, saison=saison)
    teams, platz, T = simuliere({i: x["punkte"] for i, x in g.items()}, {i: x["diff"] for i, x in g.items()}, rest, laeufe)
    oben, unten = LIGEN[kuerzel]; s = wissen.schuetzen.get(kuerzel, []); f = lambda k: {i: x[k] for i, x in g.items()}
    p = lambda b: {t: float(b[:, i].mean()) for i, t in enumerate(teams)}
    return dict(fertig=not rest and gespielt >= soll, anteil=gespielt / soll, saison=saison, oben=oben, unten=unten, namen=f("name"), logos=f("logo"), punkte=f("punkte"), platz=f("platz"),
                meister=p(platz == 1), top=p(platz <= oben), abstieg=p(platz > n - unten), torjaeger=torjaeger(s, f("tore"), teams, T), schuetzen={x[0]: x for x in s})

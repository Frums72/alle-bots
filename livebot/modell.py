"""Wahrscheinlichkeits-Modell.

Vor dem Spiel:  Teamstärke aus letzten Spielen (Tore + Schüsse, Neueres zählt mehr),
                mit der Buchmacherquote gemischt.
Live:           Poisson-Modell für die restlichen Tore / Ecken / Karten.
Alle Gewichte stehen in modell.json und wurden mit training/trainieren.py an
echten vergangenen Spielen bestimmt - nicht von Hand geraten.
"""
import json, math, os

with open(os.path.join(os.path.dirname(__file__), "modell.json"), encoding="utf-8") as f:
    GEWICHTE = json.load(f)

HALBWERT_TAGE = 180
PRIOR_SPIELE = 12
SCHUSS_ANTEIL = 0.5
MARKT_ANTEIL = 0.8


def poisson(m, k):
    return math.exp(-m) * m ** k / math.factorial(k)


def p_mehr_als(m, linie):
    """P(X > linie) für eine halbe Linie, z.B. 2.5."""
    k = math.floor(linie)
    if k < 0:
        return 1.0
    return max(0.0, 1 - sum(poisson(m, i) for i in range(k + 1)))


def logit(p):
    p = min(max(p, 1e-6), 1 - 1e-6)
    return math.log(p / (1 - p))


def sigmoid(z):
    return 1 / (1 + math.exp(-z))


def verdiente_tore(tore, schuesse, aufs_tor, daten_da=True):
    """Mischung aus echten Toren und dem, was die Schüsse hergeben."""
    if not daten_da:
        return float(tore)
    x = 0.24 * aufs_tor + 0.035 * max(0, schuesse - aufs_tor)
    return (1 - SCHUSS_ANTEIL) * tore + SCHUSS_ANTEIL * x


def staerke(spiele, jetzt_tag):
    """spiele: Liste (tag, tore_fuer, tore_gegen, erwartet_fuer, erwartet_gegen).
    Gibt (Angriff, Abwehr, Gewicht) zurück; 1.0 = Liga-Durchschnitt."""
    a = d = w = 0.0
    for tag, tf, tg, ef, eg in spiele[-30:]:
        k = 0.5 ** (max(0, jetzt_tag - tag) / HALBWERT_TAGE)
        w += k
        a += k * tf / ef
        d += k * tg / eg
    return (a + PRIOR_SPIELE) / (w + PRIOR_SPIELE), (d + PRIOR_SPIELE) / (w + PRIOR_SPIELE), w


def ergebnis_matrix(mh, ma, n=10):
    h = [poisson(mh, i) for i in range(n + 1)]
    a = [poisson(ma, i) for i in range(n + 1)]
    return [[x * y for y in a] for x in h]


def p_1x2(mh, ma, vor_h=0, vor_a=0):
    s = u = n = 0.0
    for i, r in enumerate(ergebnis_matrix(mh, ma)):
        for j, p in enumerate(r):
            d = i + vor_h - j - vor_a
            if d > 0:
                s += p
            elif d == 0:
                u += p
            else:
                n += p
    t = s + u + n
    return s / t, u / t, n / t


def markt_erwartung(p_ueber25, p_heim, p_aus):
    """Tor-Erwartung (Heim, Auswärts), die zu den fairen Quoten passt."""
    lo, hi = 0.4, 7.0
    for _ in range(40):
        m = (lo + hi) / 2
        lo, hi = (m, hi) if p_mehr_als(m, 2.5) < p_ueber25 else (lo, m)
    ges = (lo + hi) / 2
    ziel, lo, hi = p_heim - p_aus, 0.03, 0.97
    for _ in range(24):
        x = (lo + hi) / 2
        s, _u, n = p_1x2(ges * x, ges * (1 - x))
        lo, hi = (x, hi) if s - n < ziel else (lo, x)
    x = (lo + hi) / 2
    return ges * x, ges * (1 - x)


def mische(modell_h, modell_a, markt):
    """Geometrisches Mittel; der Markt zählt mehr, weil er im Test genauer war."""
    if not markt:
        return modell_h, modell_a
    w = MARKT_ANTEIL
    return (modell_h ** (1 - w) * markt[0] ** w, modell_a ** (1 - w) * markt[1] ** w)


# ── Live ────────────────────────────────────────────────────────────────
def _stufe(minute):
    return min(80, max(0, minute // 5 * 5))


def _minuten_wert(tab, minute):
    """Zwischen den 5-Minuten-Stützstellen geradlinig verbinden."""
    if minute >= 80:
        # nach Minute 80 mit der Restzeit (inkl. rund 5 Min. Nachspielzeit) kürzen
        return tab["80"] + math.log(max(0.12, (95 - min(minute, 94)) / 15))
    u = _stufe(minute)
    o = min(80, u + 5)
    t = (minute - u) / 5
    return tab[str(u)] * (1 - t) + tab[str(o)] * t


def merkmale_tore(l_eig, l_geg, minute, tore_diff, sot_eig, sch_eig, rot_diff, hat_stats):
    """Merkmale für die restlichen Tore EINES Teams (diff = eigene minus gegnerische)."""
    anteil = max(5, min(minute, 90)) / 90
    x = {"l_eig": math.log(max(0.15, l_eig)), "l_geg": math.log(max(0.15, l_geg)),
         "vorn1": float(tore_diff == 1), "vorn2": float(tore_diff >= 2),
         "hinten1": float(tore_diff == -1), "hinten2": float(tore_diff <= -2),
         "rot": float(max(-2, min(2, rot_diff)))}
    erw = l_eig * 2.6 * anteil          # grober Startwert, das Gewicht wird gelernt
    x["druck"] = math.log((sot_eig + 0.35 * (sch_eig - sot_eig) + 2) / (erw * 1.6 + 2)) if hat_stats else 0.0
    return x


def _mu(teil, minute, x):
    g = GEWICHTE[teil]
    return math.exp(_minuten_wert(g["minute"], minute) + sum(g["w"][k] * v for k, v in x.items()))


def rest_tore(l_h, l_a, minute, th, ta, st, rot_h=0, rot_a=0):
    """Erwartete restliche Tore (Heim, Auswärts). st = dict(sot_h, sch_h, sot_a, sch_a) oder None."""
    s = st or {}
    xh = merkmale_tore(l_h, l_a, minute, th - ta, s.get("sot_h", 0), s.get("sch_h", 0), rot_h - rot_a, bool(st))
    xa = merkmale_tore(l_a, l_h, minute, ta - th, s.get("sot_a", 0), s.get("sch_a", 0), rot_a - rot_h, bool(st))
    return _mu("tore", minute, xh), _mu("tore", minute, xa)


def rest_tore_hz1(l_h, l_a, minute, th, ta, st, rot_h=0, rot_a=0):
    """Erwartete restliche Tore bis zur Halbzeit (beide Teams zusammen), Minute 5-40."""
    s = st or {}
    return (_mu("hz1", minute, merkmale_tore(l_h, l_a, minute, th - ta, s.get("sot_h", 0), s.get("sch_h", 0), rot_h - rot_a, bool(st)))
            + _mu("hz1", minute, merkmale_tore(l_a, l_h, minute, ta - th, s.get("sot_a", 0), s.get("sch_a", 0), rot_a - rot_h, bool(st))))


def p_hz1(mu):
    """Hohe Halbzeit-1-Werte lagen im Test etwas zu hoch und werden deshalb gestaucht."""
    p = p_mehr_als(mu, 0.5)
    return p if p <= 0.62 else 0.62 + 0.4 * (p - 0.62)


def merkmale_ecken(erw_ecken, minute, bisher, abstand, schuesse):
    anteil = max(5, min(minute, 90)) / 90
    return {"erw": math.log(max(4, erw_ecken)),
            "tempo": math.log((bisher + 3) / (erw_ecken * anteil + 3)),
            "knapp": float(abstand <= 1), "klar": float(abstand >= 3),
            "sch": math.log((schuesse + 5) / (25 * anteil + 5))}


def rest_ecken(erw_ecken, minute, bisher, abstand, schuesse):
    return _mu("ecken", minute, merkmale_ecken(erw_ecken, minute, bisher, abstand, schuesse))


def merkmale_karten(erw_karten, minute, bisher, abstand, fouls):
    anteil = max(5, min(minute, 90)) / 90
    return {"erw": math.log(max(1.5, erw_karten)),
            "tempo": math.log((bisher + 1.5) / (erw_karten * anteil + 1.5)),
            "knapp": float(abstand <= 1), "klar": float(abstand >= 3),
            "fouls": math.log((fouls + 5) / (24 * anteil + 5))}


def rest_karten(erw_karten, minute, bisher, abstand, fouls):
    return _mu("karten", minute, merkmale_karten(erw_karten, minute, bisher, abstand, fouls))


def p_mehr_als_breit(mu, linie, art):
    """Wie p_mehr_als, aber mit etwas mehr Streuung (Ecken/Karten schwanken stärker)."""
    r = GEWICHTE[art].get("streuung")
    if not r:
        return p_mehr_als(mu, linie)
    k = math.floor(linie)
    if k < 0:
        return 1.0
    s = 0.0
    for i in range(k + 1):
        s += math.exp(math.lgamma(i + r) - math.lgamma(r) - math.lgamma(i + 1)
                      + r * math.log(r / (r + mu)) + i * math.log(mu / (r + mu)))
    return max(0.0, 1 - s)

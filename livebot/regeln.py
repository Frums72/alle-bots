"""Wann wird getippt? Jede Regel liefert höchstens einen Tipp pro Spiel.

Angegebene Chancen kommen immer aus dem Modell. MIN/MAX: unter MIN ist der Tipp zu
unsicher, über MAX ist die Quote erfahrungsgemäß zu klein, um sinnvoll zu spielen.
"""
from dataclasses import dataclass, field
from . import modell as M

ARTEN = {  # Kürzel: (Name in der Statistik, Kanal)
    "torwart":  ("0:0-Alarm", "LIVE"), "torflut": ("Torflut", "LIVE"), "tore": ("Tore 2. Halbzeit", "LIVE"), "comeback": ("Comeback", "LIVE"),
    "druck":    ("Druckphase", "LIVE"), "ecken": ("Ecken", "LIVE"), "karten": ("Karten", "LIVE"), "rotkarte": ("Überzahl", "LIVE"), "hz1tore": ("Tor in Halbzeit 1", "LIVE"),
    "vztore":   ("Vor dem Spiel", "SCHEINE"), "tagestipp": ("Tipp des Tages", "SCHEINE"),
    "lz_meister": ("Langzeit", "LANGZEIT"), "lz_top": ("Langzeit", "LANGZEIT"), "lz_abstieg": ("Langzeit", "LANGZEIT"), "lz_torjaeger": ("Langzeit", "LANGZEIT"),
}
MAX = 0.84


@dataclass
class Tipp:
    art: str
    markt: str                 # ueber|unter|team|ecken_ueber|ecken_unter|karten_ueber|karten_unter|hz1|sieg|beide
    linie: float
    seite: str                 # h | a | ''
    text: str
    chance: float
    gruende: list = field(default_factory=list)
    quote: float = None
    anbieter: str = ""
    p_fuer: object = None      # Ecken/Karten: Funktion (Richtung, Linie) -> Chance

    @property
    def fair(self): return 1 / self.chance


def de(x, n=1): return f"{x:.{n}f}".replace(".", ",")


def _quote(s, t):
    q = s.quoten; p = "vor" if s.phase == "vor" else "live"
    w = None
    if t.markt in ("ueber", "unter") and q.get(f"{p}_linie") == t.linie:
        w = q.get(f"{p}_{t.markt}")
    if t.markt == "sieg":
        w = q.get(f"{p}_heim" if t.seite == "h" else f"{p}_gast")
    if t.markt == "beide" and p == "vor": w = q.get("vor_beide")
    if w:
        t.quote, t.anbieter = w, q.get("anbieter", "")
    return t


def beste_linie(f, start, mind, weiter=1.0):
    """Höchste Linie, deren Chance noch >= mind ist."""
    aus = None; l = start
    while True:
        p = f(l)
        if p < mind: return aus
        aus = (l, p); l += weiter


def stats(s):
    return {"sot_h": s.heim.aufs_tor, "sch_h": s.heim.schuesse, "sot_a": s.gast.aufs_tor, "sch_a": s.gast.schuesse} if s.hat_stats else None


def _schuesse(s): return f"Schüsse {s.heim.schuesse}:{s.gast.schuesse}, davon aufs Tor {s.heim.aufs_tor}:{s.gast.aufs_tor}"


def live(s, erw, ek):
    """Alle passenden Live-Tipps. erw = (Heim, Gast, sicher), ek = (Ecken, Karten, genug Daten)."""
    l_h, l_a, sicher = erw
    if not s.laeuft or not s.hat_stats or not sicher or s.minute < 10: return []
    mi = 45 if s.phase == "pause" else min(s.minute, 90); h, a = s.heim, s.gast; aus = []
    m_h, m_a = M.rest_tore(l_h, l_a, mi, h.tore, a.tore, stats(s), h.rot, a.rot); ges = m_h + m_a
    noch = f"Modell erwartet noch {de(ges)} Tore bis Abpfiff"
    vorher = f"Vor Anpfiff wurden {de(l_h + l_a)} Tore erwartet"
    ueber = lambda l: M.p_mehr_als(ges, l - s.summe)

    if s.summe == 0 and 25 <= mi <= 70:
        r = beste_linie(ueber, .5, .70)
        if r and h.aufs_tor + a.aufs_tor >= 3:
            aus.append(Tipp("torwart", "ueber", r[0], "", f"Über {de(r[0])} Tore" if r[0] > 1 else "Es fällt noch ein Tor (Über 0,5)", r[1], [_schuesse(s), noch, vorher]))
    if s.summe >= 3 and 20 <= mi <= 72:
        r = beste_linie(ueber, s.summe + .5, .66)
        if r: aus.append(Tipp("torflut", "ueber", r[0], "", f"Über {de(r[0])} Tore", r[1], [f"Schon {s.summe} Tore gefallen", _schuesse(s), noch]))
    if 1 <= s.summe <= 2 and 45 <= mi <= 68 and s.phase != "hz1":
        r = beste_linie(ueber, s.summe + .5, .70)
        if r: aus.append(Tipp("tore", "ueber", r[0], "", f"Über {de(r[0])} Tore", r[1], [_schuesse(s), noch, vorher]))

    for seite, t, g, mu in (("h", h, a, m_h), ("a", a, h, m_a)):
        p = M.p_mehr_als(mu, .5); druck = t.aufs_tor + .35 * (t.schuesse - t.aufs_tor); gegen = g.aufs_tor + .35 * (g.schuesse - g.aufs_tor)
        viel = druck >= 4 and druck >= 1.6 * gegen and t.ball >= 50
        gr = [f"{t.name}: {t.schuesse} Schüsse, {t.aufs_tor} aufs Tor, {t.ecken} Ecken, {round(t.ball)} % Ballbesitz", f"{g.name}: {g.schuesse} Schüsse, {g.aufs_tor} aufs Tor"]
        frisch_rot = [x for x, w in s.rote if (w == "h") == (seite == "a") and 0 <= mi * 60 - x <= 12 * 60]
        if frisch_rot and t.rot < g.rot and 15 <= mi <= 78 and p >= .60:
            aus.append(Tipp("rotkarte", "team", t.tore + .5, seite, f"{t.name} trifft noch", p, [f"{g.name} nur noch zu {11 - g.rot}. seit Minute {int(frisch_rot[-1] // 60)}"] + gr[:1]))
        elif t.tore == g.tore - 1 and 30 <= mi <= 75 and viel and p >= .66:
            aus.append(Tipp("comeback", "team", t.tore + .5, seite, f"{t.name} trifft noch", p, [f"{t.name} liegt knapp hinten, macht aber das Spiel"] + gr))
        elif t.tore >= g.tore - 2 and t.tore != g.tore - 1 and 20 <= mi <= 75 and viel and p >= .66:
            aus.append(Tipp("druck", "team", t.tore + .5, seite, f"{t.name} trifft noch", p, gr))

    if s.phase == "hz1" and 10 <= mi <= 30 and s.summe <= 2:
        p = M.p_hz1(M.rest_tore_hz1(l_h, l_a, mi, h.tore, a.tore, stats(s), h.rot, a.rot))
        if p >= .60: aus.append(Tipp("hz1tore", "hz1", s.summe + .5, "", f"Über {de(s.summe + .5)} Tore in Halbzeit 1", p, [_schuesse(s), vorher]))

    if ek[2] and 30 <= mi <= 72:
        ab = abs(h.tore - a.tore)
        for art, erwart, bisher, mu in (("ecken", ek[0], s.ecken, M.rest_ecken(ek[0], mi, s.ecken, ab, s.schuesse)),
                                        ("karten", ek[1], s.karten, M.rest_karten(ek[1], mi, s.karten, ab, h.fouls + a.fouls))):
            if bisher < (3 if art == "ecken" else 1): continue
            wort = "Ecken" if art == "ecken" else "Karten"
            wahl = []
            for k in range(0, 16):
                l = bisher + k + .5; p = M.p_mehr_als_breit(mu, l - bisher, art)
                wahl += [("ueber", l, p), ("unter", l, 1 - p)]
            wahl = [w for w in wahl if .70 <= w[2] <= .78]
            if not wahl: continue
            r, l, p = min(wahl, key=lambda w: abs(w[2] - .74))
            tempo = bisher / (max(1, erwart * mi / 90))
            # nur tippen, wenn das Spiel vom Üblichen abweicht - sonst ist es ein Allerwelts-Tipp
            if (r == "ueber" and tempo < 1.25) or (r == "unter" and tempo > .8): continue
            pf = lambda ri, li, mu=mu, b=bisher, art=art: (lambda x: x if ri == "ueber" else 1 - x)(M.p_mehr_als_breit(mu, li - b, art)) if li > b else 0
            aus.append(Tipp(art, f"{art}_{r}", l, "", f"{'Über' if r == 'ueber' else 'Unter'} {de(l)} {wort}", p,
                            [f"Bisher {bisher} {wort} ({(h.ecken if art == 'ecken' else h.gelb + h.rot)}:{(a.ecken if art == 'ecken' else a.gelb + a.rot)}), üblich wären im ganzen Spiel {de(erwart)}",
                             f"Modell erwartet noch {de(mu)}"] + ([_schuesse(s)] if art == "ecken" else [f"Fouls {h.fouls}:{a.fouls}"]), p_fuer=pf))
    return [_quote(s, t) for t in aus if t.chance <= MAX]


def vorher(s, erw):
    """Beste Tipps vor Anpfiff, stärkster zuerst."""
    l_h, l_a, sicher = erw
    if not sicher or s.phase != "vor": return []
    ges = l_h + l_a; aus = []
    basis = f"Modell erwartet {de(l_h)} : {de(l_a)} Tore"
    p = M.p_mehr_als(ges, 2.5)
    aus += [Tipp("vztore", "ueber", 2.5, "", "Über 2,5 Tore", p, [basis]), Tipp("vztore", "unter", 2.5, "", "Unter 2,5 Tore", 1 - p, [basis])]
    b = M.p_mehr_als(l_h, .5) * M.p_mehr_als(l_a, .5)
    aus.append(Tipp("vztore", "beide", .5, "", "Beide Teams treffen", b, [basis]))
    si, _, ni = M.p_1x2(l_h, l_a)
    aus += [Tipp("vztore", "sieg", 0, "h", f"Sieg {s.heim.name}", si, [basis]), Tipp("vztore", "sieg", 0, "a", f"Sieg {s.gast.name}", ni, [basis])]
    return sorted((_quote(s, t) for t in aus if .58 <= t.chance <= .75), key=lambda t: -t.chance)


def ohne_quote(tipps):
    """Scheine nur aus Ergebnissen, ohne Quote. Im Test über 4.000 Spiele: ab 64 % brauchbar, 3 Punkte zu optimistisch, 'Unter' schlecht."""
    aus = [t for t in tipps if t.markt != "unter" and t.chance >= .64]
    for t in aus: t.chance -= .03
    return aus


def mit_live_quote(t, q):
    """Setzt die echte Live-Quote. Ecken/Karten: nimmt die Linie, die der Anbieter wirklich hat. None = nicht wettbar oder zu niedrig."""
    if t.p_fuer:
        art, ri = t.markt.rsplit("_", 1); wahl = [(l, w, t.p_fuer(ri, l)) for (m, l, _), w in q.items() if m == t.markt]
        wahl = [x for x in wahl if .60 <= x[2] <= MAX and x[1] * x[2] >= .93 and x[1] >= 1.20]
        if not wahl: return None
        t.linie, t.quote, t.chance = max(wahl, key=lambda x: x[1] * x[2])
        t.text = f"{'Über' if ri == 'ueber' else 'Unter'} {de(t.linie)} {'Ecken' if art == 'ecken' else 'Karten'}"
        return t
    t.quote = q.get((t.markt, t.linie, t.seite))
    return t if t.quote and preis_ok(t) else None


def preis_ok(t):
    """Bekannte Quote deutlich unter dem fairen Preis? Dann lohnt sich der Tipp nicht."""
    return t.quote is None or (t.quote >= 1.20 and t.quote * t.chance >= .93)


# ── Auswertung ──────────────────────────────────────────────────────────
def tore_90(s):
    """Tore nach 90 Minuten (ohne Verlängerung und Elfmeterschießen)."""
    if s.nach90: return s.nach90[0], s.nach90[1], True
    if s.phase == "ende" and s.minute > 95 or s.phase == "verl":
        h = sum(1 for x, w in s.tore if w == "h" and x <= 5400); a = sum(1 for x, w in s.tore if w == "a" and x <= 5400)
        return h, a, True
    return s.heim.tore, s.gast.tore, False


def auswerten(markt, linie, seite, s):
    """True gewonnen, False verloren, None offen, 'storno' nicht wertbar."""
    if s.phase == "abgesagt": return "storno"
    if s.phase in ("vor", "unterbrochen"): return None
    h, a, lang = tore_90(s); fertig = s.phase in ("ende", "verl")
    if markt == "hz1":
        w = sum(1 for x, _ in s.tore if x <= 2700) if s.phase != "hz1" else s.summe
        if s.phase != "hz1" and len(s.tore) != s.summe and not lang: return None if not fertig else "storno"
        return True if w > linie else (False if s.phase != "hz1" else None)
    if markt in ("ueber", "unter", "team", "beide"):
        w = {"ueber": h + a, "unter": h + a, "team": h if seite == "h" else a, "beide": min(h, a)}[markt]
    elif markt == "sieg":
        return (h > a if seite == "h" else a > h) if fertig else None
    else:
        w = s.ecken if markt.startswith("ecken") else s.karten
        if lang or (fertig and not s.hat_stats): return "storno"      # ohne Statistik nie als verloren zählen
    if w > linie: return not markt.endswith("unter")
    return markt.endswith("unter") if fertig else None

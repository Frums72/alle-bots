"""Bilder für Discord: Spielstand mit echten Vereinswappen, Langzeit-Rangliste, Statistik-Tafel."""
import functools, io, os
import requests
from PIL import Image, ImageDraw, ImageFont

ORDNER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schrift")
W, H = 1200, 675
NACHT, KARTE, WEISS, GRAU = (13, 16, 23), (24, 29, 40), (245, 247, 250), (148, 158, 176)
ROT, GRUEN, GOLD = (235, 52, 62), (46, 204, 113), (255, 200, 60)


@functools.lru_cache(64)
def schrift(gr, fett=True): return ImageFont.truetype(os.path.join(ORDNER, f"BarlowCondensed-{'Bold' if fett else 'SemiBold'}.ttf"), gr)


@functools.lru_cache(300)
def _wappen(url):
    r = requests.get(url, timeout=10); r.raise_for_status()
    b = Image.open(io.BytesIO(r.content)).convert("RGBA"); return b.crop(b.getbbox() or (0, 0, *b.size))


def wappen(url, gr, name="?"):
    """Echtes Vereinswappen; ohne Internet ein Kreis mit Anfangsbuchstaben."""
    f = Image.new("RGBA", (gr, gr), (0, 0, 0, 0))
    try:
        if not url.startswith("https://") or url.endswith(".svg"): raise ValueError
        b = _wappen(url).copy(); k = gr / max(b.size); b = b.resize((max(1, int(b.width * k)), max(1, int(b.height * k))), Image.LANCZOS)
        f.paste(b, ((gr - b.width) // 2, (gr - b.height) // 2), b)
    except Exception:
        d = ImageDraw.Draw(f); d.ellipse((2, 2, gr - 2, gr - 2), fill=(60, 70, 92))
        d.text((gr / 2, gr / 2), "".join(x[0] for x in name.split()[:2]).upper(), font=schrift(gr // 2), fill=WEISS, anchor="mm")
    return f


@functools.lru_cache(300)
def hauptfarbe(url):
    """Kräftigste häufige Farbe im Wappen als Hex-Text."""
    try: b = _wappen(url).copy()
    except Exception: return ""
    b.thumbnail((60, 60)); z = {}
    for r, g, bl, a in b.getdata():
        if a > 200 and max(r, g, bl) - min(r, g, bl) > 60: k = (r // 32, g // 32, bl // 32); z.setdefault(k, []).append((r, g, bl))
    if not z: return ""
    v = max(z.values(), key=len); return "%02x%02x%02x" % tuple(sum(c[i] for c in v) // len(v) for i in range(3))


def _farbe(hexa, sonst):
    try: c = tuple(int(hexa[i:i + 2], 16) for i in (0, 2, 4))
    except (ValueError, TypeError, IndexError): return sonst
    m = max(c) or 1
    return tuple(int(x * min(1, 200 / m)) for x in c) if max(c) > 40 else sonst


def _passend(d, text, breite, gr, mind=26):
    while gr > mind and d.textlength(text, font=schrift(gr)) > breite: gr -= 2
    while d.textlength(text, font=schrift(gr)) > breite and len(text) > 4: text = text[:-2].rstrip() + "…"
    return text, schrift(gr)


def _grund(links, rechts, h=H):
    """Dunkler Hintergrund, der links und rechts in die Vereinsfarben läuft."""
    zeile = Image.new("RGB", (W, 1)); p = zeile.load()
    for x in range(W):
        t = abs(x - W / 2) / (W / 2); k = .62 * t ** 1.7; c = links if x < W / 2 else rechts
        p[x, 0] = tuple(int(NACHT[i] * (1 - k) + c[i] * k) for i in range(3))
    b = zeile.resize((W, h)); s = Image.new("L", (1, h)); s.putdata([int(150 * (y / h) ** 1.5) for y in range(h)])
    return Image.composite(Image.new("RGB", (W, h), NACHT), b, s.resize((W, h)))


def _pille(d, x, y, text, farbe, f, rand=20, text_farbe=WEISS):
    b = d.textlength(text, font=f) + 2 * rand; h = f.size + 14
    d.rounded_rectangle((x - b / 2, y - h / 2, x + b / 2, y + h / 2), h / 2, fill=farbe); d.text((x, y), text, font=f, fill=text_farbe, anchor="mm")


def _png(b): a = io.BytesIO(); b.save(a, "PNG", optimize=True); return a.getvalue()


LOGO = {"url": ""}          # Server-Logo von BettingLab, wird beim Start gesetzt


def marke(b, x, y, gr=40):
    """BettingLab-Schriftzug (mit Logo, wenn es geladen werden kann), mittig um x."""
    d = ImageDraw.Draw(b); f = schrift(gr); l = None
    try:
        if LOGO["url"]:
            k = gr + 14; l = _wappen(LOGO["url"]).resize((k, k), Image.LANCZOS); m = Image.new("L", (k * 4, k * 4)); ImageDraw.Draw(m).ellipse((0, 0, k * 4, k * 4), fill=255)
            m = m.resize((k, k), Image.LANCZOS)
    except Exception: l = None
    a, c = d.textlength("BETTING", font=f), d.textlength("LAB", font=f); g = (l.width + 14) if l else 0; x -= (a + c + g) / 2
    if l: b.paste(l.convert("RGB"), (int(x), int(y - l.height / 2)), m)
    d.text((x + g, y), "BETTING", font=f, fill=WEISS, anchor="lm"); d.text((x + g + a, y), "LAB", font=f, fill=GOLD, anchor="lm")


def spiel(s, liga, tipp, chance, anstoss="", form=None, status=None, quote=None):
    """Spielstand-Karte. status: None | gewonnen | verloren | storno. form: {'h': 'SUNSS', 'a': ...} vor dem Spiel."""
    b = _grund(_farbe(s.heim.farbe or hauptfarbe(s.heim.logo), (40, 90, 170)), _farbe(s.gast.farbe or hauptfarbe(s.gast.logo), (170, 50, 60))); d = ImageDraw.Draw(b)
    marke(b, W / 2, 52, 46)
    for x, m in ((225, s.heim), (W - 225, s.gast)):
        g = wappen(m.logo, 230, m.name); b.paste(g, (x - 115, 120), g)
        t, f = _passend(d, m.name, 370, 54); d.text((x, 408), t, font=f, fill=WEISS, anchor="mm")
    if s.phase == "vor": mitte, unter, farbe = anstoss, "ANSTOSS", GRAU
    else:
        mitte = "– : –" if s.phase == "abgesagt" else f"{s.heim.tore} : {s.gast.tore}"
        unter, farbe = {"ende": ("ENDSTAND", GRAU), "verl": ("NACH 90 MINUTEN", GRAU), "abgesagt": ("ABGESAGT", GRAU), "pause": ("HALBZEIT", ROT)}.get(s.phase, (f"LIVE {s.minute}'", ROT))
    d.text((W / 2, 232), mitte, font=schrift(130 if s.phase == "vor" else 175), fill=WEISS, anchor="mm")
    if farbe == ROT: _pille(d, W / 2, 352, unter, ROT, schrift(36))
    else: d.text((W / 2, 352), unter, font=schrift(34), fill=GRAU, anchor="mm")
    zahl = ("Ecken", s.ecken) if "ecken" in tipp.lower() else ("Karten", s.karten) if "karten" in tipp.lower() else None
    if zahl and s.voll and s.phase != "vor": d.text((W / 2, 408), f"{zahl[1]} {zahl[0].upper()}", font=schrift(38), fill=GOLD, anchor="mm")
    if s.phase == "vor" and form:
        for x, k in ((225, "h"), (W - 225, "a")):
            z = form.get(k) or ""
            for i, c in enumerate(z): cx = x + (i - (len(z) - 1) / 2) * 34; d.ellipse((cx - 10, 452, cx + 10, 472), fill={"S": GRUEN, "U": (240, 180, 41)}.get(c, ROT))
    if status:      # Auswertung: eine klare, volle Farbfläche
        c = {"gewonnen": (30, 158, 86), "verloren": (200, 40, 50)}.get(status, (84, 94, 114)); d.rounded_rectangle((40, 515, W - 40, 635), 28, fill=c)
        d.ellipse((66, 541, 134, 609), fill=WEISS)
        if status == "gewonnen": d.line((84, 577, 96, 590, 117, 562), fill=c, width=9, joint="curve")
        elif status == "verloren": d.line((86, 561, 114, 589), fill=c, width=9); d.line((86, 589, 114, 561), fill=c, width=9)
        else: d.line((84, 575, 116, 575), fill=c, width=9)
        t, f = _passend(d, tipp.upper(), 660, 60); d.text((160, 577), t, font=f, fill=WEISS, anchor="lm")
        d.text((W - 76, 577), {"gewonnen": "GEWONNEN", "verloren": "VERLOREN"}.get(status, "ZURÜCK"), font=schrift(54), fill=WEISS, anchor="rm")
    else:
        d.rounded_rectangle((40, 515, W - 40, 635), 28, fill=KARTE); t, f = _passend(d, tipp.upper(), 660 if quote else 820, 64); d.text((80, 577), t, font=f, fill=WEISS, anchor="lm")
        for x, w, n, c in [(W - 140, f"{chance * 100:.0f}%", "CHANCE", WEISS if quote else GOLD)] + ([(W - 320, f"{quote:.2f}", "QUOTE", GOLD)] if quote else []):
            d.text((x, 562), w, font=schrift(62), fill=c, anchor="mm"); d.text((x, 612), n, font=schrift(28), fill=GRAU, anchor="mm")
        if quote: d.line((W - 230, 540, W - 230, 612), fill=(58, 67, 88), width=3)
    return _png(b)


def rangliste(titel, unter, zeilen, hervor=0, status=None):
    """Langzeit: zeilen = [(Name, Zusatz, Wappen, Chance)]; hervor = Zeile mit dem Tipp."""
    zeilen = zeilen[:5]; unter = "Saison beendet" if status else unter; h = 178 + 98 * len(zeilen); b = _grund((40, 60, 120), (90, 60, 10), h); d = ImageDraw.Draw(b)
    t, f = _passend(d, titel.upper(), 780, 62); d.text((44, 58), t, font=f, fill=WEISS, anchor="lm"); d.text((44, 114), unter, font=schrift(34, False), fill=GRAU, anchor="lm"); marke(b, W - 165, 58, 44)
    for i, (n, z, l, p) in enumerate(zeilen):
        y = 155 + i * 98; an = i == hervor; rand = {"gewonnen": (30, 158, 86), "verloren": (200, 40, 50), "storno": (84, 94, 114)}.get(status, GOLD); voll = an and status
        d.rounded_rectangle((40, y, W - 40, y + 86), 20, fill=rand if voll else KARTE, outline=rand if an else None, width=4)
        g = wappen(l, 62, n); b.paste(g, (64, y + 12), g)
        t, f = _passend(d, n, 400, 46); d.text((150, y + 43), t, font=f, fill=WEISS, anchor="lm")
        t, f = _passend(d, z, 210, 34); d.text((570, y + 43), t, font=f, fill=WEISS if voll else GRAU, anchor="lm")
        if status:
            if an: d.text((W - 70, y + 43), {"gewonnen": "GEWONNEN", "verloren": "VERLOREN"}.get(status, "ZURÜCK"), font=schrift(46), fill=WEISS, anchor="rm")
            continue
        d.rounded_rectangle((800, y + 33, 1010, y + 53), 10, fill=(50, 58, 76))
        if p > .02: d.rounded_rectangle((800, y + 33, 800 + max(20, 210 * p), y + 53), 10, fill=GOLD if an else (90, 130, 220))
        d.text((W - 70, y + 43), f"{p * 100:.0f}%" if p >= .01 else "<1%", font=schrift(50), fill=GOLD if an else WEISS, anchor="rm")
    return _png(b)


def tafel(k, zeiten, arten, verlauf, letzte):
    """Statistik-Tafel. k: dict(quote, richtig, falsch, einheiten, offen); zeiten/arten: [(Name, richtig, gesamt, Einheiten|None)];
    verlauf: Einheiten-Summe je Tipp; letzte: Liste True/False (neuester zuletzt)."""
    vz = lambda x: "–" if x is None else f"{x:+.2f}".replace("-", "−"); farbe = lambda u: GRAU if u is None or abs(u) < .005 else GRUEN if u > 0 else ROT
    gruppen = [(t, z) for t, z in (("ZEITRAUM", zeiten), ("TIPP-ART", arten)) if z]; linie = len(verlauf) > 1
    spiele = [(t, z) for t, z in (("OFFENE SPIELE", k.get("aktuell")), ("LETZTE ERGEBNISSE", k.get("vorbei"))) if z]; hat_serie = bool(k.get("rekord"))
    h = 275 + sum(74 + 92 * len(z) for _, z in spiele) + (125 if hat_serie else 0) + sum(74 + 62 * len(z) for _, z in gruppen) + (235 if linie else 0) + (100 if letzte else 0); b = _grund((20, 70, 120), (100, 70, 10), h); d = ImageDraw.Draw(b)
    d.text((44, 58), "TREFFERQUOTE", font=schrift(62), fill=WEISS, anchor="lm"); marke(b, W - 165, 58, 44)
    e = k["einheiten"]; n = k["richtig"] + k["falsch"]
    for i, (t, w, c) in enumerate([("QUOTE", f"{k['quote'] * 100:.0f}%" if n else "–", GOLD), ("RICHTIG", str(k["richtig"]), GRUEN), ("FALSCH", str(k["falsch"]), ROT), ("EINHEITEN", vz(e), farbe(e)), ("OFFEN", str(k["offen"]), WEISS)]):
        x = 40 + i * 226.5; d.rounded_rectangle((x, 110, x + 214, 250), 20, fill=KARTE); d.text((x + 107, 164), w, font=_passend(d, w, 190, 76)[1], fill=c, anchor="mm"); d.text((x + 107, 222), t, font=schrift(30), fill=GRAU, anchor="mm")
    y = 275
    if hat_serie:
        a = k["serie"]; d.rounded_rectangle((40, y, W - 40, y + 100), 20, fill=KARTE); d.text((64, y + 50), "SIEGESSERIE", font=schrift(44), fill=WEISS, anchor="lm")
        for i in range(10): x = 330 + i * 46; d.rounded_rectangle((x, y + 32, x + 36, y + 68), 10, fill=GOLD if i < a else (50, 58, 76))
        d.text((850, y + 50), str(a), font=schrift(72), fill=GOLD if a else GRAU, anchor="mm"); d.text((W - 64, y + 50), f"REKORD {k['rekord']}", font=schrift(40), fill=GRAU, anchor="rm"); y += 125
    for titel, z in spiele:
        d.text((64, y + 24), titel, font=schrift(30), fill=GRAU, anchor="lm"); y += 48
        for paar, tipp, st in z:
            d.rounded_rectangle((40, y, W - 40, y + 84), 14, fill=KARTE); d.rounded_rectangle((40, y, 50, y + 84), 5, fill=GOLD if isinstance(st, str) else GRUEN if st else ROT)
            t, f = _passend(d, paar, 840, 38); d.text((72, y + 28), t, font=f, fill=WEISS, anchor="lm"); t, f = _passend(d, tipp, 840, 32); d.text((72, y + 62), t, font=f, fill=GOLD, anchor="lm")
            w, c = (st, ROT if st == "LÄUFT" else (50, 58, 76)) if isinstance(st, str) else ("GEWONNEN", GRUEN) if st else ("VERLOREN", ROT); _pille(d, W - 150, y + 42, w, c, schrift(34)); y += 92
        y += 26
    if linie:
        d.rounded_rectangle((40, y, W - 40, y + 210), 20, fill=KARTE); d.text((64, y + 32), "VERLAUF", font=schrift(30), fill=GRAU, anchor="lm")
        v = [0] + list(verlauf); lo, hi = min(v), max(v); sp = (hi - lo) or 1; X = lambda i: 70 + i * (W - 150) / (len(v) - 1); Y = lambda q: y + 185 - (q - lo) / sp * 115
        d.line((70, Y(0), W - 80, Y(0)), fill=(70, 80, 100), width=2); c = farbe(v[-1]); d.line([(X(i), Y(q)) for i, q in enumerate(v)], fill=c, width=6, joint="curve")
        a, o = X(len(v) - 1), Y(v[-1]); d.ellipse((a - 10, o - 10, a + 10, o + 10), fill=c); d.text((W - 64, y + 32), vz(v[-1]), font=schrift(36), fill=c, anchor="rm"); y += 235
    for titel, z in gruppen:
        for t, x, a in ((titel, 64, "lm"), ("RICHTIG", 560, "mm"), ("QUOTE", 975, "rm"), ("EINHEITEN", W - 64, "rm")): d.text((x, y + 24), t, font=schrift(30), fill=GRAU, anchor=a)
        y += 48
        for i, (na, g, m, u) in enumerate(z):
            if i % 2 == 0: d.rounded_rectangle((40, y, W - 40, y + 60), 14, fill=KARTE)
            c = y + 30; q = g / m if m else 0; d.text((64, c), na, font=schrift(38), fill=WEISS, anchor="lm"); d.text((560, c), f"{g}/{m}" if m else "–", font=schrift(38), fill=WEISS if m else GRAU, anchor="mm")
            d.rounded_rectangle((660, c - 9, 870, c + 9), 9, fill=(50, 58, 76))
            if q > .03: d.rounded_rectangle((660, c - 9, 660 + max(18, 210 * q), c + 9), 9, fill=GRUEN if q >= .6 else GOLD if q >= .45 else ROT)
            d.text((975, c), f"{q * 100:.0f}%" if m else "–", font=schrift(38), fill=WEISS if m else GRAU, anchor="rm"); d.text((W - 64, c), vz(u), font=schrift(38), fill=farbe(u), anchor="rm"); y += 62
        y += 26
    if letzte:
        c = y + 38; d.text((64, c), "ZULETZT", font=schrift(30), fill=GRAU, anchor="lm")
        for i, r in enumerate(letzte[-15:]):
            x = 215 + i * 65; d.ellipse((x - 24, c - 24, x + 24, c + 24), fill=GRUEN if r else ROT)
            if r: d.line((x - 11, c + 1, x - 3, c + 10, x + 12, c - 9), fill=WEISS, width=6, joint="curve")
            else: d.line((x - 10, c - 10, x + 10, c + 10), fill=WEISS, width=6); d.line((x - 10, c + 10, x + 10, c - 10), fill=WEISS, width=6)
    return _png(b)

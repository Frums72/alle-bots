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


def spiel(s, liga, tipp, chance, anstoss="", form=None, status=None):
    """Spielstand-Karte. status: None | gewonnen | verloren | storno. form: {'h': 'SUNSS', 'a': ...} vor dem Spiel."""
    b = _grund(_farbe(s.heim.farbe or hauptfarbe(s.heim.logo), (40, 90, 170)), _farbe(s.gast.farbe or hauptfarbe(s.gast.logo), (170, 50, 60))); d = ImageDraw.Draw(b)
    marke(b, W / 2, 52, 46)
    for x, m in ((225, s.heim), (W - 225, s.gast)):
        g = wappen(m.logo, 230, m.name); b.paste(g, (x - 115, 120), g)
        t, f = _passend(d, m.name, 390, 54); d.text((x, 408), t, font=f, fill=WEISS, anchor="mm")
    if s.phase == "vor": mitte, unter, farbe = anstoss, "ANSTOSS", GRAU
    else:
        mitte = f"{s.heim.tore} : {s.gast.tore}"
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
        d.rounded_rectangle((40, 515, W - 40, 635), 28, fill=KARTE); t, f = _passend(d, tipp.upper(), 820, 64); d.text((80, 577), t, font=f, fill=WEISS, anchor="lm")
        d.text((W - 80, 577), f"{chance * 100:.0f}%", font=schrift(68), fill=GOLD, anchor="rm")
    return _png(b)


def rangliste(titel, unter, zeilen, hervor=0, status=None):
    """Langzeit: zeilen = [(Name, Zusatz, Wappen, Chance)]; hervor = Zeile mit dem Tipp."""
    b = _grund((40, 60, 120), (90, 60, 10)); d = ImageDraw.Draw(b)
    t, f = _passend(d, titel.upper(), 760, 62); d.text((60, 62), t, font=f, fill=WEISS, anchor="lm"); d.text((60, 116), unter, font=schrift(32, False), fill=GRAU, anchor="lm"); marke(b, W - 175, 62, 44)
    for i, (n, z, l, p) in enumerate(zeilen[:5]):
        y = 155 + i * 98; an = i == hervor; rand = {"gewonnen": GRUEN, "verloren": ROT}.get(status, GOLD)
        d.rounded_rectangle((40, y, W - 40, y + 86), 18, fill=KARTE, outline=rand if an else None, width=4)
        g = wappen(l, 62, n); b.paste(g, (64, y + 12), g)
        t, f = _passend(d, n, 420, 44); d.text((150, y + 43), t, font=f, fill=WEISS, anchor="lm"); d.text((580, y + 43), z, font=schrift(30, False), fill=GRAU, anchor="lm")
        d.rounded_rectangle((760, y + 33, 1010, y + 53), 10, fill=(50, 58, 76)); 
        if p > .02: d.rounded_rectangle((760, y + 33, 760 + max(20, 250 * p), y + 53), 10, fill=rand if an else (90, 130, 220))
        d.text((W - 70, y + 43), f"{p * 100:.0f}%" if p >= .01 else "<1%", font=schrift(46), fill=rand if an else WEISS, anchor="rm")
    return _png(b)


def tafel(k, arten, verlauf, letzte):
    """Statistik-Tafel. k: dict(quote, soll, richtig, falsch, einheiten, serie, offen); arten: [(Name, richtig, gesamt, Einheiten|None)];
    verlauf: Einheiten-Summe je Tipp; letzte: Liste True/False (neuester zuletzt)."""
    n = len(arten); zeige = len(verlauf) > 1; o = 0 if zeige else 228; h = (640 if letzte else 580) - o + 56 * n - (0 if n else 60); b = _grund((20, 70, 120), (100, 70, 10), h); d = ImageDraw.Draw(b)
    d.text((50, 58), "TREFFERQUOTE", font=schrift(62), fill=WEISS, anchor="lm"); marke(b, W - 175, 58, 44)
    e = k["einheiten"]; vz = lambda x: "–" if x is None else f"{x:+.2f}".replace("-", "−")
    kopf = [("QUOTE", f"{k['quote'] * 100:.0f}%" if k["richtig"] + k["falsch"] else "–", GOLD), ("RICHTIG", str(k["richtig"]), GRUEN), ("FALSCH", str(k["falsch"]), ROT), ("EINHEITEN", vz(e), GRAU if e is None else GRUEN if e >= 0 else ROT), ("OFFEN", str(k["offen"]), WEISS)]
    for i, (t, w, c) in enumerate(kopf):
        x = 40 + i * 226; d.rounded_rectangle((x, 110, x + 214, 240), 18, fill=KARTE); d.text((x + 107, 162), w, font=_passend(d, w, 190, 70)[1], fill=c, anchor="mm"); d.text((x + 107, 215), t, font=schrift(26), fill=GRAU, anchor="mm")
    v = [0] + list(verlauf)
    if zeige:
        d.rounded_rectangle((40, 260, W - 40, 470), 18, fill=KARTE); d.text((64, 286), "EINHEITEN", font=schrift(26), fill=GRAU, anchor="lm")
        lo, hi = min(v), max(v); sp = (hi - lo) or 1; X = lambda i: 110 + i * (W - 230) / (len(v) - 1); Y = lambda q: 450 - (q - lo) / sp * 130
        d.line((110, Y(0), W - 120, Y(0)), fill=(70, 80, 100), width=2); d.text((98, Y(0)), "0", font=schrift(24), fill=GRAU, anchor="rm")
        c = GRUEN if v[-1] >= 0 else ROT; d.line([(X(i), Y(q)) for i, q in enumerate(v)], fill=c, width=5, joint="curve")
        x, y = X(len(v) - 1), Y(v[-1]); d.ellipse((x - 8, y - 8, x + 8, y + 8), fill=c); d.text((W - 60, 286), vz(v[-1]), font=schrift(32), fill=c, anchor="rm")
    y = 505 - o
    for t, x, a in (("ART", 64, "lm"), ("RICHTIG", 560, "mm"), ("QUOTE", 1010, "rm"), ("EINHEITEN", W - 64, "rm")) if n else (): d.text((x, y), t, font=schrift(26), fill=GRAU, anchor=a)
    for i, (na, g, m, u) in enumerate(arten):
        y = 530 - o + i * 56; q = g / m if m else 0
        if i % 2 == 0: d.rounded_rectangle((40, y, W - 40, y + 54), 12, fill=KARTE)
        y += 27; d.text((64, y), na, font=schrift(34), fill=WEISS, anchor="lm"); d.text((560, y), f"{g}/{m}", font=schrift(34), fill=WEISS, anchor="mm")
        d.rounded_rectangle((660, y - 8, 900, y + 8), 8, fill=(50, 58, 76))
        if q > .03: d.rounded_rectangle((660, y - 8, 660 + max(16, 240 * q), y + 8), 8, fill=GRUEN if q >= .6 else GOLD if q >= .45 else ROT)
        d.text((1010, y), f"{q * 100:.0f}%", font=schrift(34), fill=WEISS, anchor="rm"); d.text((W - 64, y), vz(u), font=schrift(34), fill=GRAU if u is None else GRUEN if u >= 0 else ROT, anchor="rm")
    if not letzte: return _png(b)
    y = h - 48; d.text((64, y), "LETZTE TIPPS", font=schrift(28), fill=GRAU, anchor="lm")
    for i, r in enumerate(letzte[-15:]):
        x = 270 + i * 56; d.ellipse((x - 21, y - 21, x + 21, y + 21), fill=GRUEN if r else ROT)
        if r: d.line((x - 10, y + 1, x - 3, y + 9, x + 11, y - 8), fill=WEISS, width=5, joint="curve")
        else: d.line((x - 9, y - 9, x + 9, y + 9), fill=WEISS, width=5); d.line((x - 9, y + 9, x + 9, y - 9), fill=WEISS, width=5)
    return _png(b)

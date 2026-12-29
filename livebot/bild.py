"""Bilder für Discord: Spielstand mit echten Vereinswappen, Langzeit-Rangliste, Statistik-Tafel."""
import functools, io, math, os
import requests
from PIL import Image, ImageChops, ImageDraw, ImageFilter, ImageFont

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


def spiel(s, liga, tipp, chance, anstoss="", form=None, status=None, quote=None, high=0):
    """Spielstand-Karte. status: None | gewonnen | verloren | storno. form: {'h': 'SUNSS', 'a': ...} vor dem Spiel."""
    b = _grund(_farbe(s.heim.farbe or hauptfarbe(s.heim.logo), (40, 90, 170)), _farbe(s.gast.farbe or hauptfarbe(s.gast.logo), (170, 50, 60))); d = ImageDraw.Draw(b)
    marke(b, W / 2, 52, 46)
    if high: _pille(d, W / 2, 110, "HIGHBET", GOLD, schrift(34), 22, NACHT)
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
        d.rounded_rectangle((40, 515, W - 40, 635), 28, fill=GOLD if high else KARTE); t, f = _passend(d, tipp.upper(), 660 if quote or high else 820, 64); d.text((80, 577), t, font=f, fill=NACHT if high else WEISS, anchor="lm"); grau = (92, 70, 16) if high else GRAU
        for x, w, n, c in [(W - 140, f"{chance * 100:.0f}%", "CHANCE", NACHT if high else WEISS if quote else GOLD)] + ([(W - 320, f"{high:g}/10", "EINSATZ", NACHT)] if high else [(W - 320, f"{quote:.2f}", "QUOTE", GOLD)] if quote else []):
            d.text((x, 562), w, font=schrift(62), fill=c, anchor="mm"); d.text((x, 612), n, font=schrift(28), fill=grau, anchor="mm")
        if quote or high: d.line((W - 230, 540, W - 230, 612), fill=(200, 150, 30) if high else (58, 67, 88), width=3)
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


ORANGE = (255, 122, 30)


def _schein(b, x, y, r, farbe, st=.5):
    """Weiches Leuchten auf den Hintergrund legen."""
    k = 8; m = Image.new("L", (b.width // k, b.height // k)); ImageDraw.Draw(m).ellipse(((x - r * .6) / k, (y - r * .6) / k, (x + r * .6) / k, (y + r * .6) / k), fill=int(255 * st))
    m = m.filter(ImageFilter.GaussianBlur(r * .32 / k)).resize(b.size, Image.BICUBIC); b.paste(Image.new("RGB", b.size, farbe), (0, 0), m)


def _verlauf(gr, oben, unten):
    z = Image.new("RGB", (1, 64)); z.putdata([tuple(int(oben[c] + (unten[c] - oben[c]) * i / 63) for c in range(3)) for i in range(64)]); return z.resize(gr, Image.BICUBIC)


def _strahlen(b, h):
    """Schräge Lichtstreifen wie Flutlicht."""
    m = Image.new("L", (W, h)); d = ImageDraw.Draw(m)
    for x, br, a in ((-120, 90, 16), (60, 34, 22), (150, 150, 10), (820, 120, 12), (1000, 40, 24), (1100, 170, 12)): d.polygon([(x + 220, 0), (x + 220 + br, 0), (x + br - 60, h), (x - 60, h)], fill=a)
    f = Image.new("L", (1, h)); f.putdata([int(255 * (1 - y / h) ** .8) for y in range(h)]); m = ImageChops.multiply(m, f.resize((W, h))).filter(ImageFilter.GaussianBlur(3))
    b.paste(Image.new("RGB", (W, h), WEISS), (0, 0), m)


def _ring(gr, dick, anteil, oben, unten):
    """Leuchtender Fortschrittsring mit Farbverlauf (vierfach gezeichnet, dann verkleinert)."""
    g = gr * 4; k = dick * 4; spur = Image.new("L", (g, g)); d = ImageDraw.Draw(spur); d.ellipse((0, 0, g - 1, g - 1), fill=60); d.ellipse((k, k, g - k - 1, g - k - 1), fill=0)
    m = Image.new("L", (g, g)); d = ImageDraw.Draw(m); r = (g - k) / 2
    if anteil > 0:
        ende = -90 + 360 * min(1, anteil); d.pieslice((0, 0, g - 1, g - 1), -90, ende, fill=255); d.ellipse((k, k, g - k - 1, g - k - 1), fill=0)
        for w in (-90, ende): x, y = g / 2 + r * math.cos(math.radians(w)), g / 2 + r * math.sin(math.radians(w)); d.ellipse((x - k / 2, y - k / 2, x + k / 2, y + k / 2), fill=255)
    return spur.resize((gr, gr), Image.LANCZOS), m.resize((gr, gr), Image.LANCZOS), _verlauf((gr, gr), oben, unten)


def _flamme(gr):
    """Flamme mit Farbverlauf und hellem Kern."""
    def kurve(p, n=24):      # aneinandergehängte Bézierbögen
        aus = []
        for a, b, c, e in p: aus += [tuple((1 - u) ** 3 * a[i] + 3 * (1 - u) ** 2 * u * b[i] + 3 * (1 - u) * u * u * c[i] + u ** 3 * e[i] for i in (0, 1)) for u in (q / n for q in range(n))]
        return aus
    aussen = kurve([((.52, .02), (.60, .20), (.88, .36), (.88, .64)), ((.88, .64), (.88, .86), (.70, .98), (.50, .98)), ((.50, .98), (.28, .98), (.12, .84), (.12, .62)), ((.12, .62), (.12, .46), (.22, .36), (.28, .24)), ((.28, .24), (.32, .34), (.35, .40), (.41, .42)), ((.41, .42), (.48, .32), (.44, .14), (.52, .02))])
    innen = kurve([((.53, .46), (.57, .58), (.70, .64), (.70, .78)), ((.70, .78), (.70, .90), (.61, .95), (.50, .95)), ((.50, .95), (.39, .95), (.31, .89), (.31, .77)), ((.31, .77), (.31, .68), (.37, .64), (.40, .57)), ((.40, .57), (.42, .62), (.44, .64), (.47, .64)), ((.47, .64), (.51, .60), (.50, .52), (.53, .46))])
    g = gr * 4; aus = Image.new("RGBA", (gr, gr), (0, 0, 0, 0))
    for form, o, u in ((aussen, (255, 176, 32), (240, 52, 40)), (innen, (255, 244, 170), (255, 170, 40))):
        m = Image.new("L", (g, g)); ImageDraw.Draw(m).polygon([(x * g, y * g) for x, y in form], fill=255); m = m.resize((gr, gr), Image.LANCZOS); aus.paste(_verlauf((gr, gr), o, u).convert("RGBA"), (0, 0), m)
    return aus


def _zeichen(b, x, y, gut, gr=56):
    """Grüner Haken oder rotes Kreuz im Kreis."""
    g = gr * 4; z = Image.new("RGBA", (g, g), (0, 0, 0, 0)); d = ImageDraw.Draw(z); d.ellipse((0, 0, g - 1, g - 1), fill=(*(GRUEN if gut else ROT), 255)); p = lambda *q: [(g * a, g * c) for a, c in q]
    for l in ([((.28, .52), (.44, .68), (.73, .35))] if gut else [((.33, .33), (.67, .67)), ((.33, .67), (.67, .33))]):
        d.line(p(*l), fill=WEISS, width=g // 10, joint="curve")
        for a, c in (l[0], l[-1]): d.ellipse((g * a - g / 20, g * c - g / 20, g * a + g / 20, g * c + g / 20), fill=WEISS)
    z = z.resize((gr, gr), Image.LANCZOS); b.paste(z, (int(x - gr / 2), int(y - gr / 2)), z)


def tafel(t):
    """Trefferquote. t: dict(richtig, gesamt, einheiten, serie, rekord, zeiten=[(Name, richtig, gesamt)],
    offen/vorbei=[dict(heim, gast, wh, wg, tipp, stand, info, live, gut)])"""
    bloecke = [(n, z) for n, z in (("OFFENE TIPPS", t["offen"]), ("LETZTE ERGEBNISSE", t["vorbei"])) if z]; RH, L = 112, 12
    n, g, hot = t["gesamt"], t["richtig"], t["serie"] >= 3; q = g / n if n else 0; fa = lambda x: GRUEN if x >= .6 else GOLD if x >= .45 else ROT; ton = fa(q) if n else (60, 120, 200)
    h = 706 + sum(78 + len(z) * (RH + L) - L for _, z in bloecke) + 44; b = Image.new("RGB", (W, h), (9, 11, 17)); _schein(b, 600, 300, 620, ton, .34)
    if hot: _schein(b, 200, 300, 430, ORANGE, .5)
    _strahlen(b, min(h, 760)); d = ImageDraw.Draw(b); marke(b, W / 2, 62, 58)
    # Mitte: Ring mit Leuchten
    x, y, gr = 600, 312, 348; spur, m, v = _ring(gr, 30, q, tuple(min(255, c + 90) for c in ton), ton); gross = Image.new("L", (gr + 160, gr + 160)); gross.paste(m, (80, 80)); gross = gross.filter(ImageFilter.GaussianBlur(22)).point(lambda a: int(a * .75))
    b.paste(Image.new("RGB", gross.size, ton), (x - gross.width // 2, y - gross.height // 2), gross); d.ellipse((x - gr / 2 + 26, y - gr / 2 + 26, x + gr / 2 - 26, y + gr / 2 - 26), fill=(13, 16, 24)); o = (x - gr // 2, y - gr // 2); b.paste(Image.new("RGB", (gr, gr), WEISS), o, spur); b.paste(v, o, m)
    d.text((x, y - 64), "TREFFERQUOTE", font=schrift(30), fill=GRAU, anchor="mm"); d.text((x, y + 8), f"{q * 100:.0f}%" if n else "–", font=schrift(124), fill=WEISS, anchor="mm"); d.text((x, y + 84), f"{g} von {n}" if n else "Los geht's", font=schrift(36), fill=ton if n else GRAU, anchor="mm")
    # Links: Siegesserie, ab 3 mit Flamme
    x = 205
    if hot:
        f = _flamme(230); b.paste(f, (x - 115, 128), f); d.text((x, 300), str(t["serie"]), font=schrift(104 if t["serie"] < 10 else 88), fill=WEISS, anchor="mm", stroke_width=5, stroke_fill=(170, 40, 20))
        _pille(d, x, 392, "ON FIRE" if t["serie"] >= 5 else "HOT", ORANGE, schrift(42), 26); d.text((x, 446), "SIEGE IN FOLGE", font=schrift(32), fill=WEISS, anchor="mm")
    else: d.text((x, 282), str(t["serie"]), font=schrift(150), fill=WEISS, anchor="mm"); d.text((x, 386), "SIEG IN FOLGE" if t["serie"] == 1 else "SIEGE IN FOLGE", font=schrift(34), fill=GRAU, anchor="mm")
    # Rechts: Rekordserie und Einheiten
    x = W - 205; e = t["einheiten"]
    for yy, w, c, na in ((210, str(t["rekord"]), GOLD, "REKORDSERIE"), (365, "–" if e is None else f"{e:+.2f}".replace("-", "−"), WEISS if e is None or abs(e) < .005 else GRUEN if e > 0 else ROT, "EINHEITEN")): d.text((x, yy), w, font=_passend(d, w, 260, 96)[1], fill=c, anchor="mm"); d.text((x, yy + 66), na, font=schrift(32), fill=GRAU, anchor="mm")
    # Darunter: Heute, Woche, Monat
    y = 520; br = (W - 80 - 40) / 3
    for i, (na, a, m) in enumerate(t["zeiten"]):
        x = 40 + i * (br + 20); p = a / m if m else 0; c = fa(p) if m else GRAU; d.rounded_rectangle((x, y, x + br, y + 186), 26, fill=KARTE, outline=(48, 56, 76), width=2)
        d.text((x + 28, y + 40), na.upper(), font=schrift(32), fill=GRAU, anchor="lm"); d.text((x + 28, y + 100), f"{p * 100:.0f}%" if m else "–", font=schrift(78), fill=WEISS if m else GRAU, anchor="lm"); d.text((x + br - 28, y + 106), f"{a} von {m}" if m else "keine Tipps", font=schrift(34), fill=c, anchor="rm")
        d.rounded_rectangle((x + 28, y + 150, x + br - 28, y + 160), 5, fill=(48, 56, 76))
        if p: d.rounded_rectangle((x + 28, y + 150, x + 28 + max(10, (br - 56) * p), y + 160), 5, fill=c)
    y += 186
    for titel, z in bloecke:
        d.text((44, y + 48), titel, font=schrift(34), fill=GRAU, anchor="lm"); y += 78
        for s in z:
            d.rounded_rectangle((40, y, W - 40, y + RH), 26, fill=KARTE, outline=(48, 56, 76), width=2); m = y + RH // 2
            for x, u, na in ((66, s["wh"], s["heim"]), (146, s["wg"], s["gast"])): w = wappen(u or "", 68, na); b.paste(w, (x, m - 34), w)
            tx, f = _passend(d, f"{s['heim']} – {s['gast']}", 610, 38, 30); d.text((244, m - 21), tx, font=f, fill=WEISS, anchor="lm"); tx, f = _passend(d, s["tipp"], 610, 34, 28); d.text((244, m + 24), tx, font=f, fill=GOLD, anchor="lm")
            if "gut" in s: d.text((W - 160, m), s["stand"], font=schrift(56), fill=WEISS, anchor="rm"); _zeichen(b, W - 104, m, s["gut"])
            elif s["live"]: d.text((W - 125, m - 20), s["stand"], font=schrift(50), fill=WEISS, anchor="mm"); _pille(d, W - 125, m + 30, s["info"], ROT, schrift(26), 14)
            else: d.text((W - 72, m), s["info"], font=schrift(46), fill=WEISS, anchor="rm")
            y += RH + L
        y -= L
    return _png(b)

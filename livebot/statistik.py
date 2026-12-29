"""Live-Statistik für den Kanal Trefferquote: eine Nachricht, die sich selbst aktualisiert."""
import datetime as D, json, re
from . import nachricht as N, regeln as R, uhr


def einheiten(z):
    """Gewinn/Verlust in Einheiten - nur Tipps mit bekannter Quote. None, wenn es keine gibt."""
    q = [x for x in z if x["quote"]]
    return sum(x["einsatz"] * (x["quote"] - 1) if x["status"] == "gewonnen" else -x["einsatz"] for x in q) if q else None


def zeitraeume(jetzt):
    """[(Name, von, bis)] nach deutschem Kalender: Woche ab Montag, Monat ab dem Ersten."""
    h = uhr.de(jetzt).date(); mo = h - D.timedelta(days=h.weekday()); eins = h.replace(day=1)
    def z(t):      # deutsche Mitternacht als Zeitstempel (auch bei Zeitumstellung)
        m = D.datetime(t.year, t.month, t.day, tzinfo=D.timezone.utc).timestamp()
        return next(m - s * 3600 for s in (2, 1) if uhr.de(m - s * 3600).date() == t and uhr.de(m - s * 3600).hour == 0)
    return [("Heute", z(h), 9e12), ("Diese Woche", z(mo), 9e12), ("Dieser Monat", z(eins), 9e12)]


def serie(erg):
    """(aktuelle Siegesserie, längste Siegesserie)"""
    n = best = 0
    for x in erg: n = n + 1 if x else 0; best = max(best, n)
    return n, best


def spiel_zeile(x, s, jetzt):
    """Ein Tipp für die Tafel. s: Spiel aus dem Tagesplan, falls noch da; sonst die gemerkten Wappen."""
    w = json.loads(x["daten"] or "{}"); teile = x["paarung"].split(" – ", 1); heim, gast = teile if len(teile) == 2 else (x["paarung"], "")
    z = dict(heim=heim, gast=gast, wh=s.heim.logo if s else w.get("wh"), wg=s.gast.logo if s else w.get("wg"), tipp=x["text"] + (" · HIGHBET" if R.ist_high(x["einsatz"], x["art"]) else ""))
    if x["status"] != "offen": m = re.search(r"(\d+):(\d+)", x["ergebnis"] or ""); return {**z, "stand": m[0].replace(":", " : ") if m else "", "gut": x["status"] == "gewonnen"}
    d = uhr.de(x["start"]); live = bool(s and s.phase != "vor") or x["start"] <= jetzt
    info = ("ENDE" if s.phase in ("ende", "verl") else "PAUSE" if s.phase == "pause" else f"LIVE {s.minute}'") if s and s.phase in ("hz1", "hz2", "pause", "ende", "verl") else "LIVE" if live else d.strftime("%H:%M") if d.date() == uhr.de(jetzt).date() else d.strftime("%d.%m.")
    return {**z, "live": live, "info": info, "stand": f"{s.heim.tore} : {s.gast.tore}" if s and live else "– : –"}


def aktuelle_serie(db): return serie([x["status"] == "gewonnen" for x in db.frage("SELECT status FROM tipps WHERE status IN ('gewonnen','verloren') ORDER BY fertig, id")])[0]


def baue(db, jetzt, plan=None):
    """(Nachricht, Bilddaten, Vergleichswert). Ändert sich der Vergleichswert, wird die Tafel erneuert."""
    plan = plan or {}; alle = db.frage("SELECT * FROM tipps WHERE status IN ('gewonnen','verloren') ORDER BY fertig, id"); ok = lambda z: sum(x["status"] == "gewonnen" for x in z)
    zr = {n: (a, b) for n, a, b in zeitraeume(jetzt)}; zeiten = []
    for n in ("Heute", "Diese Woche", "Dieser Monat"): z = [x for x in alle if zr[n][0] <= x["fertig"] < zr[n][1]]; zeiten.append((n, ok(z), len(z)))
    # Laufende Spiele zuerst, dann die nächsten Anstoßzeiten. Langzeit-Tipps stehen in ihrem eigenen Kanal.
    offen = sorted(db.frage("SELECT * FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%'"), key=lambda x: (x["start"] > jetzt, x["start"] if x["start"] > jetzt else -x["zeit"]))[:3]
    akt, rekord = serie([x["status"] == "gewonnen" for x in alle]); kurz = [x for x in alle if not x["art"].startswith("lz_")][-3:][::-1]
    daten = dict(richtig=ok(alle), gesamt=len(alle), einheiten=einheiten(alle), serie=akt, rekord=rekord, zeiten=zeiten, offen=[spiel_zeile(x, plan.get(x["spiel"]), jetzt) for x in offen], vorbei=[spiel_zeile(x, plan.get(x["spiel"]), jetzt) for x in kurz])
    g, n = daten["richtig"], daten["gesamt"]; live = sum(x["live"] for x in daten["offen"])
    z = [f"## {N.EMOJI['red']} TREFFERQUOTE", f"### 🎯 {100 * g / n:.0f}% · {g} von {n} richtig" if n else "### 🎯 Startet mit dem ersten Ergebnis"]
    if akt >= 3: z.append(N.hot(akt) + (" · Rekord!" if akt == rekord and akt >= 5 else ""))
    if offen: z.append(f"⚡ **{live} live**, Stand unten im Bild" if live else "⏳ **Nächster Tipp** <t:%d:R>" % min(x["start"] for x in offen))
    embed = N._huelle(["\n".join(z) + f"\n-# Aktualisiert <t:{int(jetzt)}:R>"], 0xFFC83C); embed["footer"]["text"] = "Einheiten zählen nur mit Quote · 18+"
    return embed, daten, json.dumps(daten, sort_keys=True) + str(int(jetzt // 600))      # spätestens alle 10 Minuten frisch

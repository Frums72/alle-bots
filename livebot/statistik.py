"""Live-Statistik für den Kanal Trefferquote: eine Nachricht, die sich selbst aktualisiert."""
import datetime as D
from . import nachricht as N, regeln as R, uhr


def einheiten(z):
    """Gewinn/Verlust in Einheiten - nur Tipps mit bekannter Quote. None, wenn es keine gibt."""
    q = [x for x in z if x["quote"]]
    return sum(x["einsatz"] * (x["quote"] - 1) if x["status"] == "gewonnen" else -x["einsatz"] for x in q) if q else None


def zeile(name, z): return name, sum(x["status"] == "gewonnen" for x in z), len(z), einheiten(z)


def zeitraeume(jetzt):
    """[(Name, von, bis)] nach deutschem Kalender: Woche ab Montag, Monat ab dem Ersten."""
    h = uhr.de(jetzt).date(); mo = h - D.timedelta(days=h.weekday()); eins = h.replace(day=1); vor = (eins - D.timedelta(days=1)).replace(day=1); tag = D.timedelta(days=1)
    def z(t):      # deutsche Mitternacht als Zeitstempel (auch bei Zeitumstellung)
        m = D.datetime(t.year, t.month, t.day, tzinfo=D.timezone.utc).timestamp()
        return next(m - s * 3600 for s in (2, 1) if uhr.de(m - s * 3600).date() == t and uhr.de(m - s * 3600).hour == 0)
    return [("Heute", z(h), 9e12), ("Gestern", z(h - tag), z(h)), ("Diese Woche", z(mo), 9e12), ("Letzte Woche", z(mo - 7 * tag), z(mo)), ("Dieser Monat", z(eins), 9e12), ("Letzter Monat", z(vor), z(eins))]


def serie(erg):
    """(aktuelle Siegesserie, längste Siegesserie)"""
    n = best = 0
    for x in erg: n = n + 1 if x else 0; best = max(best, n)
    return n, best


def baue(db, jetzt):
    alle = db.frage("SELECT * FROM tipps WHERE status IN ('gewonnen','verloren') ORDER BY fertig, id"); offen = db.frage("SELECT COUNT(*) n FROM tipps WHERE status='offen'")[0]["n"]
    ab = lambda a, b=9e12: [x for x in alle if a <= x["fertig"] < b]
    zeiten = [zeile(n, ab(a, b)) for n, a, b in zeitraeume(jetzt)] + [zeile("Gesamt", alle)] if alle else []
    akt, rekord = serie([x["status"] == "gewonnen" for x in alle])
    # Offene Spiele: laufende zuerst, dann die nächsten Anstoßzeiten. Langzeit-Tipps zählen hier nicht.
    lauf = sorted(db.frage("SELECT * FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%'"), key=lambda x: (x["start"] > jetzt, x["start"] if x["start"] > jetzt else -x["zeit"]))[:3]
    def wann(x): d = uhr.de(x["start"]); return "LÄUFT" if x["start"] <= jetzt else d.strftime("%H:%M") if d.date() == uhr.de(jetzt).date() else d.strftime("%d.%m.")
    aktuell = [(x["paarung"], x["text"], wann(x)) for x in lauf]; vorbei = [(x["paarung"], x["text"], x["status"] == "gewonnen") for x in alle[-3:][::-1]]
    g = sum(x["status"] == "gewonnen" for x in alle)
    text = f"{N.EMOJI['red']} **TREFFERQUOTE**\n\n" + (f"🎯 **{100 * g / len(alle):.0f}%** · {g} von {len(alle)} richtig\n" + "".join(f"📅 {n}: **{100 * g_ / m:.0f}%** ({g_}/{m})\n" for n, g_, m, _ in zeiten if m and n in ("Diese Woche", "Dieser Monat")) + (f"🔥 Siegesserie: **{akt}** (Rekord {rekord})\n" if rekord else "") if alle else "🎯 Startet mit dem ersten Tipp\n") + f"⏳ {offen} offen\n⌚️ <t:{int(jetzt)}:R>"
    embed = N._huelle([text], 0xFFC83C); embed["footer"]["text"] = "Einheiten zählen nur mit Quote · 18+"
    namen = list(dict.fromkeys(v[0] for v in R.ARTEN.values())); arten = []
    for n in namen:
        z = [x for x in alle if R.ARTEN[x["art"]][0] == n]
        if z: arten.append(zeile(n, z))
    v, su = [], 0
    for x in alle:
        if x["quote"]: su += x["einsatz"] * (x["quote"] - 1) if x["status"] == "gewonnen" else -x["einsatz"]; v.append(su)
    k = dict(quote=g / len(alle) if alle else 0, richtig=g, falsch=len(alle) - g, einheiten=einheiten(alle), offen=offen, serie=akt, rekord=rekord, aktuell=aktuell, vorbei=vorbei)
    return embed, (k, zeiten, sorted(arten, key=lambda a: -a[2]), v[-300:], []), (len(alle), offen, uhr.de(jetzt).date().isoformat(), str(aktuell))

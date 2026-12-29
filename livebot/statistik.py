"""Live-Statistik für den Kanal Trefferquote: eine Nachricht, die sich selbst aktualisiert."""
from . import nachricht as N, regeln as R, uhr


def einheiten(z):
    """Gewinn/Verlust in Einheiten - nur Tipps mit bekannter Quote. None, wenn es keine gibt."""
    q = [x for x in z if x["quote"]]
    return sum(x["einsatz"] * (x["quote"] - 1) if x["status"] == "gewonnen" else -x["einsatz"] for x in q) if q else None


def zeile(name, z): return name, sum(x["status"] == "gewonnen" for x in z), len(z), einheiten(z)


def baue(db, jetzt):
    alle = db.frage("SELECT * FROM tipps WHERE status IN ('gewonnen','verloren') ORDER BY fertig, id"); offen = db.frage("SELECT COUNT(*) n FROM tipps WHERE status='offen'")[0]["n"]
    d = uhr.de(jetzt); heute = jetzt - d.hour * 3600 - d.minute * 60 - d.second
    ab = lambda a, b=9e12: [x for x in alle if a <= x["fertig"] < b]
    zeiten = [zeile("Heute", ab(heute)), zeile("Gestern", ab(heute - 86400, heute)), zeile("7 Tage", ab(jetzt - 7 * 86400)), zeile("30 Tage", ab(jetzt - 30 * 86400)), zeile("Gesamt", alle)] if alle else []
    g = sum(x["status"] == "gewonnen" for x in alle)
    text = f"{N.EMOJI['red']} **TREFFERQUOTE**\n\n" + (f"🎯 **{100 * g / len(alle):.0f}%** · {g} von {len(alle)} richtig\n" if alle else "🎯 Startet mit dem ersten Tipp\n") + f"⏳ {offen} offen\n⌚️ <t:{int(jetzt)}:R>"
    embed = N._huelle([text], 0xFFC83C); embed["footer"]["text"] = "Einheiten zählen nur mit Quote · 18+"
    namen = list(dict.fromkeys(v[0] for v in R.ARTEN.values())); arten = []
    for n in namen:
        z = [x for x in alle if R.ARTEN[x["art"]][0] == n]
        if z: arten.append(zeile(n, z))
    v, su = [], 0
    for x in alle:
        if x["quote"]: su += x["einsatz"] * (x["quote"] - 1) if x["status"] == "gewonnen" else -x["einsatz"]; v.append(su)
    k = dict(quote=g / len(alle) if alle else 0, richtig=g, falsch=len(alle) - g, einheiten=einheiten(alle), offen=offen)
    return embed, (k, zeiten, sorted(arten, key=lambda a: -a[2]), v[-300:], [x["status"] == "gewonnen" for x in alle[-15:]]), (len(alle), offen, d.date().isoformat())

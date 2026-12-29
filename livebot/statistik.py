"""Live-Statistik für den Kanal Trefferquote: eine Nachricht, die sich selbst aktualisiert."""
from . import regeln as R, uhr


def einheiten(z):
    """Gewinn/Verlust in Einheiten - nur Tipps mit bekannter Quote. None, wenn es keine gibt."""
    q = [x for x in z if x["quote"]]
    return sum(x["einsatz"] * (x["quote"] - 1) if x["status"] == "gewonnen" else -x["einsatz"] for x in q) if q else None


def zeile(name, z):
    g = sum(x["status"] == "gewonnen" for x in z); n = len(z); u = einheiten(z)
    return f"{name:<8}{g:>4}{n - g:>4}{(f'{100 * g / n:.0f}%' if n else '–'):>6}{('–' if u is None else f'{u:+.2f}'):>8}"


def baue(db, jetzt):
    alle = db.frage("SELECT * FROM tipps WHERE status IN ('gewonnen','verloren') ORDER BY fertig, id"); offen = db.frage("SELECT COUNT(*) n FROM tipps WHERE status='offen'")[0]["n"]
    d = uhr.de(jetzt); heute = jetzt - d.hour * 3600 - d.minute * 60 - d.second
    ab = lambda a, b=9e12: [x for x in alle if a <= x["fertig"] < b]
    tab = "\n".join([f"{'':<8}{'✓':>4}{'✗':>4}{'Quote':>6}{'Einh.':>8}", "─" * 30, zeile("Heute", ab(heute)), zeile("Gestern", ab(heute - 86400, heute)),
                     zeile("7 Tage", ab(jetzt - 7 * 86400)), zeile("30 Tage", ab(jetzt - 30 * 86400)), zeile("Gesamt", alle)])
    letzte = [f"{'✅' if x['status'] == 'gewonnen' else '❌'} {x['text']} · {x['paarung']}" for x in alle[-5:][::-1]]
    g = sum(x["status"] == "gewonnen" for x in alle)
    text = f"🔴 **BETLAB TREFFERQUOTE – LIVE**\n```\n{tab}\n```" + (("\n**Zuletzt**\n" + "\n".join(letzte)) if letzte else "\nDie ersten Tipps laufen, gleich geht's los.") + f"\n\n⏳ Offen: **{offen}** · Stand <t:{int(jetzt)}:R>"
    embed = {"description": text[:4000], "color": 0xFFC83C, "footer": {"text": "Alle Tipps werden gezählt, auch die falschen · Einheiten nur bei bekannter Quote · Daten: API-Football, football-data.org · 18+"}}
    namen = list(dict.fromkeys(v[0] for v in R.ARTEN.values())); arten = []
    for n in namen:
        z = [x for x in alle if R.ARTEN[x["art"]][0] == n]
        if z: arten.append((n, sum(x["status"] == "gewonnen" for x in z), len(z), einheiten(z)))
    v, su = [], 0
    for x in alle:
        if x["quote"]: su += x["einsatz"] * (x["quote"] - 1) if x["status"] == "gewonnen" else -x["einsatz"]; v.append(su)
    k = dict(quote=g / len(alle) if alle else 0, richtig=g, falsch=len(alle) - g, einheiten=einheiten(alle), offen=offen)
    return embed, (k, sorted(arten, key=lambda a: -a[2]), v[-300:], [x["status"] == "gewonnen" for x in alle[-15:]]), (len(alle), offen, d.date().isoformat())

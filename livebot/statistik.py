"""Live-Statistik für den Kanal Trefferquote: eine Nachricht, die sich selbst aktualisiert."""
import datetime as D, json, re
from . import nachricht as N, regeln as R, uhr


def einheiten(z):
    """Gewinn/Verlust in Einheiten. Ohne feste Quote (Live, Langzeit) zählt die Mindestquote, die im Tipp steht. None ohne Tipps."""
    return sum(x["einsatz"] * ((x["quote"] or R.mindestquote(x["chance"])) - 1) if x["status"] == "gewonnen" else -x["einsatz"] for x in z) if z else None


EURO = 10      # so viel ist eine Einheit in der Anzeige


def geld(v): return f"{v * EURO:+.2f} €".replace("-", "−").replace(".", ",")


WECHSEL = 6 * 3600      # Der Wett-Tag geht von 6 bis 6 Uhr: Spätspiele zählen noch zum Abend davor
TAGE = ("Montag", "Dienstag", "Mittwoch", "Donnerstag", "Freitag", "Samstag", "Sonntag")


def wett_tag(jetzt): return uhr.de(jetzt - WECHSEL).date()


def zeitraeume(jetzt):
    """[(Name, von, bis)] nach deutschem Kalender: Woche ab Montag, Monat ab dem Ersten, jeweils ab 6 Uhr."""
    h = wett_tag(jetzt); mo = h - D.timedelta(days=h.weekday()); eins = h.replace(day=1)
    def z(t):      # deutsche Mitternacht als Zeitstempel (auch bei Zeitumstellung)
        m = D.datetime(t.year, t.month, t.day, tzinfo=D.timezone.utc).timestamp()
        return WECHSEL + next(m - s * 3600 for s in (2, 1) if uhr.de(m - s * 3600).date() == t and uhr.de(m - s * 3600).hour == 0)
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


def kommentar(g, n, akt, live, abschluss):
    """Ein Satz zur Lage. Ehrlich, auch wenn es schlecht läuft."""
    if not n: return "An diesem Tag gab es keine Auswertung." if abschluss else "Die ersten Spiele laufen, gleich wird es spannend." if live else "Neuer Tag, neue Chancen. Die ersten Tipps kommen, sobald alles passt."
    q = g / n
    if n >= 3 and g == n: return "Perfekter Tag, alles richtig! 💯"
    if akt >= 5: return "Was für ein Lauf!"
    if q >= .7: return "Starker Tag! 💪" if n >= 3 else "Guter Start in den Tag."
    if q >= .5: return "Solider Tag, mehr richtig als falsch." if g * 2 > n else "Ausgeglichener Tag."
    return "Das lief nicht gut. Gehört dazu, Einsatz klein halten." if n >= 3 else "Noch nicht unser Tag." if not abschluss else "Kein guter Tag, weiter geht es."


def baue(db, jetzt, plan=None, abschluss=False):
    """(Nachricht, Bilddaten, Vergleichswert). Ändert sich der Vergleichswert, wird die Tafel erneuert.
    abschluss: Stand am Ende des Wett-Tages, zu dem jetzt gehört."""
    plan = plan or {}; ok = lambda z: sum(x["status"] == "gewonnen" for x in z); tag = wett_tag(jetzt); zr = {n: (a, b) for n, a, b in zeitraeume(jetzt)}
    ende = zeitraeume(zr["Heute"][0] + 30 * 3600)[0][1] if abschluss else 9e12
    alle = [x for x in db.frage("SELECT * FROM tipps WHERE status IN ('gewonnen','verloren') ORDER BY fertig, id") if x["fertig"] < ende]; per = {n: [x for x in alle if a <= x["fertig"]] for n, (a, _) in zr.items()}
    zeiten = [(n, ok(per[n]), len(per[n])) for n in ("Heute", "Diese Woche", "Dieser Monat")]
    # Laufende Spiele zuerst, dann die nächsten Anstoßzeiten. Langzeit-Tipps stehen in ihrem eigenen Kanal.
    offen = [] if abschluss else sorted(db.frage("SELECT * FROM tipps WHERE status='offen' AND art NOT LIKE 'lz_%'"), key=lambda x: (x["start"] > jetzt, x["start"] if x["start"] > jetzt else -x["zeit"]))[:3]
    akt, rekord = serie([x["status"] == "gewonnen" for x in alle]); kurz = [x for x in alle if not x["art"].startswith("lz_")][-3:][::-1]; zl = lambda x: spiel_zeile(x, plan.get(x["spiel"]), jetzt)
    daten = dict(richtig=ok(alle), gesamt=len(alle), einheiten=einheiten(alle), serie=akt, rekord=rekord, zeiten=zeiten, gewinn=[einheiten(per[n]) for n in ("Heute", "Diese Woche", "Dieser Monat")], offen=[zl(x) for x in offen], vorbei=[zl(x) for x in kurz])
    if abschluss: daten["zeiten"][0] = (f"{TAGE[tag.weekday()]}", *zeiten[0][1:])
    g, n = zeiten[0][1:]; live = sum(x["live"] for x in daten["offen"]); pz = lambda a, b: f"{100 * a / b:.0f}%"
    z = [f"## {N.EMOJI['red']} {'TAGESABSCHLUSS' if abschluss else 'BETTINGLAB HEUTE'}", f"**{TAGE[tag.weekday()]}, {tag.day:02}.{tag.month:02}.**"]
    z.append(f"### 🎯 {g} von {n} richtig · {pz(g, n)}" if n else "### 🎯 Noch kein Ergebnis" if not abschluss else "### 🎯 Keine Tipps ausgewertet")
    if n: z.append(f"### 💰 {geld(einheiten(per['Heute']))}")
    if akt >= 3: z.append(N.hot(akt) + (" · Rekord!" if akt == rekord and akt >= 5 else ""))
    z.append(f"*{kommentar(g, n, akt, live, abschluss)}*")
    heute = per["Heute"]
    if heute:
        z += ["", "**📋 Ergebnisse**"]
        for x in heute[::-1][:8]: m = re.search(r"\d+:\d+", x["ergebnis"] or ""); z.append(f"{'✅' if x['status'] == 'gewonnen' else '❌'} {x['paarung']}{f' **{m[0]}**' if m else ''} · {x['text']} · **{geld(einheiten([x]))}**")
        if len(heute) > 8: z.append(f"-# und {len(heute) - 8} weitere")
    if offen:
        z += ["", "**⚡ Offen**"]
        for x, y in zip(offen, daten["offen"]): z.append(f"🔴 {x['paarung']} **{y['stand'].replace(' ', '')}** ({y['info'].replace('LIVE ', '')}) · {y['tipp']}" if y["live"] and "–" not in y["stand"] else f"⏳ {x['paarung']} · <t:{int(x['start'])}:R> · {y['tipp']}")
    lang = [] if abschluss else db.frage("SELECT * FROM tipps WHERE status='offen' AND art LIKE 'lz_%' ORDER BY zeit DESC")
    if lang:
        z += ["", "**🏆 Langzeit**"] + [f"⏳ {x['paarung']} · {x['text']}" for x in lang[:4]]
        if len(lang) > 4: z.append(f"-# und {len(lang) - 4} weitere")
    e = daten["einheiten"]; arten = [(N_, ok(v), len(v)) for N_ in dict.fromkeys(a[0] for a in R.ARTEN.values()) for v in [[x for x in alle if R.ARTEN[x["art"]][0] == N_]] if len(v) >= 5]
    if arten: b = max(arten, key=lambda a: (a[1] / a[2], a[2])); z += ["", f"⭐ Beste Tipp-Art: **{b[0]}** · {b[1]} von {b[2]} ({pz(b[1], b[2])})"]
    n_ = db.frage("SELECT COUNT(*) n FROM sqlite_master WHERE name='schatten'")[0]["n"] and db.frage("SELECT COUNT(*) n FROM schatten WHERE treffer IS NOT NULL")[0]["n"]
    if n_ >= 30: z += [f"🧠 Aus **{n_}** beobachteten Situationen gelernt"]
    z += ["", f"-# 1 Einheit = {EURO} €, gerechnet mit der Quote aus dem Tipp"]
    if not abschluss: z += [f"-# Aktualisiert <t:{int(jetzt)}:R>"]
    embed = N._huelle(["\n".join(z)], N.GRUEN if abschluss and n and g * 2 > n else N.ROT if abschluss and n and g * 2 < n else 0xFFC83C)
    feld = lambda na, a, b, v: {"name": na, "value": f"**{pz(a, b)}** · {a} von {b}\n{geld(v)}" if b else "–", "inline": True}; platz = sum(x["einsatz"] for x in alle)
    embed["fields"] = [feld("📅 Woche", *zeiten[1][1:], einheiten(per["Diese Woche"])), feld("🗓️ Monat", *zeiten[2][1:], einheiten(per["Dieser Monat"])), feld("🏆 Gesamt", ok(alle), len(alle), e), {"name": "🔥 Serie", "value": f"**{akt}**", "inline": True}, {"name": "👑 Rekord", "value": f"**{rekord}**", "inline": True}, {"name": "💰 Bilanz", "value": "–" if e is None else f"**{geld(e)}**\naus {platz * EURO:.0f} € Einsatz", "inline": True}]
    return embed, daten, json.dumps(daten, sort_keys=True) + str(int(jetzt // 600)) + str(tag)      # spätestens alle 10 Minuten frisch

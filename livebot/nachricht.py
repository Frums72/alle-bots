"""Discord: Nachrichten bauen, senden, nach dem Spiel einfärben."""
import copy, os, time
import requests
from . import regeln as R, uhr
from .regeln import de

GRUEN, ROT, GRAU = 0x2ECC71, 0xE74C3C, 0x95A5A6


def webhook(name): return os.environ.get(f"DISCORD_WEBHOOK_{name}", "").strip()


def balken(p): return "▰" * round(p * 10) + "▱" * (10 - round(p * 10))


def _anfrage(art, url, **k):
    """Sendet und wartet bei 'zu viele Anfragen'. Gibt die Antwort oder None zurück; loggt nie die Adresse (geheim)."""
    for _ in range(3):
        try:
            r = requests.request(art, url, timeout=15, **k)
        except requests.RequestException as e:
            print(f"[Discord] nicht erreichbar: {type(e).__name__}"); time.sleep(2); continue
        if r.status_code == 429:
            try: w = float(r.json().get("retry_after", 2))
            except ValueError: w = 2
            time.sleep(min(30, w + .3)); continue
        if r.status_code >= 500: time.sleep(2); continue
        if r.status_code >= 300: print(f"[Discord] abgelehnt: HTTP {r.status_code}"); return None
        return r
    return None


def sende(name, embed):
    u = webhook(name)
    if not u:
        print(f"[Discord] Kanal {name} hat keine Webhook-Adresse"); return None
    r = _anfrage("POST", u, params={"wait": "true"}, json={"embeds": [embed], "allowed_mentions": {"parse": []}})
    return r.json() if r is not None else None


def aendere(name, nachricht_id, embed):
    u = webhook(name)
    return bool(u and nachricht_id and _anfrage("PATCH", f"{u.split('?')[0]}/messages/{nachricht_id}", json={"embeds": [embed]}) is not None)


def reagiere(kanal, nachricht_id, zeichen):
    t = os.environ.get("DISCORD_BOT_TOKEN", "").strip()
    if t and kanal and nachricht_id:
        _anfrage("PUT", f"https://discord.com/api/v10/channels/{kanal}/messages/{nachricht_id}/reactions/{requests.utils.quote(zeichen)}/@me", headers={"Authorization": f"Bot {t}"})


def preis(t):
    ab = t.fair * 1.02
    if not t.quote: return f"💶 Lohnt sich ab Quote **{de(ab, 2)}**"
    if t.quote >= ab: return f"💶 Quote gerade **{de(t.quote, 2)}** ({t.anbieter}) · lohnt sich ab **{de(ab, 2)}** ✔️"
    return f"⏳ Quote gerade **{de(t.quote, 2)}** ({t.anbieter}) · etwas niedrig, fair wären **{de(t.fair, 2)}**"


def tipp(s, t, extra=()):
    em, titel, farbe, _ = R.ARTEN[t.art]
    if s.phase == "vor":
        kopf = f"**{s.heim.name}** – **{s.gast.name}**\n{s.liga} · Anstoß <t:{int(s.start)}:t>"
    else:
        wann = "Halbzeit" if s.phase == "pause" else f"{s.minute}. Minute"
        kopf = f"**{s.heim.name}  {s.stand}  {s.gast.name}**\n{s.liga} · {wann}"
    text = (f"{kopf}\n\n🎯 **{t.text}**\n{balken(t.chance)} **{round(t.chance * 100)} %** laut Modell\n{preis(t)}\n\n"
            + "\n".join(f"• {g}" for g in t.gruende))
    e = {"title": f"{em} {titel}", "description": text[:4000], "color": farbe, "footer": {"text": "BettingLab · 18+ · Setz nur, was du verlieren kannst"}}
    f = [{"name": n, "value": v[:1000], "inline": False} for n, v in extra if v]
    if f: e["fields"] = f
    if s.heim.logo.startswith("https://"): e["thumbnail"] = {"url": s.heim.logo}
    return e


def fertig(embed, status, ergebnis):
    e = copy.deepcopy(embed)
    zeichen, wort, farbe = {"gewonnen": ("✅", "Gewonnen", GRUEN), "verloren": ("❌", "Verloren", ROT)}.get(status, ("⚪", "Nicht gewertet", GRAU))
    e["title"] = f"{zeichen} {wort} – {e['title']}"; e["color"] = farbe
    e["description"] = e["description"] + f"\n\n{zeichen} **{wort}** · {ergebnis}"
    return e, zeichen


def bilanz(titel, zeilen, zusatz=""):
    """Ehrliche Bilanz: getroffen neben angesagt."""
    g = sum(z["status"] == "gewonnen" for z in zeilen); n = len(zeilen); soll = sum(z["chance"] for z in zeilen)
    text = f"✅ **{g}** richtig · ❌ **{n - g}** falsch\n🎯 Trefferquote **{round(100 * g / n)} %** (angesagt waren {round(100 * soll / n)} %)"
    mq = [z for z in zeilen if z["quote"]]
    if mq:
        e = sum(z["quote"] - 1 if z["status"] == "gewonnen" else -1 for z in mq)
        text += f"\n💶 Tipps mit bekannter Quote: **{'+' if e >= 0 else '−'}{de(abs(e), 2)} Einheiten** ({len(mq)} Tipps, je 1 Einheit)"
    arten = []
    for a, (em, na, _, _) in R.ARTEN.items():
        z = [x for x in zeilen if x["art"] == a]
        if z: arten.append(f"{em} {na}: **{sum(x['status'] == 'gewonnen' for x in z)}/{len(z)}**")
    e = {"title": titel, "description": text, "color": GRUEN if g >= soll else 0xF39C12, "footer": {"text": "BettingLab · 18+ · Alle Tipps werden gezählt, auch die falschen"}}
    if arten: e["fields"] = [{"name": "Nach Art", "value": "\n".join(arten), "inline": False}]
    if zusatz: e["description"] += "\n\n" + zusatz
    return e

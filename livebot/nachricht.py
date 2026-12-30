"""Discord: Nachrichten im BetLab-Stil bauen, senden und später ändern (über den Bot, nicht über Webhooks)."""
import json, os, re, time
import requests
from . import bild, fussball, regeln

API = "https://discord.com/api/v10"
KANAL = {"LIVE": os.environ.get("KANAL_LIVE", "1498314843088879736"), "SCHEINE": os.environ.get("KANAL_SCHEINE", "1510922301967958089"),
         "LANGZEIT": os.environ.get("KANAL_LANGZEIT", "1531951000666243133"), "QUOTE": os.environ.get("KANAL_QUOTE", "1501245785910542459")}
GOLD, ROT_LIVE, GRUEN, ROT, GRAU = 0xFFC83C, 0xEB343E, 0x2ECC71, 0xE74C3C, 0x95A5A6
EMOJI = {"red": "🔴", "cash": "💰"}          # wird beim Start durch :RED: und :cash: vom Server ersetzt
ENDE = {"gewonnen": "✅✅✅✅", "verloren": "❌❌❌❌", "storno": "↩️ Einsatz zurück"}


def _anfrage(art, pfad, daten=None, png=None):
    """Gibt (Statuscode, Antwort) zurück; wartet bei 'zu viele Anfragen'. Der Bot-Schlüssel wird nie geloggt."""
    t = os.environ.get("DISCORD_BOT_TOKEN", "").strip()
    if not t: return 0, None
    k = {"headers": {"Authorization": f"Bot {t}"}, "timeout": 25}
    if png:
        daten = {**daten, "attachments": [{"id": 0, "filename": "bettinglab.png"}]}
        k.update(data={"payload_json": json.dumps(daten)}, files={"files[0]": ("bettinglab.png", png, "image/png")})
    elif daten is not None: k["json"] = daten
    code = 0
    for _ in range(3):
        try: r = requests.request(art, API + pfad, **k)
        except requests.RequestException as e:
            print(f"[Discord] nicht erreichbar: {type(e).__name__}"); time.sleep(2); continue
        code = r.status_code
        if code == 429:
            try: w = float(r.json().get("retry_after", 2))
            except ValueError: w = 2
            time.sleep(min(30, w + .3)); continue
        if code >= 500: time.sleep(2); continue
        try: d = r.json() if r.content else {}
        except ValueError: d = {}
        if code >= 300: print(f"[Discord] {art} abgelehnt: HTTP {code}, {d.get('message', '')} (Code {d.get('code', '-')})")
        return code, d
    return code, None


def _paket(embed, bild):
    if bild: embed = {**embed, "image": {"url": "attachment://bettinglab.png"}}
    return {"embeds": [embed], "allowed_mentions": {"parse": []}}


def sende(kanal, embed, bild=None):
    if kanal not in BEREIT: return None
    c, d = _anfrage("POST", f"/channels/{KANAL[kanal]}/messages", _paket(embed, bild), bild)
    return d if 200 <= c < 300 else None


def aendere(kanal, nachricht_id, embed, bild=None):
    """True geändert, False gelöscht/nicht mehr da, None gerade nicht möglich."""
    if not nachricht_id: return False
    c, _ = _anfrage("PATCH", f"/channels/{KANAL[kanal]}/messages/{nachricht_id}", _paket(embed, bild), bild)
    return True if 200 <= c < 300 else False if c == 404 else None


BEREIT = set()          # Kanäle, in die der Bot schreiben darf


def starte():
    """Prüft die vier Kanäle und holt die Server-Emojis; True, wenn alle Kanäle offen sind. Schreibt nichts hinein."""
    c, ich = _anfrage("GET", "/users/@me"); c2, server = _anfrage("GET", "/users/@me/guilds")
    print(f"[Discord] Ich bin {(ich or {}).get('username')} (ID {(ich or {}).get('id')}) auf: " + (", ".join(f"{g['name']} (Admin: {'ja' if int(g.get('permissions', 0)) & 8 else 'nein'})" for g in server) if c2 == 200 and server else "keinem Server"))
    gid = None; BEREIT.clear()
    for n, i in KANAL.items():
        c, d = _anfrage("GET", f"/channels/{i}")
        if c == 200:
            gid = gid or d.get("guild_id")
            BEREIT.add(n)          # bewusst ohne Schreibtest: der zeigt allen "schreibt ..." an
        print(f"[Discord] Kanal {n}: " + (f"#{d.get('name')} ✅" if n in BEREIT else f"❌ kein Zugriff (HTTP {c})"))
    g = next((g for g in server or [] if isinstance(g, dict) and g.get("id") == gid), {}) if c2 == 200 else {}
    if g.get("icon"): bild.LOGO["url"] = f"https://cdn.discordapp.com/icons/{gid}/{g['icon']}.png?size=256"
    print("[Discord] Server-Logo: " + ("✅" if bild.LOGO["url"] else "keins gefunden"))
    if gid:
        c, d = _anfrage("GET", f"/guilds/{gid}/emojis")
        for e in d if c == 200 and isinstance(d, list) else []:
            n = (e.get("name") or "").lower()
            if n in EMOJI and e.get("available", True) and not EMOJI[n].startswith("<"): EMOJI[n] = f"<{'a' if e.get('animated') else ''}:{e['name']}:{e['id']}>"
        if c == 200 and not EMOJI["cash"].startswith("<"): print("[Discord] Vorhandene Emojis: " + ", ".join(e.get("name") or "?" for e in d)[:900])
        print("[Discord] Emojis: " + ", ".join(f"{k} {'✅' if v.startswith('<') else 'nicht gefunden, nehme ' + v}" for k, v in EMOJI.items()))
    return len(BEREIT) == len(KANAL)


# ── Texte ───────────────────────────────────────────────────────────
def kurz(text):
    """'Über 2,5 Tore' -> 'über 2.5 Tore'"""
    text = re.sub(r"(\d),(\d)", r"\1.\2", text)
    return text[0].lower() + text[1:] if text.startswith(("Über", "Unter")) else text


def quote(t): return f"@ {t.quote:.2f}" if t.quote else f"(Quote ab {regeln.mindestquote(t.chance):.2f})"


einsatz = regeln.einsatz


def _huelle(zeilen, farbe):
    e = {"author": {"name": "BettingLab"}, "description": "\n".join(zeilen)[:4000], "color": farbe, "footer": {"text": "18+ · Spiel mit Verantwortung"}}
    if bild.LOGO["url"]: e["author"]["icon_url"] = bild.LOGO["url"]
    return e


def tipp(s, t, infos=()):
    live = s.phase != "vor"; e = einsatz(t); high = regeln.ist_high(e, t.art); titel = "LIVE HIGHBET 🔥" if high else "LIVE FREE BET" if live else "FREE BET DES TAGES" if t.art == "tagestipp" else "VALUE BET" if t.art == "value" and t.quote * t.chance >= 1.01 else "FREE BET"
    z = [f"{EMOJI['red']} **{titel}**", "", f"🎯 **{kurz(t.text)}** {quote(t)}", f"⚽ {s.heim.name} {s.stand if live else '-'} {s.gast.name}", f"🏆 {fussball.liga_land(s.kuerzel, s.liga).replace('/', ' / ')}"]
    if not live: z.append(f"⌚️ <t:{int(s.start)}:t>")
    z.append(f"{EMOJI['cash']} {e:g}/10" + (" (Live)" if live else "") if not high else f"{EMOJI['cash']} **{e:g}/10** (Live)")
    if t.quote and t.quote * t.chance >= 1.01: z.append(f"-# 📈 Value +{100 * (t.quote * t.chance - 1):.0f} %, lohnt sich ab Quote {1.005 / t.chance:.2f}")
    return _huelle(z + [f"-# {i}" for i in list(infos)[:1]], GOLD if high or not live else ROT_LIVE)


def glatt(embed):
    """Älteren Tipp auf den heutigen Stil bringen (Text und Fußzeile)."""
    z = [x for x in embed["description"].split("\n") if not x.startswith("-# 🏁")]
    z = [re.sub(r"\*\* ab ([\d.]+)$", r"** (Quote ab \1)", x) for x in z]
    z = [re.sub(r"(?<! )/(?! )", " / ", x) if x.startswith("🏆") else x for x in z]
    return {**embed, "description": "\n".join(z), "footer": _huelle([""], 0)["footer"]}


def langzeit(titel, t, liga, bis):
    return _huelle([f"{EMOJI['red']} **LANGZEIT BET**", "", f"🎯 **{titel}** {quote(t)}", f"🏆 {liga.replace('/', ' / ')}", f"⌚️ {bis}", f"{EMOJI['cash']} {einsatz(t):g}/10"], GOLD)


def hot(n): return f"🔥 **{'ON FIRE' if n >= 5 else 'HOT'} · {n} Siege in Folge**"


def fertig(embed, status, paarung="", serie=0):
    """Gleiche Nachricht wie der Tipp, nur mit Endstand und ✅✅✅✅ oder ❌❌❌❌ darunter."""
    z = [f"⚽ {paarung}" if paarung and x.startswith("⚽ ") else x for x in embed["description"].split("\n") if not x.startswith("-# ")]
    return {**embed, "color": {"gewonnen": GRUEN, "verloren": ROT}.get(status, GRAU), "description": "\n".join(z) + f"\n\n{ENDE[status]}" + (f"\n{hot(serie)}" if status == "gewonnen" and serie >= 3 else "")}

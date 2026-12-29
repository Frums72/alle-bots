"""Grundbausteine: Ligen, Team, Spiel."""
import datetime as D
from dataclasses import dataclass, field


# Wettbewerbe mit Vergangenheitsdaten: Kürzel -> (Name, Land)
LIGEN = {
    "eng.1": ("Premier League", "🏴󠁧󠁢󠁥󠁮󠁧󠁿"), "eng.2": ("Championship", "🏴󠁧󠁢󠁥󠁮󠁧󠁿"), "eng.3": ("League One", "🏴󠁧󠁢󠁥󠁮󠁧󠁿"),
    "eng.4": ("League Two", "🏴󠁧󠁢󠁥󠁮󠁧󠁿"), "ger.1": ("Bundesliga", "🇩🇪"), "ger.2": ("2. Bundesliga", "🇩🇪"),
    "esp.1": ("La Liga", "🇪🇸"), "esp.2": ("La Liga 2", "🇪🇸"), "ita.1": ("Serie A", "🇮🇹"), "ita.2": ("Serie B", "🇮🇹"),
    "fra.1": ("Ligue 1", "🇫🇷"), "fra.2": ("Ligue 2", "🇫🇷"), "ned.1": ("Eredivisie", "🇳🇱"), "por.1": ("Primeira Liga", "🇵🇹"),
    "bel.1": ("Pro League", "🇧🇪"), "sco.1": ("Premiership", "🏴󠁧󠁢󠁳󠁣󠁴󠁿"), "tur.1": ("Süper Lig", "🇹🇷"),
    "aut.1": ("Bundesliga Österreich", "🇦🇹"), "sui.1": ("Super League Schweiz", "🇨🇭"), "den.1": ("Superliga", "🇩🇰"),
    "swe.1": ("Allsvenskan", "🇸🇪"), "nor.1": ("Eliteserien", "🇳🇴"), "gre.1": ("Super League", "🇬🇷"),
    "usa.1": ("MLS", "🇺🇸"), "bra.1": ("Série A Brasilien", "🇧🇷"), "arg.1": ("Liga Profesional", "🇦🇷"),
    "mex.1": ("Liga MX", "🇲🇽"), "ksa.1": ("Saudi Pro League", "🇸🇦"), "jpn.1": ("J1 League", "🇯🇵"), "aus.1": ("A-League", "🇦🇺"),
    "uefa.champions": ("Champions League", "🇪🇺"), "uefa.europa": ("Europa League", "🇪🇺"),
    "uefa.europa.conf": ("Conference League", "🇪🇺"), "ger.dfb_pokal": ("DFB-Pokal", "🇩🇪"), "eng.fa": ("FA Cup", "🏴󠁧󠁢󠁥󠁮󠁧󠁿"),
}


LAND = {"eng": "England", "ger": "Deutschland", "esp": "Spanien", "ita": "Italien", "fra": "Frankreich", "ned": "Niederlande", "por": "Portugal", "bel": "Belgien",
        "sco": "Schottland", "tur": "Türkei", "aut": "Österreich", "den": "Dänemark", "swe": "Schweden", "nor": "Norwegen", "gre": "Griechenland", "usa": "USA", "bra": "Brasilien",
        "arg": "Argentinien", "mex": "Mexiko", "uefa": "Europa", "ksa": "Saudi-Arabien", "jpn": "Japan", "aus": "Australien", "sui": "Schweiz"}


def liga_land(kuerzel, sonst=""):
    """'Bundesliga/Deutschland'"""
    land = LAND.get(kuerzel.split(".")[0], "")
    return (LIGEN[kuerzel][0] + (f"/{land}" if land else "")) if kuerzel in LIGEN else sonst


class DatenFehler(Exception):
    pass


@dataclass
class Team:
    id: str = ""
    name: str = "?"
    logo: str = ""
    tore: int = 0
    schuesse: int = 0
    aufs_tor: int = 0
    ecken: int = 0
    fouls: int = 0
    ball: float = 0.0
    gelb: int = 0
    rot: int = 0
    form: str = ""
    farbe: str = ""
    torjaeger: tuple = ()      # (Spieler-ID, Name, Tore)


@dataclass
class Spiel:
    id: str
    liga_id: str
    liga: str
    start: float
    phase: str                 # vor | hz1 | pause | hz2 | verl | ende | abgesagt
    minute: int
    heim: Team
    gast: Team
    quoten: dict = field(default_factory=dict)
    tore: list = field(default_factory=list)      # (Sekunde, 'h'/'a')  Reihenfolge wie gespielt
    rote: list = field(default_factory=list)      # (Sekunde, 'h'/'a')
    runde: str = ""
    notiz: str = ""
    kuerzel: str = ""
    geholt: float = 0.0        # wann die Daten abgefragt wurden
    alter: float = 0.0         # Sekunden seit der letzten Aktualisierung beim Anbieter
    voll: bool = False         # mit Statistik und Ereignissen abgefragt
    nach90: tuple = None       # Stand nach 90 Minuten, wenn verlängert wurde

    @property
    def summe(self): return self.heim.tore + self.gast.tore
    @property
    def stand(self): return f"{self.heim.tore}:{self.gast.tore}"
    @property
    def ecken(self): return self.heim.ecken + self.gast.ecken
    @property
    def gelb(self): return self.heim.gelb + self.gast.gelb
    @property
    def karten(self): return self.gelb + self.heim.rot + self.gast.rot
    @property
    def schuesse(self): return self.heim.schuesse + self.gast.schuesse
    @property
    def hat_stats(self): return self.schuesse > 0 and self.heim.ball + self.gast.ball > 50
    @property
    def laeuft(self): return self.phase in ("hz1", "pause", "hz2")


def dezimal(a):
    """Amerikanische Quote (+150 / -120) in deutsche Dezimalquote."""
    try:
        a = float(str(a).upper().replace("EVEN", "100"))
    except (TypeError, ValueError):
        return None
    return round(1 + (a / 100 if a > 0 else 100 / -a), 2) if abs(a) >= 100 else None


def zeit(t):
    return D.datetime.strptime(t[:16], "%Y-%m-%dT%H:%M").replace(tzinfo=D.timezone.utc).timestamp()

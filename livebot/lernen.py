"""Lernen aus Ergebnissen.

Jeder mögliche Tipp wird still mitgeschrieben, auch wenn er nicht gepostet wird, und nach dem Spiel ausgewertet.
Trifft eine Tipp-Art seltener als angesagt, sinkt ihre Chance: Sie kommt dann seltener, mit kleinerem Einsatz oder gar nicht.
Trifft sie öfter, steigt sie. Startwerte aus 8.480 nachgespielten Tipps (training/nachspielen.py).
"""
import math, time
from . import modell as M, regeln as R

START = {"ecken": -.07, "karten": -.10, "hz1tore": .12, "torflut": .05}
VORSICHT = .15           # so weit weicht eine Art üblicherweise ab; klein = braucht mehr Beweise
HALBWERT = 60 * 86400    # Neueres zählt mehr
GRENZE = .8


def verschiebung(faelle, jetzt, start=0.0):
    """faelle: [(angesagte Chance, getroffen, Zeit)] -> Korrektur auf der Logit-Skala"""
    x = start
    for _ in range(8):
        g = (start - x) / VORSICHT ** 2; h = 1 / VORSICHT ** 2
        for p, r, t in faelle: w = .5 ** (max(0, jetzt - t) / HALBWERT); q = M.sigmoid(M.logit(p) + x); g += w * (r - q); h += w * q * (1 - q)
        x += max(-.5, min(.5, g / h))
    return max(-GRENZE, min(GRENZE, x))


class Lernen:
    def __init__(self, db):
        self.db = db; self.werte = {}; self.zeit = 0
        with db.l:
            db.d.execute("""CREATE TABLE IF NOT EXISTS schatten(spiel TEXT, art TEXT, markt TEXT, linie REAL, seite TEXT, chance REAL, zeit REAL, start REAL, treffer INTEGER, fertig REAL, PRIMARY KEY(spiel, art))""")
            # schon ausgewertete Tipps einmalig übernehmen
            if not db.merker("lernen_import"):
                db.d.execute("INSERT OR IGNORE INTO schatten SELECT spiel, art, markt, linie, seite, chance, zeit, start, status='gewonnen', fertig FROM tipps WHERE status IN ('gewonnen','verloren') AND art NOT LIKE 'lz_%'")
                db.merke("lernen_import", True)
            db.d.commit()

    def merke(self, s, t, jetzt):
        """Möglichen Tipp mitschreiben (je Spiel und Art der erste, wie beim Posten)."""
        with self.db.l: self.db.d.execute("INSERT OR IGNORE INTO schatten VALUES(?,?,?,?,?,?,?,?,NULL,NULL)", (s.id, t.art, t.markt, t.linie, t.seite, t.chance, jetzt, s.start)); self.db.d.commit()

    def rechne(self, jetzt):
        if jetzt - self.zeit < 1800 and self.werte: return
        self.zeit = jetzt; per = {}
        for x in self.db.frage("SELECT art, chance, treffer, fertig FROM schatten WHERE treffer IS NOT NULL AND fertig>?", jetzt - 365 * 86400): per.setdefault(x["art"], []).append((x["chance"], x["treffer"], x["fertig"]))
        self.werte = {a: verschiebung(per.get(a, []), jetzt, START.get(a, 0)) for a in R.ARTEN if not a.startswith("lz_")}
        tag = int(jetzt // 86400)
        if per and self.db.merker("lernen_tag") != tag:
            self.db.merke("lernen_tag", tag)
            for a, v in sorted(per.items(), key=lambda z: -len(z[1])): print(f"[Lernen] {R.ARTEN[a][0]}: {len(v)} geprüft, angesagt {sum(x[0] for x in v) / len(v):.0%}, getroffen {sum(x[1] for x in v) / len(v):.0%}, aus 75% wird {M.sigmoid(M.logit(.75) + self.werte[a]):.0%}")

    def korrigiere(self, t, jetzt):
        """Chance eines Tipps an die Erfahrung anpassen."""
        self.rechne(jetzt); t.chance = min(max(t.chance, R.MAX), M.sigmoid(M.logit(t.chance) + self.werte.get(t.art, 0))); return t

    def offen(self, jetzt): return self.db.frage("SELECT * FROM schatten WHERE treffer IS NULL AND start<?", jetzt - 100 * 60)

    def werte_aus(self, alle, jetzt, hole=None):
        """Nach Abpfiff auswerten. hole: holt für Ecken und Karten die Endstatistik (höchstens drei je Runde)."""
        n = 0
        for x in self.offen(jetzt):
            s = alle.get(x["spiel"]); r = None
            if s and s.phase in ("ende", "abgesagt"):
                if x["markt"].startswith(("ecken", "karten")) and s.phase == "ende" and not s.voll:
                    if not hole or n >= 3: continue
                    n += 1; hole(s)
                r = R.auswerten(x["markt"], x["linie"], x["seite"], s)
            with self.db.l:
                if r in (True, False): self.db.d.execute("UPDATE schatten SET treffer=?, fertig=? WHERE spiel=? AND art=?", (int(r), jetzt, x["spiel"], x["art"]))
                elif r == "storno" or jetzt - x["start"] > 40 * 3600: self.db.d.execute("DELETE FROM schatten WHERE spiel=? AND art=?", (x["spiel"], x["art"]))
                self.db.d.commit()

    def anzahl(self): return self.db.frage("SELECT COUNT(*) n FROM schatten WHERE treffer IS NOT NULL")[0]["n"]

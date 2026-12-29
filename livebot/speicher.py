"""Kleine Datenbank (SQLite): Tipps, Ergebnisse, Merker. Liegt auf dem Railway-Volume, wenn es eins gibt."""
import os, sqlite3, threading, json

class Speicher:
    def __init__(self, pfad=None):
        if not pfad:
            ordner = os.environ.get("BETTINGLAB_DATEN") or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH") or "daten"
            os.makedirs(ordner, exist_ok=True); pfad = os.path.join(ordner, "livebot.db")
        self.l = threading.RLock(); self.d = sqlite3.connect(pfad, check_same_thread=False); self.d.row_factory = sqlite3.Row
        self.d.execute("""CREATE TABLE IF NOT EXISTS tipps(id INTEGER PRIMARY KEY, spiel TEXT, art TEXT, markt TEXT, linie REAL, seite TEXT, text TEXT,
            chance REAL, quote REAL, zeit REAL, paarung TEXT, liga TEXT, stand TEXT, start REAL, nachricht TEXT, kanal TEXT, embed TEXT, einsatz REAL DEFAULT 0.5, daten TEXT,
            status TEXT DEFAULT 'offen', fertig REAL, ergebnis TEXT, UNIQUE(spiel, art))""")
        self.d.execute("CREATE TABLE IF NOT EXISTS merker(k TEXT PRIMARY KEY, v TEXT)"); self.d.commit()

    def neu(self, **w):
        """Tipp eintragen. None, wenn es ihn für dieses Spiel schon gibt."""
        with self.l:
            c = self.d.execute(f"INSERT OR IGNORE INTO tipps({','.join(w)}) VALUES({','.join('?' * len(w))})", list(w.values())); self.d.commit()
            return c.lastrowid if c.rowcount else None

    def setze(self, id_, **w):
        with self.l:
            self.d.execute(f"UPDATE tipps SET {','.join(k + '=?' for k in w)} WHERE id=?", [*w.values(), id_]); self.d.commit()

    def loesche(self, id_):
        with self.l: self.d.execute("DELETE FROM tipps WHERE id=?", (id_,)); self.d.commit()

    def frage(self, sql, *p):
        with self.l: return [dict(r) for r in self.d.execute(sql, p)]

    def merke(self, k, v):
        with self.l: self.d.execute("INSERT OR REPLACE INTO merker VALUES(?,?)", (k, json.dumps(v))); self.d.commit()

    def merker(self, k, sonst=None):
        r = self.frage("SELECT v FROM merker WHERE k=?", k)
        return json.loads(r[0]["v"]) if r else sonst

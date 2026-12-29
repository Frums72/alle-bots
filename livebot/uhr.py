"""Deutsche Zeit inkl. Sommerzeit, ohne Zusatzpaket."""
import datetime as D

def _sonntag(j, m):
    t = D.datetime(j, m, 31, 1, tzinfo=D.timezone.utc)
    return t - D.timedelta(days=(t.weekday() + 1) % 7)

def de(ts):
    u = D.datetime.fromtimestamp(ts, D.timezone.utc)
    return u + D.timedelta(hours=2 if _sonntag(u.year, 3) <= u < _sonntag(u.year, 10) else 1)


def mittag(tag):
    """Zeitstempel um 12 Uhr UTC am Tag "JJJJ-MM-TT"."""
    d = D.date.fromisoformat(tag); return D.datetime(d.year, d.month, d.day, 12, tzinfo=D.timezone.utc).timestamp()

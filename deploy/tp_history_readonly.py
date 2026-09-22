import json
import sqlite3

window = 1790013900
slug = f'btc-updown-5m-{window}'
db = sqlite3.connect('file:/var/lib/prediction-bbo/active.sqlite?mode=ro', uri=True)
db.row_factory = sqlite3.Row
rows = []
for venue, outcome in [('predict', 'YES'), ('poly', 'NO')]:
    rows.extend(dict(r) for r in db.execute('SELECT * FROM quotes WHERE venue=? AND slug=? AND outcome=? ORDER BY recv_ts_ns', (venue, slug, outcome)))
events = [dict(r) for r in db.execute('SELECT * FROM events WHERE slug=? ORDER BY recv_ts_ns', (slug,))]
print(json.dumps({'window':window, 'source':'Japan active.sqlite read-only', 'rows':rows, 'events':events}))
db.close()

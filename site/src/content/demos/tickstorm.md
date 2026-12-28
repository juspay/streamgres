---
name: Tickstorm
pitch: Ten thousand live alerts over real market data.
by: Streamgres team
kind: market
tags: [market data, alerts]
added: 2026-11-01
featured: true
preview: book
stats:
  - { value: '1,000–2,500', label: row writes a second }
  - { value: '10,000', label: alerts held open }
  - { value: '~5,000', label: 'live queries, as identical alerts share one' }
proves:
  - title: Write cost independent of subscribers
    body: A write reaches only the alerts it matches; the screen shows wakes per write from Streamgres's own counters.
  - title: Identical queries share work
    body: Alerts snap to a price grid; a visitor whose alert already exists is answered from the shared result.
  - title: Selective OR filters
    body: Each alert is a price band OR a large-order threshold, scoped to one coin.
screen: The market wrote 48,210 rows while you watched. Your alert woke 3 times.
sql: |
  SELECT * FROM book WHERE
       (symbol = 'BTC' AND side = 'bid' AND price >= 46430 AND price <= 46440)
    OR (symbol = 'BTC' AND qty >= 25)
---

Order books from Binance, Coinbase and Kraken land in PostgreSQL. Ten thousand price alerts stay open against Streamgres, plus one per visitor's phone. Each change wakes only the alerts it lands in.

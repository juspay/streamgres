---
name: Deep Dig
pitch: One mountain, everyone mining it at once.
by: Streamgres team
tags: [multiplayer, shared state]
added: 2026-11-01
featured: true
preview: dig
stats:
  - { value: 1 write, label: 'per tap, straight to PostgreSQL' }
  - { value: ms, label: from a tap to every phone and the big screen }
  - { value: Taps/s, label: counted live on the big screen }
proves:
  - title: Live shared state
    body: Every tap is a write, and every phone and the big screen see it within milliseconds.
  - title: Latency you can see
    body: Each phone shows how long its last tap took to reach the screens; the big screen shows the time from PostgreSQL to the screen.
---

Visitors dig down a shared mountain from their phones: dirt, rock, deep stone, and ores worth points. Every block broken is a row change that every other miner sees.

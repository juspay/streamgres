---
name: Deep Dig
pitch: One mountain, everyone mining it at once.
by: Streamgres team
kind: game
tags: [multiplayer, shared state]
added: 2026-11-01
featured: true
preview: dig
proves:
  - title: Live shared state
    body: Every tap is a write, and every phone and the big screen see it within milliseconds.
  - title: Latency you can see
    body: Each phone shows how long its last tap took to reach the screens; the big screen shows the time from PostgreSQL to the screen.
---

Visitors dig down a shared mountain from their phones: dirt, rock, deep stone, and ores worth points. Every block broken is a row change that every other miner sees.

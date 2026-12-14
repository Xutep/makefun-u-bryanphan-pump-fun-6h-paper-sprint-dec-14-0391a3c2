# Dip-Buy Sprint — Pump.fun 6H Paper Bot

[![make.fun competition](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![make.fun rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/Xutep/makefun-u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![make.fun reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/Xutep/makefun-u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)

Deterministic paper-trading bot for the make.fun bounty
[Pump.fun 6H Paper Sprint (Dec 14)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
(`pumpfun-replay/v2`, ranked by net PnL, 10 SOL paper capital).

## Strategy

- Watches every bonding curve from creation and tracks per-coin flow:
  distinct buyers/sellers, signed quote flow in recent slot windows, real
  SOL reserves, creator activity and the spot-price path.
- Main entries buy the **dip of proven coins**: real reserves at least
  5 SOL, broad distinct-buyer participation, buy-dominated flow, and price
  pulled back to 55–80% of its peak — not chasing vertical charts.
  Backtests on the dev window's four 6-hour slices favoured this over
  momentum chasing, which systematically bought local tops.
- Positions are built in tranches under the 1%-of-reserve per-batch cap
  toward a 1.2 SOL target, never averaging down, with total deployed
  capped at 6 SOL.
- Exits: stop-loss at 80% of cost, take-profit at 1.6x, a trailing stop
  once up 35%, stall/time stops, and an exit when recent sell flow
  overwhelms buy flow. No re-entry after exiting a coin.
- Small quick filler trades keep the round-trip count safely above the
  20-coin qualifying bar when the main strategy is selective.

## Running

`main.py` is the entrypoint (Python 3.13, standard library only) and speaks
`agent-fun/replay/v2` via the vendored `vendor/makefun_bot.py` shim from the
competition kit. It reads no clock, network or randomness, so two runs on
the same event stream produce identical action logs.

## License

MIT — see [LICENSE](LICENSE).

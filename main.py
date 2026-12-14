"""Deterministic Pump.fun paper-trading bot for make.fun pumpfun-replay/v2.

Strategy (written fresh for this entry):
  * Watch every bonding curve from creation and keep per-coin flow stats:
    trade counts, unique buyers/sellers, signed quote flow in recent slot
    windows, real SOL reserves and the spot price path.
  * Enter only coins that already proved demand (meaningful real reserves,
    many distinct buyers, buy-dominated flow) and have since pulled back to
    55-80% of their peak price: buying the dip of a coin with real interest,
    not chasing a vertical chart or catching a dead one.  Backtests on the
    dev window's four 6-hour slices favoured this dip entry over momentum
    chasing, which systematically bought local tops.
  * Size in tranches under the per-batch cap toward a target stake, so a
    position is built over several batches instead of one market order.
  * Exit with discipline: hard stop-loss, a trailing stop that tightens as
    profit grows, a take-profit on extreme extension, a stall/time stop for
    coins whose flow dies, and an immediate exit if sell flow overwhelms
    buy flow.  Never re-enter a coin after exiting it.
  * Guarantee the qualifying bar (>=20 round trips of >=0.01 SOL) by
    loosening entry filters late in the window if round trips are behind
    schedule, while keeping stakes small for those filler trades.

No clock, no network, no randomness: decisions depend only on the event
stream, and all iteration orders are insertion/sorted orders.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- sizing -------------------------------------------------------------
TARGET_STAKE = 1_200_000_000 # 1.2 SOL target per coin (built in tranches)
FILLER_STAKE = 30_000_000 # 0.03 SOL when only qualifying
MIN_ORDER = 12_000_000              # 0.012 SOL, above the 0.01 round-trip bar
MAX_DEPLOYED = 6_000_000_000 # cap total deployed of the 10 SOL
SLIPPAGE_BPS = 1_500                # 15%: latency is 2 slots, moves are fast

# --- entry filters ------------------------------------------------------
MIN_REAL = 5_000_000_000 # 5 SOL real reserves (order cap >= 0.05)
MAX_REAL = 45_000_000_000           # stay well below graduation (~85 SOL)
MIN_TRADES = 8
MIN_BUYERS = 5
MIN_BUY_SHARE = 0.62                # share of quote flow that is buys
MAX_AGE_SLOTS = 9_000               # ~1h; older coins rarely revive
MIN_MOMENTUM = 1.25                 # price vs creation price
MAX_MOMENTUM = 6.0                  # do not chase a vertical chart
RECENT_SLOTS = 600
MIN_PEAK_RATIO = 0.55 # price vs peak floor
MAX_PEAK_RATIO = 0.80 # <1 => only buy dips below peak
MIN_CREATOR_BUY = 0                 # creator quote bought, if required                  # ~4 min flow window
MIN_RECENT_NET = 200_000_000        # 0.4 SOL net buying in the window

# --- exits --------------------------------------------------------------
STOP_LOSS = 0.80 # sell if value < 80% of cost
TAKE_PROFIT = 1.6 # sell if value > 1.6x cost
TRAIL_ARM = 1.35                    # trailing stop arms above +35%
TRAIL_GIVEBACK = 0.78               # ...and exits 22% below the peak value
STALL_SLOTS = 1_200                 # ~17 min without a trade -> exit
MAX_HOLD_SLOTS = 6_000             # ~1.5h hard time stop
SELL_PRESSURE = 2.2                 # recent sell flow > 2.2x buy flow -> exit

WINDOW_SLOTS = 100_800              # 6h of slots in this dataset (~0.21s/slot)
QUALIFY_COINS = 30 # aim above the 20-coin bar


class Coin:
    __slots__ = (
        "mint", "created_slot", "creator", "trades", "buys", "sells",
        "buyers", "sellers", "buy_quote", "sell_quote", "flow",
        "first_price", "peak_price", "last_trade_slot", "creator_sold", "creator_buy",
    )

    def __init__(self, mint, slot, creator):
        self.mint = mint
        self.created_slot = slot
        self.creator = creator
        self.trades = 0
        self.buys = 0
        self.sells = 0
        self.buyers = set()
        self.sellers = set()
        self.buy_quote = 0
        self.sell_quote = 0
        self.flow = deque()          # (slot, signed_quote)
        self.first_price = None
        self.peak_price = 0.0
        self.last_trade_slot = slot
        self.creator_sold = False
        self.creator_buy = 0


coins = {}
entered = set()        # mints we have ever bought (no re-entry)
filler = set()         # small quick trades taken only to clear the coin bar
exited = set()         # mints fully exited
entry_slot = {}        # mint -> slot of first buy decision
peak_value_ratio = {}  # mint -> best value/cost seen while held
first_slot = None
round_trips = 0        # coins bought with >= MIN_ORDER and later sold/held


def price_of(curve):
    if curve is None or curve.virtual_token_reserves <= 0:
        return 0.0
    return curve.virtual_quote_reserves / curve.virtual_token_reserves


def sell_value(curve, tokens):
    """Approximate net SOL from selling `tokens` into the curve now."""
    if curve is None or tokens <= 0:
        return 0
    gross = curve.virtual_quote_reserves * tokens // (curve.virtual_token_reserves + tokens)
    return gross * 9875 // 10000     # ~1.25% protocol+creator fees


def recent_flow(coin, slot):
    """(buy_quote, sell_quote) inside the recent window."""
    buy = sell = 0
    for s, q in coin.flow:
        if slot - s <= RECENT_SLOTS:
            if q > 0:
                buy += q
            else:
                sell -= q
    return buy, sell


def observe(state, batch):
    global first_slot
    if first_slot is None:
        first_slot = batch["slot"]
    for e in batch["events"]:
        mint = e["mint"]
        kind = e["event"]
        if kind == "CreateEvent":
            if mint not in coins:
                coins[mint] = Coin(mint, e["slot"], e.get("creator"))
            continue
        if kind != "TradeEvent":
            continue
        coin = coins.get(mint)
        if coin is None:
            coin = coins[mint] = Coin(mint, e["slot"], e.get("creator"))
        quote = int(e.get("quote_amount") or e.get("sol_amount") or 0)
        is_buy = bool(e.get("is_buy"))
        user = e.get("user")
        coin.trades += 1
        coin.last_trade_slot = e["slot"]
        if is_buy:
            coin.buys += 1
            coin.buy_quote += quote
            if user:
                coin.buyers.add(user)
                if coin.creator and user == coin.creator:
                    coin.creator_buy += quote
            coin.flow.append((e["slot"], quote))
        else:
            coin.sells += 1
            coin.sell_quote += quote
            if user:
                coin.sellers.add(user)
                if coin.creator and user == coin.creator:
                    coin.creator_sold = True
            coin.flow.append((e["slot"], -quote))
        while coin.flow and e["slot"] - coin.flow[0][0] > RECENT_SLOTS * 2:
            coin.flow.popleft()
        p = price_of(state.curves.get(mint))
        if p > 0:
            if coin.first_price is None:
                coin.first_price = p
            if p > coin.peak_price:
                coin.peak_price = p


def entry_score(state, coin, slot, relaxed):
    """Return a ranking score if the coin passes entry filters, else None."""
    curve = state.curves.get(coin.mint)
    if curve is None or curve.complete:
        return None
    real = curve.real_quote_reserves
    age = slot - coin.created_slot
    if age < 5 or age > MAX_AGE_SLOTS:
        return None
    if coin.creator_buy < MIN_CREATOR_BUY:
        return None
    if coin.creator_sold and not relaxed:
        return None
    min_real = 800_000_000 if relaxed else MIN_REAL
    if real < min_real or real > MAX_REAL:
        return None
    if coin.trades < (5 if relaxed else MIN_TRADES):
        return None
    if len(coin.buyers) < (3 if relaxed else MIN_BUYERS):
        return None
    total = coin.buy_quote + coin.sell_quote
    if total <= 0 or coin.buy_quote / total < (0.50 if relaxed else MIN_BUY_SHARE):
        return None
    p = price_of(curve)
    if p <= 0 or not coin.first_price:
        return None
    momentum = p / coin.first_price
    if momentum < (1.0 if relaxed else MIN_MOMENTUM):
        return None
    if momentum > MAX_MOMENTUM:
        return None
    # Price must not already be collapsing from its peak.
    if coin.peak_price > 0 and not (MIN_PEAK_RATIO * coin.peak_price <= p <= MAX_PEAK_RATIO * coin.peak_price):
        return None
    buy_recent, sell_recent = recent_flow(coin, slot)
    net_recent = buy_recent - sell_recent
    if net_recent < (80_000_000 if relaxed else MIN_RECENT_NET):
        return None
    if sell_recent > buy_recent:      # distribution right now
        return None
    # Rank: broad participation and fresh net flow per unit of reserves,
    # with a mild preference for earlier momentum over late extension.
    breadth = min(len(coin.buyers), 60)
    flow_ratio = net_recent / max(real, 1)
    score = breadth * 1.0 + flow_ratio * 220.0 + min(momentum, 3.0) * 6.0
    score -= max(0.0, momentum - 3.0) * 8.0
    return score


def on_batch(state, batch):
    global round_trips
    observe(state, batch)
    slot = batch["slot"]
    caps = state.hello["caps"]
    tx = state.tx_fee_lamports()
    orders = []
    free = state.free_cash_lamports()
    elapsed = slot - (first_slot or slot)
    progress = min(1.0, elapsed / WINDOW_SLOTS)

    # Coins whose buy filled since last batch count toward qualifying.
    for mint in list(entry_slot):
        if mint in state.positions and mint not in exited:
            pass

    deployed = sum(h.cost_lamports for h in state.positions.values())
    for p in state.pending.values():
        if p.order["side"] == "buy":
            deployed += int(p.order["quote_lamports"])

    # ---- exits first ---------------------------------------------------
    selling = set()
    for mint in sorted(state.positions):
        holding = state.positions[mint]
        curve = state.curves.get(mint)
        coin = coins.get(mint)
        if curve is not None and curve.complete:
            continue                # harness closes it itself
        value = sell_value(curve, holding.token_amount)
        ratio = value / holding.cost_lamports if holding.cost_lamports else 0.0
        peak = max(peak_value_ratio.get(mint, 0.0), ratio)
        peak_value_ratio[mint] = peak
        held = slot - entry_slot.get(mint, slot)
        reason = None
        if mint in filler and (held >= 600 or ratio >= 1.15 or ratio <= 0.85):
            reason = "filler"
        elif ratio <= STOP_LOSS:
            reason = "stop"
        elif ratio >= TAKE_PROFIT:
            reason = "take"
        elif peak >= TRAIL_ARM and ratio <= peak * TRAIL_GIVEBACK:
            reason = "trail"
        elif held >= MAX_HOLD_SLOTS:
            reason = "time"
        elif coin is not None and slot - coin.last_trade_slot >= STALL_SLOTS and held > 300:
            reason = "stall"
        elif coin is not None and held > 200:
            buy_recent, sell_recent = recent_flow(coin, slot)
            if sell_recent > SELL_PRESSURE * max(buy_recent, 1) and sell_recent > 300_000_000:
                reason = "pressure"
        if reason and len(orders) < caps["max_orders_per_batch"]:
            orders.append({
                "side": "sell", "mint": mint,
                "token_amount": holding.token_amount,
                "max_slippage_bps": SLIPPAGE_BPS,
            })
            selling.add(mint)
            exited.add(mint)
            free -= tx

    # ---- add tranches to existing positions still in profit zone -------
    committed = state.committed_position_count() - len(selling)
    for mint in sorted(state.positions):
        if mint in selling or mint in filler or len(orders) >= caps["max_orders_per_batch"]:
            continue
        holding = state.positions[mint]
        if holding.cost_lamports >= TARGET_STAKE:
            continue
        curve = state.curves.get(mint)
        coin = coins.get(mint)
        if curve is None or curve.complete or coin is None:
            continue
        value = sell_value(curve, holding.token_amount)
        if holding.cost_lamports and value < 0.92 * holding.cost_lamports:
            continue                # never average down
        buy_recent, sell_recent = recent_flow(coin, slot)
        if buy_recent - sell_recent < 200_000_000:
            continue
        cap = state.max_buy_lamports(mint)
        amount = min(cap, TARGET_STAKE - holding.cost_lamports)
        if amount < MIN_ORDER or free < amount + tx or deployed + amount > MAX_DEPLOYED:
            continue
        orders.append({
            "side": "buy", "mint": mint, "quote_lamports": amount,
            "max_slippage_bps": SLIPPAGE_BPS,
        })
        free -= amount + tx
        deployed += amount

    # ---- new entries ----------------------------------------------------
    if progress > 0.93:
        return orders               # too late to open anything new
    slots_open = caps["max_open_positions"] - committed
    if slots_open <= 0 or deployed >= MAX_DEPLOYED:
        return orders
    # Pass 1: strict candidates at full stake.  Pass 2 (only when the
    # qualifying-coin pace is behind): relaxed candidates at filler stake,
    # exited quickly, purely to clear the >=20 round-trip bar with margin.
    behind = len(entered) < QUALIFY_COINS * progress - 1 and progress > 0.08
    for relaxed, stake in ((False, TARGET_STAKE), (True, FILLER_STAKE)):
        if relaxed and not behind:
            break
        candidates = []
        for mint, coin in coins.items():
            if mint in entered or mint in state.positions:
                continue
            if slot - coin.last_trade_slot > RECENT_SLOTS:
                continue
            score = entry_score(state, coin, slot, relaxed)
            if score is not None:
                candidates.append((score, mint))
        candidates.sort(key=lambda t: (-t[0], t[1]))
        for _score, mint in candidates:
            if slots_open <= 0 or len(orders) >= caps["max_orders_per_batch"]:
                break
            if relaxed and len(entered) >= QUALIFY_COINS * progress + 2:
                break
            cap = state.max_buy_lamports(mint)
            amount = min(cap, stake)
            if amount < MIN_ORDER:
                continue
            if free < amount + tx or deployed + amount > MAX_DEPLOYED:
                break
            orders.append({
                "side": "buy", "mint": mint, "quote_lamports": amount,
                "max_slippage_bps": SLIPPAGE_BPS,
            })
            entered.add(mint)
            if relaxed:
                filler.add(mint)
            entry_slot[mint] = slot
            peak_value_ratio[mint] = 0.0
            free -= amount + tx
            deployed += amount
            slots_open -= 1
    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)

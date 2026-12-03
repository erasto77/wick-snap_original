#!/usr/bin/env python3
"""
WICKSNAP ENGINE v0.1 - Intrabar Wick-Snap paper trade engine.
Stdlib only. Chartless. Dark, light UI.   Run:  python3 wicksnap_engine.py
Headless test:  python3 wicksnap_engine.py --headless --ticks 300000
Logs + settings: ~/Desktop/Log Data/   (files named SYMBOL_date_*)
Plug-in scorers: drop .py files in ./scorers/ (see PatternScorer stub below).
"""
import os, sys, json, csv, math, time, random, threading, queue, re, argparse
import importlib.util, urllib.request
from types import SimpleNamespace as NS
from datetime import datetime, timedelta, timezone
from collections import deque, Counter
try:
    from risk_guard import RiskGuard, Config as GuardCfg   # keep risk_guard.py next to this file
except Exception:
    RiskGuard = None

sys.modules.setdefault("wicksnap_engine", sys.modules[__name__])  # lets plugins import us
UTC = timezone.utc
LOGDIR = os.environ.get("WICKSNAP_DIR") or os.path.join(os.path.expanduser("~"), "Desktop", "Log Data")  # WICKSNAP_DIR = separate test folder
SETTINGS = os.path.join(LOGDIR, "settings.json")

# ---------------------------------------------------------------- symbols
# pip = pip size, contract = units per 1.00 lot, sigma = synthetic per-tick vol
SYMBOLS = {
    "EURUSD": dict(start=1.0850, pip=0.0001, contract=100000, spread=0.00008, sigma=0.00008, digits=5),
    "GBPUSD": dict(start=1.2650, pip=0.0001, contract=100000, spread=0.00012, sigma=0.00010, digits=5),
    "XAUUSD": dict(start=2650.0, pip=0.1, contract=100, spread=0.20, sigma=0.25, digits=2),
}
# UTC sessions (unique buckets so the tracker can rank them)
SESSIONS = [("Asia", 0, 7), ("London", 7, 12), ("Overlap", 12, 16), ("NY", 16, 21), ("Off", 21, 24)]
SESS_VOL = {"Asia": .6, "London": 1.2, "Overlap": 1.4, "NY": 1.1, "Off": .5}


def session_of(dt):
    for n, a, b in SESSIONS:
        if a <= dt.hour < b:
            return n
    return "Off"


# ---------------------------------------------------------------- settings
DEFAULTS = {
    "symbol": "EURUSD", "feed": "synthetic", "tf_sec": 60, "warmup_candles": 20,
    "start_equity": 10000.0, "commission_per_lot": 7.0,
    # sizing
    "lot_mode": "dynamic", "fixed_lot": 0.10, "risk_pct": 0.5,
    "min_lot": 0.01, "max_lot": 5.0, "lot_step": 0.01,
    # protection
    "max_open": 2, "daily_loss_pct": 3.0, "cooldown_sec": 5,
    # entry / scoring
    "entry_threshold": 0.5,
    "scorer_weights": {"wick": 1.0, "time": 0.7, "regime": 0.7, "pattern": 0.0, "risk": 0.0},
    "min_ext_atr": 0.4, "pb_min": 0.15, "pb_max": 0.6, "sl_buf_atr": 0.15, "min_rr": 0.7,
    # exits
    "tp1_frac": 0.5, "tp2_frac": 1.0, "partial_pct": 0.5,
    "be_buffer_cost_mult": 1.0, "exit_on_candle_close": True,
    # candle time decay (adaptive wait is clamped between wait_min and wait_max)
    "wait_min": 0.15, "wait_max": 0.45, "late_cut": 0.9,
    # cost gate (dynamic)
    "cost_base_mult": 2.0, "cost_min_mult": 1.2,
    # spread + slippage
    "spread_mult": 2.0, "max_spread_pips": 0,
    "max_slip_pips": 0.8, "slip_sigma_pips": 0.2,
    # regime
    "regime_on": True, "regime_n": 20, "er_max": 0.30, "vol_spike_max": 1.8,
    # sessions (filter default OFF; tracker always on)
    "session_filter": False, "allowed_sessions": ["London", "Overlap"],
    # news dodge. entries: "2026-12-04 13:30" or "DAILY 13:30" (UTC)
    "news_times": [], "news_before_min": 15, "news_after_min": 15, "news_close_open": True,
    "rollover_utc": "22:00", "rollover_min": 10,
    # silent alarm windows (UTC, visual only)
    "alarm_london": "10:00", "alarm_ny": "17:30", "alarm_min": 30,
    # data
    "synth": {"start": "", "tick_dt": 0.5, "ticks_per_sec": 400, "seed": 0, "save_ticks": False,
              "max_drift_pct": 4.0},   # 0 = old unbounded random walk (prices can go negative)
    "csv_path": "",
    # MT5 data feed (data only - orders stay simulated). feed_utc_offset_h = broker server time minus UTC
    "feed_utc_offset_h": 0,
    "mt5": {"mode": "live", "symbol": "", "from": "", "to": "", "host": "localhost", "port": 18812,
            "path": "", "login": 0, "password": "", "server": "", "poll_ms": 20},
    # risk guard (risk_guard.py). stop cap in pips, slip_floor in pips
    "guard": {"on": True, "max_lots": 2.5, "max_stop_pips": 0, "max_open_risk_pct": 1.0,
              "max_dd_pct": 8.0, "lock_start_pct": 1.0, "giveback": 0.4, "daily_target_pct": 6.0,
              "asia_mode": "dynamic", "cooldown_sec": 30, "cooldown_after_sl_sec": 60,
              "one_per_signal": False, "slip_base": 0.3, "slip_floor": 0.3},
    "api": {"url": "https://open.er-api.com/v6/latest/USD", "key": "", "path": "rates.EUR",
            "invert": True, "poll_sec": 30, "spread_pips": 0.8, "headers": {}},
}


def merge(base, upd):
    out = json.loads(json.dumps(base))
    for k, v in (upd or {}).items():
        out[k] = merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
    return out


def load_cfg():
    try:
        with open(SETTINGS) as f:
            return merge(DEFAULTS, json.load(f))
    except Exception:
        return merge(DEFAULTS, {})


def save_cfg(cfg):
    os.makedirs(LOGDIR, exist_ok=True)
    with open(SETTINGS, "w") as f:
        json.dump(cfg, f, indent=1)


# ---------------------------------------------------------------- scorers (plug-in)
SCORERS = {}


def register(cls):
    SCORERS[cls.name] = cls()
    return cls


class Scorer:
    """Subclass, set name, return 0..1 from score(x). Add weight in settings -> scorer_weights."""
    name = "base"

    def score(self, x):
        return 1.0


@register
class WickScorer(Scorer):
    """Instinct-style: percentile of current stretch vs recent history, penalise breakout-size and bad snap shape."""
    name = "wick"

    def score(self, x):
        ex = x.exts
        p = sum(1 for e in ex if e <= x.ext) / len(ex)
        mean = sum(ex) / len(ex)
        over = 1.0 if x.ext <= 3 * mean else max(0.2, 3 * mean / x.ext)
        shape = 1 - 0.5 * min(1, abs(x.pb - 0.35) / 0.35)
        return p * over * shape


@register
class TimeScorer(Scorer):
    """Candle time decay: full score mid-candle, fades toward the close."""
    name = "time"

    def score(self, x):
        peak = max(x.wait + 0.1, 0.5)
        if x.frac <= peak:
            return 1.0
        if x.frac < 0.9:
            return 1 - 0.9 * (x.frac - peak) / (0.9 - peak)
        return 0.05


@register
class RegimeScorer(Scorer):
    name = "regime"

    def score(self, x):
        lim = 1.5 * x.cfg["er_max"]
        return max(0.0, min(1.0, (lim - x.er) / lim))


@register
class PatternScorer(Scorer):
    """STUB - neutral. Plug in candle/pattern logic here (or in ./scorers/*.py)."""
    name = "pattern"


@register
class RiskScorer(Scorer):
    """STUB - neutral. Plug in exposure/correlation/drawdown-aware scoring here."""
    name = "risk"


def load_plugins():
    d = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scorers")
    if not os.path.isdir(d):
        return
    for fn in sorted(os.listdir(d)):
        if fn.endswith(".py"):
            try:
                sp = importlib.util.spec_from_file_location("plug_" + fn[:-3], os.path.join(d, fn))
                m = importlib.util.module_from_spec(sp)
                sp.loader.exec_module(m)
            except Exception as e:
                print("plugin failed", fn, e)


def combine(x, weights):
    """Weighted geometric mean: any near-zero score vetoes the trade."""
    num = den = 0.0
    parts = {}
    for n, w in weights.items():
        if w <= 0 or n not in SCORERS:
            continue
        v = min(1.0, max(0.001, float(SCORERS[n].score(x))))
        parts[n] = round(v, 2)
        num += w * math.log(v)
        den += w
    return (math.exp(num / den) if den else 1.0), parts


# ---------------------------------------------------------------- news / rollover
class News:
    def __init__(self, c):
        self.once, self.daily = [], []
        for x in c["news_times"]:
            try:
                x = x.strip()
                if x.upper().startswith("DAILY"):
                    h, m = x.split()[1].split(":")
                    self.daily.append((int(h), int(m)))
                else:
                    self.once.append(datetime.strptime(x, "%Y-%m-%d %H:%M").replace(tzinfo=UTC))
            except Exception:
                pass
        self.b = timedelta(minutes=c["news_before_min"])
        self.a = timedelta(minutes=c["news_after_min"])
        h, m = c["rollover_utc"].split(":")
        self.roll = (int(h), int(m))
        self.rm = c["rollover_min"] * 60

    def state(self, dt):
        ev = list(self.once)
        for h, m in self.daily:
            base = dt.replace(hour=h, minute=m, second=0, microsecond=0)
            ev += [base + timedelta(days=d) for d in (-1, 0, 1)]
        for e in ev:
            if e - self.b <= dt <= e + self.a:
                return "news"
        r = dt.replace(hour=self.roll[0], minute=self.roll[1], second=0, microsecond=0)
        if abs((dt - r).total_seconds()) <= self.rm:
            return "rollover"
        return None


# ---------------------------------------------------------------- logging
class Log:
    HDR = ["id", "open", "close", "side", "lots", "entry", "sl", "tp1", "tp2",
           "reason", "pnl", "score", "session", "hour", "slip_pips"]

    def __init__(self, sym):
        os.makedirs(LOGDIR, exist_ok=True)
        self.base = os.path.join(LOGDIR, f"{sym}_{datetime.now():%Y-%m-%d}")
        self.q = queue.Queue()
        self.ef = open(self.base + "_events.log", "a", buffering=1)
        new = not os.path.exists(self.base + "_trades.csv")
        self.tf = open(self.base + "_trades.csv", "a", newline="")
        self.tw = csv.writer(self.tf)
        if new:
            self.tw.writerow(self.HDR)

    def ev(self, m):
        self.ef.write(m + "\n")
        self.q.put(m)

    def trade(self, row):
        self.tw.writerow(row)
        self.tf.flush()

    def sessions(self, rows):
        with open(self.base + "_sessions.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["kind", "name", "trades", "win_pct", "net_pnl", "avg_pnl"])
            w.writerows(rows)

    def close(self):
        for f in (self.ef, self.tf):
            try:
                f.close()
            except Exception:
                pass


# ---------------------------------------------------------------- engine
class Engine:
    def __init__(self, cfg, log):
        self.c, self.log = cfg, log
        sp = SYMBOLS[cfg["symbol"]]
        self.pip, self.contract, self.dg = sp["pip"], sp["contract"], sp["digits"]
        self.comm_px = cfg["commission_per_lot"] / self.contract  # commission in price units
        self.news = News(cfg)
        self.lock = threading.RLock()
        self.bal = cfg["start_equity"]
        self.pos, self.hist = [], deque(maxlen=300)
        self.cd = None
        self.f = None
        self.t = datetime.now(UTC)
        self.bid = self.ask = self.lastmid = 0.0
        self.sp_ema = None
        self.slip_ema = cfg["slip_sigma_pips"] * self.pip
        self.skips = Counter()
        self.stats = {}
        self.closed = deque(maxlen=20)
        self.nid = self.ntr = self.nw = self.ticks = 0
        self.day = None
        self.day_eq = self.bal
        self.dd = 0.0
        self.halt = False
        self.last_entry = 0.0
        self.blk = None
        self._bk = -1
        self.regime, self.er, self.alarm = "warmup", 0.0, ""
        self.rnd = random.Random(cfg["synth"]["seed"] or None)
        self.guard, self.sig = None, 0
        g = cfg.get("guard", {})
        if RiskGuard and g.get("on"):
            o = {k: v for k, v in g.items() if k not in ("on", "max_stop_pips", "max_lots")}
            self.guard = RiskGuard(GuardCfg(
                risk_pct=cfg["risk_pct"], contract=self.contract, pip=self.pip, min_lots=cfg["min_lot"],
                max_lots=min(g.get("max_lots", cfg["max_lot"]), cfg["max_lot"]),
                max_stop=g.get("max_stop_pips", 8) * self.pip,
                daily_loss_pct=cfg["daily_loss_pct"], max_open=cfg["max_open"], **o), cfg["start_equity"])

    # --- helpers
    def e(self, msg):
        self.log.ev(f"[{self.t:%m-%d %H:%M:%S}] {msg}")

    def px(self, x):
        return f"{x:.{self.dg}f}"

    def equity(self):
        eq = self.bal
        for p in self.pos:
            if p.side == "long":
                eq += (self.bid - p.entry) * self.contract * p.lots
            else:
                eq += (p.entry - self.ask) * self.contract * p.lots
        return eq

    def slip(self):
        s = abs(self.rnd.gauss(0, self.c["slip_sigma_pips"])) * self.pip
        if self.rnd.random() < 0.01:
            s *= 6  # rare slippage spike
        return s

    def rlot(self, x):
        st = self.c["lot_step"]
        return round(math.floor(x / st + 1e-9) * st, 2)

    # --- main tick
    def on_tick(self, t, bid, ask):
        with self.lock:
            self.t, self.bid, self.ask = t, bid, ask
            mid, sp = (bid + ask) / 2, ask - bid
            self.ticks += 1
            self.sp_ema = sp if self.sp_ema is None else self.sp_ema * 0.995 + sp * 0.005
            if t.date() != self.day:
                self.day, self.day_eq, self.halt = t.date(), self.equity(), False
                self.e(f"NEW DAY {self.day} start equity {self.day_eq:.2f}")
            ts, tf = t.timestamp(), self.c["tf_sec"]
            cs = ts - ts % tf
            if self.cd is None or cs != self.cd["s"]:
                if self.cd:
                    self.close_candle()
                    if self.c["exit_on_candle_close"]:
                        self.close_all("candle_end")
                self.cd = dict(s=cs, o=mid, h=mid, l=mid, th=ts, tl=ts)
            cd = self.cd
            if mid > cd["h"]:
                cd["h"], cd["th"] = mid, ts
            if mid < cd["l"]:
                cd["l"], cd["tl"] = mid, ts
            self.update_block(t)
            self.manage(bid, ask)
            self.kill_check()
            self.guard_check()
            self.alarm_check(t)
            if not self.halt:
                self.try_entry(mid, bid, ask, sp, ts, t)
            self.lastmid = mid

    # --- candle close + features
    def close_candle(self):
        cd, tf = self.cd, self.c["tf_sec"]
        eu, ed = cd["h"] - cd["o"], cd["o"] - cd["l"]
        te = (cd["th"] if eu >= ed else cd["tl"]) - cd["s"]
        self.hist.append(dict(o=cd["o"], h=cd["h"], l=cd["l"], c=self.lastmid, eu=eu, ed=ed, tf=te / tf))
        if len(self.hist) >= self.c["warmup_candles"]:
            self.f = self.feats()

    def feats(self):
        c, H = self.c, list(self.hist)
        n = c["regime_n"]
        rng = [x["h"] - x["l"] for x in H]
        r14, r5, rn = rng[-14:], rng[-5:], rng[-n:]
        atr = sum(r14) / len(r14)
        atr_s, atr_l = sum(r5) / len(r5), sum(rn) / len(rn)
        cl = [x["c"] for x in H[-(n + 1):]]
        path = sum(abs(cl[i] - cl[i - 1]) for i in range(1, len(cl)))
        er = abs(cl[-1] - cl[0]) / path if path > 0 else 0.0
        vs = atr_s / atr_l if atr_l else 1.0
        fr = sorted(x["tf"] for x in H[-50:])
        wait = min(max(fr[len(fr) // 4], c["wait_min"]), c["wait_max"])  # adaptive formation wait
        self.er = er
        ok = er <= c["er_max"] and vs <= c["vol_spike_max"]
        self.regime = "RANGE" if ok else ("TREND" if er > c["er_max"] else "VOL-SPIKE")
        return NS(atr=atr, er=er, vs=vs, wait=wait, ok=ok,
                  exts=[max(x["eu"], x["ed"]) for x in H[-100:]])

    # --- news / rollover
    def update_block(self, t):
        k = int(t.timestamp())
        if k == self._bk:
            return
        self._bk = k
        st = self.news.state(t)
        if st and not self.blk:
            self.e(f"BLOCK {st} window start")
            if self.c["news_close_open"] and self.pos:
                self.close_all(st)
        elif not st and self.blk:
            self.e("BLOCK window end")
        self.blk = st

    def alarm_check(self, t):
        c, a, now = self.c, "", t.hour * 60 + t.minute
        for nm, key in (("LONDON MID", "alarm_london"), ("NY MID", "alarm_ny")):
            h, m = c[key].split(":")
            if abs(now - (int(h) * 60 + int(m))) <= c["alarm_min"] / 2:
                a = nm
        if a != self.alarm:
            self.alarm = a
            if a:
                self.e(f"ALARM (silent) {a} window")

    # --- protection
    def kill_check(self):
        if self.halt or self.day_eq <= 0:
            return
        self.dd = (self.day_eq - self.equity()) / self.day_eq * 100
        if self.dd >= self.c["daily_loss_pct"]:
            self.close_all("KILL")
            self.halt = True
            self.e(f"KILL SWITCH dd {self.dd:.2f}% >= {self.c['daily_loss_pct']}% - halted until next day")

    def guard_check(self):
        if self.guard and not self.halt:
            r = self.guard.live_check(self.t, self.equity())
            if r:
                self.close_all(r)
                self.halt = True
                self.skip("G:" + r)
                self.e(f"GUARD {r} - closed all, halted until next day")

    # --- entries
    def skip(self, r):
        self.skips[r] += 1

    def cost_mult(self):
        c, m = self.c, self.c["cost_base_mult"]
        if len(self.closed) >= 8:  # dynamic: worse recent expectancy -> stricter gate
            m *= 1.5 if sum(self.closed) / len(self.closed) < 0 else 0.85
        return max(m, c["cost_min_mult"])

    def size(self, risk, score):
        c = self.c
        if c["lot_mode"] == "fixed":
            lots = c["fixed_lot"]
        else:
            lots = self.equity() * c["risk_pct"] / 100 * (0.5 + score) / (risk * self.contract)
        lots = min(self.rlot(lots), c["max_lot"])
        return lots if lots >= c["min_lot"] else 0.0

    def try_entry(self, mid, bid, ask, sp, ts, t):
        c = self.c
        if self.f is None:
            return self.skip("warmup")
        if len(self.pos) >= c["max_open"]:
            return self.skip("max_open")
        if ts - self.last_entry < c["cooldown_sec"]:
            return
        if self.blk:
            return self.skip(self.blk)
        ses = session_of(t)
        if c["session_filter"] and ses not in c["allowed_sessions"]:
            return self.skip("session")
        if sp > c["spread_mult"] * self.sp_ema or (c["max_spread_pips"] and sp > c["max_spread_pips"] * self.pip):
            return self.skip("spread")
        f = self.f
        if c["regime_on"] and not f.ok:
            return self.skip("regime")
        cd = self.cd
        frac = (ts - cd["s"]) / c["tf_sec"]
        if frac < f.wait:
            return self.skip("wait")
        if frac > c["late_cut"]:
            return self.skip("late")
        best = None
        for side in ("short", "long"):
            short = side == "short"
            ext = cd["h"] - cd["o"] if short else cd["o"] - cd["l"]
            if ext < c["min_ext_atr"] * f.atr:
                continue
            extreme = cd["h"] if short else cd["l"]
            pb = ((extreme - mid) if short else (mid - extreme)) / ext
            if not (c["pb_min"] <= pb <= c["pb_max"]):
                continue
            entry = bid if short else ask
            room = (entry - cd["o"]) if short else (cd["o"] - entry)
            if room <= 0:
                continue
            buf = c["sl_buf_atr"] * f.atr
            sl = extreme + buf if short else extreme - buf
            risk = abs(sl - entry)
            if risk <= 0:
                continue
            x = NS(side=side, ext=ext, pb=pb, frac=frac, wait=f.wait, exts=f.exts, er=f.er,
                   atr=f.atr, cfg=c, session=ses, room=room, risk=risk, hist=self.hist)
            score, parts = combine(x, c["scorer_weights"])
            if score < c["entry_threshold"]:
                self.skip("score")
                continue
            expected = room * (c["partial_pct"] * c["tp1_frac"] + (1 - c["partial_pct"]) * c["tp2_frac"])
            cost = sp + 2 * self.slip_ema + self.comm_px
            if expected < self.cost_mult() * cost:
                self.skip("cost")
                continue
            if expected / risk < c["min_rr"]:
                self.skip("rr")
                continue
            if best is None or score > best[0]:
                sgn = -1 if short else 1
                best = (score, parts, side, entry, sl, entry + sgn * c["tp1_frac"] * room,
                        entry + sgn * c["tp2_frac"] * room, risk)
        if best:
            self.open(best, ses, ts, t, bid, ask)

    def open(self, b, ses, ts, t, bid, ask):
        score, parts, side, entry, sl, tp1, tp2, risk = b
        lots = self.size(risk, score)
        if not lots:
            return self.skip("size")
        slip = self.slip()
        if self.guard:
            if not self.guard.slip_ok(slip / self.pip, t):
                return self.skip("G:slippage")
            d = self.guard.check_entry(t, self.equity(), risk, ses, regime_ok=self.f.ok)
            if not d.allow:
                return self.skip("G:" + d.reason)
            lots = d.lots if self.c["lot_mode"] == "dynamic" else min(lots, d.lots)
        if slip > self.c["max_slip_pips"] * self.pip:
            self.skip("slippage")
            self.e(f"REJECT slippage {slip / self.pip:.2f} pips")
            return
        self.slip_ema = self.slip_ema * 0.9 + slip * 0.1
        fill = entry - slip if side == "short" else entry + slip  # adverse fill
        comm = self.c["commission_per_lot"] * lots
        self.nid += 1
        p = NS(id=self.nid, side=side, lots=lots, entry=fill, sl=sl, tp1=tp1, tp2=tp2, t=t,
               realized=-comm, partial=False, score=score, ses=ses, hour=t.hour, slip=slip, reason="")
        self.bal -= comm
        self.pos.append(p)
        self.last_entry = ts
        if self.guard:
            self.guard.on_open(p.id, t, lots, risk)
        self.e(f"OPEN #{p.id} {side} {lots} @ {self.px(fill)} sl {self.px(sl)} tp1 {self.px(tp1)} "
               f"tp2 {self.px(tp2)} score {score:.2f} {parts} slip {slip / self.pip:.2f}p {ses}")

    # --- exits
    def manage(self, bid, ask):
        c = self.c
        for p in list(self.pos):
            long = p.side == "long"
            px = bid if long else ask
            if (px <= p.sl) if long else (px >= p.sl):
                s = self.slip()
                self.exit(p, p.lots, p.sl - s if long else p.sl + s, "BE" if p.partial else "SL")
                continue
            if not p.partial and ((px >= p.tp1) if long else (px <= p.tp1)):
                part = self.rlot(p.lots * c["partial_pct"])
                if part >= c["min_lot"] and p.lots - part >= c["min_lot"]:
                    self.exit(p, part, p.tp1, "TP1")
                p.partial = True
                be = c["be_buffer_cost_mult"] * (self.sp_ema + self.comm_px)
                p.sl = p.entry + be if long else p.entry - be
            if (px >= p.tp2) if long else (px <= p.tp2):
                self.exit(p, p.lots, p.tp2, "TP2")

    def close_all(self, reason):
        for p in list(self.pos):
            self.exit(p, p.lots, self.bid if p.side == "long" else self.ask, reason)

    def exit(self, p, lots, price, reason):
        d = (price - p.entry) if p.side == "long" else (p.entry - price)
        pnl = d * self.contract * lots
        self.bal += pnl
        p.realized += pnl
        p.lots = round(p.lots - lots, 2)
        if p.lots >= self.c["min_lot"] / 2:
            self.e(f"PARTIAL #{p.id} {reason} {lots} @ {self.px(price)} pnl {pnl:+.2f} -> SL to BE")
            return
        self.pos.remove(p)
        p.reason = reason
        self.closed.append(p.realized)
        if self.guard:
            self.guard.on_close(p.id, self.t, p.realized, p.ses)
        self.ntr += 1
        self.nw += p.realized > 0
        for k in (("S", p.ses), ("H", p.hour)):
            s = self.stats.setdefault(k, dict(n=0, w=0, pnl=0.0))
            s["n"] += 1
            s["w"] += p.realized > 0
            s["pnl"] += p.realized
        self.log.trade([p.id, f"{p.t:%Y-%m-%d %H:%M:%S}", f"{self.t:%Y-%m-%d %H:%M:%S}", p.side,
                        round(p.lots + lots, 2), self.px(p.entry), self.px(p.sl), self.px(p.tp1),
                        self.px(p.tp2), reason, f"{p.realized:.2f}", f"{p.score:.2f}", p.ses, p.hour,
                        f"{p.slip / self.pip:.2f}"])
        self.e(f"CLOSE #{p.id} {reason} pnl {p.realized:+.2f} bal {self.bal:.2f}")

    # --- session tracker
    def table(self):
        rows = []
        for n, _, _ in SESSIONS:
            s = self.stats.get(("S", n))
            if s:
                rows.append(("Session", n, s["n"], round(100 * s["w"] / s["n"]), round(s["pnl"], 2), round(s["pnl"] / s["n"], 2)))
        rows.sort(key=lambda r: -r[4])
        hrs = []
        for h in range(24):
            s = self.stats.get(("H", h))
            if s:
                hrs.append(("Hour UTC", f"{h:02d}:00", s["n"], round(100 * s["w"] / s["n"]), round(s["pnl"], 2), round(s["pnl"] / s["n"], 2)))
        hrs.sort(key=lambda r: -r[4])
        return rows + hrs

    def save(self):
        with self.lock:
            self.log.sessions(self.table())

    def snapshot(self):
        with self.lock:
            eq = self.equity()
            return dict(t=self.t, eq=eq, bal=self.bal, day=eq - self.day_eq, dd=self.dd, n=len(self.pos),
                        trades=self.ntr, wins=self.nw, ses=session_of(self.t), regime=self.regime,
                        er=self.er, halt=self.halt, blk=self.blk, alarm=self.alarm, ticks=self.ticks,
                        skips=dict(self.skips), table=self.table(), spread=(self.ask - self.bid) / self.pip,
                        pos=[(p.id, p.side, p.lots, self.px(p.entry), self.px(p.sl), self.px(p.tp1), self.px(p.tp2),
                              round(((self.bid - p.entry) if p.side == "long" else (p.entry - self.ask)) * self.contract * p.lots, 2),
                              round(p.score, 2), "BE" if p.partial else "open") for p in self.pos])


# ---------------------------------------------------------------- feeds
def parse_time(x):
    try:
        return datetime.fromtimestamp(float(x), UTC)
    except ValueError:
        x = x.strip().replace("Z", "")
        if re.match(r"^\d{4}\.\d{2}\.\d{2}", x):
            x = x.replace(".", "-", 2)
        d = datetime.fromisoformat(x)
        return d if d.tzinfo else d.replace(tzinfo=UTC)


def pace(tps, i):
    if tps > 0:
        n = max(1, tps // 100)
        if i % n == 0:
            time.sleep(n / tps)


class SynthFeed:
    """Synthetic ticks: mean-reverting 'range' regimes + drifting trends, session vol, news/rollover bursts."""

    def __init__(self, cfg, news, max_ticks=0):
        self.c, self.news, self.max = cfg, news, max_ticks

    def run(self, on_tick, stop, log):
        c, sy = self.c, self.c["synth"]
        sp = SYMBOLS[c["symbol"]]
        rnd = random.Random(sy["seed"] or None)
        t = parse_time(sy["start"]) if sy["start"] else datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
        px = anchor = sp["start"]
        reg, left, i = "range", 0, 0
        out = None
        if sy["save_ticks"]:
            out = open(os.path.join(LOGDIR, f"{c['symbol']}_{datetime.now():%Y-%m-%d}_ticks.csv"), "w", newline="")
            out.write("time,bid,ask\n")
        while not stop.is_set() and (not self.max or i < self.max):
            i += 1
            t += timedelta(seconds=sy["tick_dt"])
            if left <= 0:
                reg = rnd.choices(["range", "up", "down"], [.7, .15, .15])[0]
                left, anchor = rnd.randint(600, 6000), px
                if sy.get("max_drift_pct", 0) and abs(px - sp["start"]) > sy["max_drift_pct"] / 100 * sp["start"]:  # keep price near start
                    reg = "down" if px > sp["start"] else "up"
            left -= 1
            st = self.news.state(t)
            m = SESS_VOL[session_of(t)] * (3 if st == "news" else 1.5 if st == "rollover" else 1)
            sg = sp["sigma"] * m
            if reg == "range":
                anchor += sg * 0.1 * rnd.gauss(0, 1)
                px += 0.03 * (anchor - px) + sg * rnd.gauss(0, 1)
            else:
                px += (0.35 if reg == "up" else -0.35) * sg + 1.1 * sg * rnd.gauss(0, 1)
            spm = (3 if st == "news" else 6 if st == "rollover" else 1.8 if session_of(t) == "Off" else 1)
            s = sp["spread"] * spm * (0.8 + 0.4 * rnd.random())
            bid, ask = round(px - s / 2, sp["digits"]), round(px + s / 2, sp["digits"])
            if out:
                out.write(f"{t.isoformat()},{bid},{ask}\n")
            on_tick(t, bid, ask)
            pace(sy["ticks_per_sec"], i)
        if out:
            out.close()


class CsvFeed:
    """Ingest ticks: header time,bid,ask  or  time,price. Time = epoch, ISO, or MT5 'YYYY.MM.DD HH:MM:SS'."""

    def __init__(self, cfg):
        self.c = cfg

    def run(self, on_tick, stop, log):
        sp = SYMBOLS[self.c["symbol"]]
        half = sp["spread"] / 2
        i = 0
        with open(self.c["csv_path"], newline="") as f:
            for r in csv.reader(f):
                if stop.is_set():
                    break
                try:
                    t = parse_time(r[0]) - timedelta(hours=self.c["feed_utc_offset_h"])
                    if len(r) >= 3:
                        bid, ask = float(r[1]), float(r[2])
                    else:
                        p = float(r[1])
                        bid, ask = p - half, p + half
                except Exception:
                    continue  # header / bad row
                i += 1
                on_tick(t, bid, ask)
                pace(self.c["synth"]["ticks_per_sec"], i)
        log.ev(f"CSV feed finished, {i} ticks")


class Mt5Feed:
    """Ticks from a MetaTrader 5 terminal (free with any demo account).
    Needs `pip install MetaTrader5` (Windows) or `pip install mt5linux` + its server inside Wine (Linux).
    mode live: polls the newest tick.  mode history: replays copy_ticks_range from..to (UTC)."""

    def __init__(self, cfg):
        self.c = cfg

    def _connect(self):
        m = self.c["mt5"]
        try:
            import MetaTrader5 as mt5
        except ImportError:
            try:
                from mt5linux import MetaTrader5
                mt5 = MetaTrader5(host=m["host"], port=m["port"])
            except ImportError:
                raise RuntimeError("install MetaTrader5 (Windows) or mt5linux (Linux + Wine bridge)")
        kw = {k: m[k] for k in ("path", "server") if m.get(k)}
        if m.get("login"):
            kw.update(login=int(m["login"]), password=os.environ.get("MT5_PASSWORD") or m.get("password", ""))
        if not mt5.initialize(**kw):
            raise RuntimeError(f"MT5 initialize failed: {mt5.last_error()}")
        return mt5

    def run(self, on_tick, stop, log):
        c, m = self.c, self.c["mt5"]
        mt5 = self._connect()
        sym = m["symbol"] or c["symbol"]
        off, n = timedelta(hours=c["feed_utc_offset_h"]), 0
        try:
            if not mt5.symbol_select(sym, True):
                raise RuntimeError(f"symbol {sym} not found - set mt5.symbol to your broker's name (e.g. XAUUSDm)")
            log.ev(f"MT5 connected {sym} mode={m['mode']}")
            if m["mode"] == "history":
                t0 = parse_time(m["from"])
                t1 = parse_time(m["to"]) if m["to"] else datetime.now(UTC)
                while t0 < t1 and not stop.is_set():
                    d1 = min(t0 + timedelta(days=1), t1)
                    ticks = mt5.copy_ticks_range(sym, t0, d1, mt5.COPY_TICKS_ALL)
                    for r in (ticks if ticks is not None else []):
                        if stop.is_set():
                            break
                        bid, ask = float(r["bid"]), float(r["ask"])
                        if bid <= 0 or ask < bid:
                            continue  # trade-only / bad tick
                        n += 1
                        on_tick(datetime.fromtimestamp(r["time_msc"] / 1000, UTC) - off, bid, ask)
                        pace(c["synth"]["ticks_per_sec"], n)
                    t0 = d1
            else:
                last = 0
                while not stop.is_set():
                    tk = mt5.symbol_info_tick(sym)
                    if tk and tk.time_msc != last and tk.bid > 0 and tk.ask >= tk.bid:
                        last = tk.time_msc
                        n += 1
                        on_tick(datetime.fromtimestamp(tk.time_msc / 1000, UTC) - off, tk.bid, tk.ask)
                    stop.wait(m["poll_ms"] / 1000)
        finally:
            try:
                mt5.shutdown()
            except Exception:
                pass
        log.ev(f"MT5 feed finished, {n} ticks")


class ApiFeed:
    """Polls a free FX API. Slow feeds are for wiring tests only - use synthetic/CSV to test logic."""

    def __init__(self, cfg):
        self.c = cfg

    def run(self, on_tick, stop, log):
        a, pip = self.c["api"], SYMBOLS[self.c["symbol"]]["pip"]
        while not stop.is_set():
            try:
                hd = {k: str(v).replace("{KEY}", a["key"]) for k, v in a["headers"].items()}
                hd.setdefault("User-Agent", "wicksnap")
                req = urllib.request.Request(a["url"].replace("{KEY}", a["key"]), headers=hd)
                v = json.load(urllib.request.urlopen(req, timeout=10))
                for k in a["path"].split("."):
                    v = v[int(k)] if isinstance(v, list) else v[k]
                v = float(v)
                v = 1 / v if a["invert"] else v
                h = a["spread_pips"] * pip / 2
                on_tick(datetime.now(UTC), v - h, v + h)
            except Exception as e:
                log.ev(f"API error: {e}")
            stop.wait(a["poll_sec"])


# ---------------------------------------------------------------- runner
class Runner:
    def __init__(self, cfg, max_ticks=0):
        self.c, self.max = cfg, max_ticks
        self.engine = self.log = self.th = None
        self.stop_ev = threading.Event()

    def running(self):
        return bool(self.th and self.th.is_alive())

    def start(self):
        c = self.c
        load_plugins()
        self.stop_ev.clear()
        self.log = Log(c["symbol"])
        self.engine = Engine(c, self.log)
        feed = {"synthetic": lambda: SynthFeed(c, self.engine.news, self.max),
                "csv": lambda: CsvFeed(c), "api": lambda: ApiFeed(c),
                "mt5": lambda: Mt5Feed(c)}[c["feed"]]()
        self.log.ev(f"START {c['symbol']} feed={c['feed']} mode={c['lot_mode']} max_open={c['max_open']} "
                    f"kill={c['daily_loss_pct']}%")
        self.th = threading.Thread(target=self._run, args=(feed,), daemon=True)
        self.th.start()

    def _run(self, feed):
        try:
            feed.run(self.engine.on_tick, self.stop_ev, self.log)
        except Exception as e:
            self.log.ev(f"FEED ERROR: {e}")
        self.engine.save()

    def stop(self):
        self.stop_ev.set()
        if self.th:
            self.th.join(3)
        if self.engine:
            self.engine.save()
        if self.log:
            self.log.ev("STOPPED")


# ---------------------------------------------------------------- UI (dark, no charts)
BG, PN, BD, FG, DIM = "#0d1117", "#161b22", "#30363d", "#c9d1d9", "#8b949e"
GN, RD, AM, BL = "#3fb950", "#f85149", "#d29922", "#58a6ff"


def run_ui():
    import tkinter as tk
    from tkinter import ttk, messagebox, filedialog
    cfg = load_cfg()
    runner = Runner(cfg)
    root = tk.Tk()
    root.title("WickSnap Engine")
    root.geometry("980x640")
    root.configure(bg=BG)
    st = ttk.Style()
    st.theme_use("clam")
    st.configure(".", background=BG, foreground=FG, fieldbackground=PN, bordercolor=BD,
                 lightcolor=BD, darkcolor=BD, troughcolor=PN, font=("Consolas", 10))
    st.configure("Treeview", background=PN, fieldbackground=PN, foreground=FG, rowheight=20, borderwidth=0)
    st.configure("Treeview.Heading", background=BD, foreground=FG, relief="flat")
    st.map("Treeview", background=[("selected", "#1f6feb")])
    st.configure("TNotebook", background=BG, borderwidth=0)
    st.configure("TNotebook.Tab", background=PN, foreground=DIM, padding=(10, 3))
    st.map("TNotebook.Tab", background=[("selected", BD)], foreground=[("selected", FG)])
    st.configure("TButton", background=BD, foreground=FG, padding=4, borderwidth=0)
    st.map("TButton", background=[("active", "#3b434d")])
    st.configure("TCombobox", arrowcolor=FG)

    top = tk.Frame(root, bg=BG)
    top.pack(fill="x", padx=8, pady=6)
    sym = ttk.Combobox(top, values=list(SYMBOLS), width=9, state="readonly")
    sym.set(cfg["symbol"])
    feed = ttk.Combobox(top, values=["synthetic", "csv", "api", "mt5"], width=10, state="readonly")
    feed.set(cfg["feed"])
    sym.pack(side="left", padx=2)
    feed.pack(side="left", padx=2)
    bstart, bstop = ttk.Button(top, text="Start"), ttk.Button(top, text="Stop")
    bstart.pack(side="left", padx=6)
    bstop.pack(side="left")
    banner = tk.Label(top, text="", bg=BG, fg=AM, font=("Consolas", 10, "bold"))
    banner.pack(side="right")

    tiles = tk.Frame(root, bg=BG)
    tiles.pack(fill="x", padx=8)
    V = {}
    for k in ("Equity", "Day P/L", "DD %", "Open", "Trades", "Win %", "Session", "Regime", "Spread", "Sim time"):
        f = tk.Frame(tiles, bg=PN, padx=8, pady=4)
        f.pack(side="left", padx=2, fill="x", expand=True)
        tk.Label(f, text=k, bg=PN, fg=DIM, font=("Consolas", 8)).pack(anchor="w")
        V[k] = tk.Label(f, text="-", bg=PN, fg=FG, font=("Consolas", 11, "bold"))
        V[k].pack(anchor="w")

    nb = ttk.Notebook(root)
    nb.pack(fill="both", expand=True, padx=8, pady=8)

    def tree(cols, widths):
        fr = tk.Frame(nb, bg=BG)
        tv = ttk.Treeview(fr, columns=cols, show="headings")
        for c_, w in zip(cols, widths):
            tv.heading(c_, text=c_)
            tv.column(c_, width=w, anchor="w")
        tv.pack(fill="both", expand=True)
        return fr, tv

    fp, tp = tree(("id", "side", "lots", "entry", "sl", "tp1", "tp2", "float", "score", "state"), (40, 60, 60, 90, 90, 90, 90, 80, 60, 60))
    fs, ts_ = tree(("kind", "name", "trades", "win%", "net", "avg"), (90, 90, 70, 70, 90, 90))
    fk, tk_ = tree(("reason", "count"), (160, 80))
    nb.add(fp, text="Positions")
    nb.add(fs, text="Sessions (best first)")
    nb.add(fk, text="Skips")
    logt = tk.Text(nb, bg=PN, fg=FG, bd=0, font=("Consolas", 9), wrap="none")
    nb.add(logt, text="Log")
    sf = tk.Frame(nb, bg=BG)
    nb.add(sf, text="Settings")
    stx = tk.Text(sf, bg=PN, fg=FG, insertbackground=FG, bd=0, font=("Consolas", 9))
    stx.pack(fill="both", expand=True)
    stx.insert("1.0", json.dumps(cfg, indent=1))

    def apply_settings():
        nonlocal cfg
        try:
            cfg = merge(DEFAULTS, json.loads(stx.get("1.0", "end")))
        except Exception as e:
            return messagebox.showerror("Settings", f"Invalid JSON: {e}")
        save_cfg(cfg)
        sym.set(cfg["symbol"])
        feed.set(cfg["feed"])
        messagebox.showinfo("Settings", "Saved. Applies on next Start.")

    ttk.Button(sf, text="Save settings", command=apply_settings).pack(anchor="e", pady=4)

    # ---- Data tab: CSV / API / MT5 / synthetic ingestion without editing JSON
    dtab = tk.Frame(nb, bg=BG)
    nb.add(dtab, text="Data")
    E = {}
    FIELDS = [("CSV path (time,bid,ask)", ("csv_path",)), ("API url", ("api", "url")), ("API key", ("api", "key")),
              ("API json path", ("api", "path")), ("API poll sec", ("api", "poll_sec")),
              ("MT5 mode (live|history)", ("mt5", "mode")), ("MT5 symbol (broker name)", ("mt5", "symbol")),
              ("MT5 from (UTC)", ("mt5", "from")), ("MT5 to (UTC)", ("mt5", "to")),
              ("MT5 host", ("mt5", "host")), ("MT5 port", ("mt5", "port")),
              ("Broker UTC offset (h)", ("feed_utc_offset_h",)), ("Synth seed", ("synth", "seed")),
              ("Synth ticks/sec", ("synth", "ticks_per_sec")), ("Synth start", ("synth", "start"))]

    def getv(k):
        v = cfg
        for x in k:
            v = v[x]
        return v

    for r, (lab, k) in enumerate(FIELDS):
        tk.Label(dtab, text=lab, bg=BG, fg=DIM, font=("Consolas", 9)).grid(row=r, column=0, sticky="w", padx=6, pady=2)
        e = tk.Entry(dtab, bg=PN, fg=FG, insertbackground=FG, bd=0, width=54, font=("Consolas", 9))
        e.insert(0, str(getv(k)))
        e.grid(row=r, column=1, sticky="w")
        E[k] = e

    def browse():
        f = filedialog.askopenfilename(filetypes=[("Tick CSV", "*.csv *.txt"), ("All", "*")])
        if f:
            E[("csv_path",)].delete(0, "end")
            E[("csv_path",)].insert(0, f)
            feed.set("csv")

    def save_data():
        for k, e in E.items():
            old, t = getv(k), e.get().strip()
            if isinstance(old, (int, float)) and not isinstance(old, bool):
                try:
                    new = int(t)
                except ValueError:
                    try:
                        new = float(t)
                    except ValueError:
                        return messagebox.showerror("Data", f"Number needed: {'.'.join(k)}")
            else:
                new = t
            d = cfg
            for x in k[:-1]:
                d = d[x]
            d[k[-1]] = new
        cfg["feed"] = feed.get()
        save_cfg(cfg)
        stx.delete("1.0", "end")
        stx.insert("1.0", json.dumps(cfg, indent=1))
        messagebox.showinfo("Data", "Saved. Applies on next Start. Pick the feed in the top dropdown.")

    br = tk.Frame(dtab, bg=BG)
    br.grid(row=len(FIELDS), column=1, sticky="w", pady=6)
    ttk.Button(br, text="Browse CSV...", command=browse).pack(side="left", padx=2)
    ttk.Button(br, text="Save data settings", command=save_data).pack(side="left", padx=2)

    def do_start():
        if runner.running():
            return
        cfg["symbol"], cfg["feed"] = sym.get(), feed.get()
        runner.c = cfg
        logt.delete("1.0", "end")
        runner.start()

    def do_stop():
        runner.stop()

    bstart.config(command=do_start)
    bstop.config(command=do_stop)
    flash = [0]

    def refresh():
        if runner.log:
            try:
                while True:
                    logt.insert("end", runner.log.q.get_nowait() + "\n")
                    logt.see("end")
            except queue.Empty:
                pass
        if runner.engine:
            s = runner.engine.snapshot()
            V["Equity"].config(text=f"{s['eq']:.2f}")
            V["Day P/L"].config(text=f"{s['day']:+.2f}", fg=GN if s["day"] >= 0 else RD)
            V["DD %"].config(text=f"{s['dd']:.2f}", fg=RD if s["dd"] > 1.5 else FG)
            V["Open"].config(text=str(s["n"]))
            V["Trades"].config(text=str(s["trades"]))
            V["Win %"].config(text=f"{100 * s['wins'] / s['trades']:.0f}" if s["trades"] else "-")
            V["Session"].config(text=s["ses"])
            V["Regime"].config(text=s["regime"], fg=GN if s["regime"] == "RANGE" else AM)
            V["Spread"].config(text=f"{s['spread']:.1f}p")
            V["Sim time"].config(text=f"{s['t']:%m-%d %H:%M}")
            flash[0] ^= 1
            if s["halt"]:
                banner.config(text="KILL SWITCH - HALTED", fg=RD)
            elif s["blk"]:
                banner.config(text=f"DODGING {s['blk'].upper()}", fg=BL)
            elif s["alarm"]:
                banner.config(text=("* " if flash[0] else "  ") + s["alarm"], fg=AM)  # silent alarm
            else:
                banner.config(text="")
            for tv, rows in ((tp, s["pos"]), (ts_, s["table"]), (tk_, sorted(s["skips"].items(), key=lambda x: -x[1]))):
                tv.delete(*tv.get_children())
                for r in rows:
                    tv.insert("", "end", values=r)
        root.after(300, refresh)

    def on_close():
        runner.stop()
        root.destroy()

    root.protocol("WM_DELETE_WINDOW", on_close)
    refresh()
    root.mainloop()


# ---------------------------------------------------------------- main
if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--headless", action="store_true")
    ap.add_argument("--ticks", type=int, default=300000)
    ap.add_argument("--guard", choices=["on", "off"])
    ap.add_argument("--csv", help="replay a tick CSV (time,bid,ask)")
    ap.add_argument("--seed", type=int)
    ap.add_argument("--mt5", choices=["live", "history"], help="use MT5 feed")
    ap.add_argument("--from", dest="dfrom", help="history start, UTC e.g. 2026-12-01")
    ap.add_argument("--to", dest="dto", default="")
    a = ap.parse_args()
    if a.headless:
        cfg = load_cfg()
        cfg["synth"]["ticks_per_sec"] = 0
        if a.guard:
            cfg["guard"]["on"] = a.guard == "on"
        if a.seed:
            cfg["synth"]["seed"] = a.seed
        if a.mt5:
            cfg["feed"] = "mt5"
            cfg["mt5"].update(mode=a.mt5, **({"from": a.dfrom, "to": a.dto} if a.dfrom else {}))
        if a.csv:
            cfg["feed"], cfg["csv_path"] = "csv", a.csv
        r = Runner(cfg, a.ticks)
        r.start()
        r.th.join()
        s = r.engine.snapshot()
        print(f"ticks {s['ticks']}  trades {s['trades']}  wins {s['wins']}  equity {s['eq']:.2f}  skips {s['skips']}")
        for row in s["table"][:12]:
            print(row)
        r.log.close()
    else:
        run_ui()

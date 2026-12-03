"""
risk_guard.py - plug-in risk layer for the WickSnap engine (XAUUSD).
Usage:
    guard = RiskGuard(Config(), start_equity=100_000)
    d = guard.check_entry(now, equity, stop_dist, session, signal_id, regime_ok=True)
    if d.allow: open trade with d.lots, then guard.on_open(trade_id, now, d.lots, stop_dist)
    on fill:    if not guard.slip_ok(slip): close/cancel at once
    on close:   guard.on_close(trade_id, now, pnl, session, slip)
"""
from dataclasses import dataclass, field
from collections import deque, defaultdict
from datetime import datetime, timedelta
from statistics import median


@dataclass
class Config:
    # --- sizing ---
    risk_pct: float = 0.5            # risk per trade, % of equity
    contract: float = 100.0          # XAUUSD: $ per 1.00 move per 1 lot
    pip: float = 1.0                 # price units per pip (engine passes its own)
    min_lots: float = 0.01
    max_lots: float = 2.5            # hard cap (5.0 tier lost money)
    max_stop: float = 0.8            # skip wide-stop setups (0 = no cap)
    # --- capital protection ---
    daily_loss_pct: float = 3.0      # kill switch (prop: 5.0)
    max_dd_pct: float = 8.0          # from peak equity, halts until reset()
    max_open: int = 2                # 1-3
    max_open_risk_pct: float = 1.0   # total open risk
    # --- profit protection ---
    lock_start_pct: float = 1.0      # arm after day profit >= this %
    giveback: float = 0.40           # stop if we give back 40% of day peak
    daily_target_pct: float = 6.0    # stop for day at target (0 = no cap, only the trailing lock protects)
    # --- sessions (UTC hours) ---
    sessions: dict = field(default_factory=lambda: {
        "Asia": range(0, 7), "London": range(7, 12), "Overlap": range(12, 16),
        "NY": range(16, 21), "Off": range(21, 24)})
    blocked_hours: tuple = (1, 2, 5, 6, 21, 22, 23)
    trade_from: int = 7
    trade_to: int = 20               # last entry hour (inclusive)
    base_mult: dict = field(default_factory=lambda: {
        "Asia": 0.5, "London": 1.0, "Overlap": 1.0, "NY": 0.8, "Off": 0.0})
    asia_mode: str = "dynamic"       # dynamic | off | fixed
    session_dynamic: bool = True     # False = fixed base_mult for every session (no auto size changes)
    sess_window: int = 40            # rolling trades per session
    # --- regime reset equity circuit breaker ---
    cb_window: int = 30
    cb_loss_pct: float = 2.0         # rolling loss that trips it
    cb_pause_min: int = 30
    cb_max_pause_min: int = 240
    probation_trades: int = 10
    probation_mult: float = 0.5
    # --- consecutive loss rule ---
    loss_mult: tuple = (1.0, 0.75, 0.5, 0.25)  # after 0,1,2,3 losses
    loss_pause_at: int = 5           # losses in a row -> pause
    loss_pause_min: int = 15
    # --- cooldown ---
    cooldown_sec: int = 30
    cooldown_after_sl_sec: int = 60
    one_per_signal: bool = True
    # --- slippage tightening ---
    slip_base: float = 0.30
    slip_floor: float = 0.10
    slip_window: int = 50
    slip_open_tight: float = 0.7     # x on first 15 min of a session


@dataclass
class Decision:
    allow: bool
    lots: float = 0.0
    reason: str = "ok"


class RiskGuard:
    def __init__(self, cfg: Config, start_equity: float):
        self.c = cfg
        self.peak_eq = start_equity
        self.day = None
        self.day_start_eq = start_equity
        self.day_pnl = 0.0
        self.day_peak = 0.0
        self.day_stopped = ""
        self.hard_halt = False
        self.open = {}                       # id -> risk $
        self.last_entry = None
        self.cool_until = None
        self.losses = 0
        self.sess_hist = defaultdict(lambda: deque(maxlen=cfg.sess_window))
        self.recent = deque(maxlen=cfg.cb_window)
        self.state = "NORMAL"                # NORMAL | HALTED | PROBATION
        self.halt_until = None
        self.pause = cfg.cb_pause_min
        self.prob_pnl, self.prob_n = 0.0, 0
        self.slips = deque(maxlen=cfg.slip_window)
        self.signals = set()

    # ---------- helpers ----------
    def session_of(self, now):
        for k, r in self.c.sessions.items():
            if now.hour in r:
                return k
        return "Off"

    def _roll_day(self, now, equity):
        d = now.date()
        if d != self.day:
            self.day, self.day_start_eq = d, equity
            self.day_pnl = self.day_peak = 0.0
            self.day_stopped = ""
            self.signals.clear()

    def allowed_slip(self, now=None):
        lim = self.c.slip_base
        if len(self.slips) >= 10:
            lim = min(lim, max(self.c.slip_floor, 1.5 * median(self.slips)))
        if now is not None and now.hour in (7, 12, 16) and now.minute < 15:
            lim *= self.c.slip_open_tight
        return round(lim, 3)

    def slip_ok(self, slip, now=None):
        self.slips.append(slip)
        return slip <= self.allowed_slip(now)

    def session_mult(self, sess):
        base = self.c.base_mult.get(sess, 0.0)
        if sess == "Asia":
            if self.c.asia_mode == "off":
                return 0.0
            if self.c.asia_mode == "fixed":
                return base
        if not self.c.session_dynamic:
            return base
        h = self.sess_hist[sess]
        if len(h) < 15:
            return base
        exp = sum(h) / len(h)
        if exp <= 0:
            return 0.0 if sess == "Asia" else base * 0.5
        scale = min(1.25, 1.0 + exp / (abs(min(h)) + 1e-9))  # mild boost
        return min(base * scale, 1.0 if sess == "Asia" else 1.25)

    # ---------- main gate ----------
    def check_entry(self, now: datetime, equity, stop_dist, sess=None,
                    signal_id=None, regime_ok=True) -> Decision:
        c = self.c
        sess = sess or self.session_of(now)
        self._roll_day(now, equity)
        self.peak_eq = max(self.peak_eq, equity)
        if self.hard_halt:
            return Decision(False, reason="max drawdown halt")
        if (self.peak_eq - equity) / self.peak_eq * 100 >= c.max_dd_pct:
            self.hard_halt = True
            return Decision(False, reason="max drawdown halt")
        if self.day_stopped:
            return Decision(False, reason=self.day_stopped)
        # capital protection (uses live equity)
        pnl_now = equity - self.day_start_eq
        self.day_peak = max(self.day_peak, pnl_now)
        if pnl_now <= -c.daily_loss_pct / 100 * self.day_start_eq:
            self.day_stopped = "daily loss kill"
            return Decision(False, reason=self.day_stopped)
        # profit protection
        lock = c.lock_start_pct / 100 * self.day_start_eq
        if c.daily_target_pct and pnl_now >= c.daily_target_pct / 100 * self.day_start_eq:
            self.day_stopped = "daily target hit"
            return Decision(False, reason=self.day_stopped)
        if self.day_peak >= lock and pnl_now <= self.day_peak * (1 - c.giveback):
            self.day_stopped = "profit lock"
            return Decision(False, reason=self.day_stopped)
        # circuit breaker
        if self.state == "HALTED":
            if now < self.halt_until or not regime_ok:
                return Decision(False, reason="circuit breaker")
            self.state, self.prob_pnl, self.prob_n = "PROBATION", 0.0, 0
        # time filters
        if now.hour in c.blocked_hours and not (sess == "Asia" and c.asia_mode != "off"
                                                 and now.hour not in (1, 2, 5, 6)):
            return Decision(False, reason="blocked hour")
        if sess != "Asia" and not (c.trade_from <= now.hour <= c.trade_to):
            return Decision(False, reason="outside window")
        # structure
        if c.max_stop and stop_dist > c.max_stop:   # max_stop 0 = no cap
            return Decision(False, reason="stop too wide")
        if len(self.open) >= c.max_open:
            return Decision(False, reason="max open")
        if c.one_per_signal and signal_id is not None and signal_id in self.signals:
            return Decision(False, reason="signal used")
        # cooldown
        if self.cool_until and now < self.cool_until:
            return Decision(False, reason="cooldown")
        if self.last_entry and (now - self.last_entry).total_seconds() < c.cooldown_sec:
            return Decision(False, reason="cooldown")
        # loss streak
        if self.losses >= c.loss_pause_at:
            return Decision(False, reason="loss streak pause")
        m_loss = c.loss_mult[min(self.losses, len(c.loss_mult) - 1)]
        m_sess = self.session_mult(sess)
        if m_sess <= 0:
            return Decision(False, reason=f"{sess} off")
        m_prob = c.probation_mult if self.state == "PROBATION" else 1.0
        # size: fixed risk, slippage buffer included
        eff_stop = stop_dist + self.allowed_slip(now) * c.pip
        lots = equity * c.risk_pct / 100 / (eff_stop * c.contract)
        lots = lots * m_loss * m_sess * m_prob          # multipliers only shrink
        lots = max(c.min_lots, min(c.max_lots, round(lots, 2)))
        if sum(self.open.values()) + lots * stop_dist * c.contract > \
                c.max_open_risk_pct / 100 * equity:
            return Decision(False, reason="open risk cap")
        if signal_id is not None:
            self.signals.add(signal_id)
        self.last_entry = now
        return Decision(True, lots)

    def live_check(self, now, equity):
        """Call every tick with floating equity. Returns a reason string the
        moment the day must stop (caller should close open trades), else None."""
        c = self.c
        self._roll_day(now, equity)
        self.peak_eq = max(self.peak_eq, equity)
        if self.day_stopped:
            return None
        live = equity - self.day_start_eq
        self.day_peak = max(self.day_peak, live)
        lock = c.lock_start_pct / 100 * self.day_start_eq
        if live <= -c.daily_loss_pct / 100 * self.day_start_eq:
            r = "daily loss kill"
        elif c.daily_target_pct and live >= c.daily_target_pct / 100 * self.day_start_eq:
            r = "daily target hit"
        elif self.day_peak >= lock and live <= self.day_peak * (1 - c.giveback):
            r = "profit lock"
        elif (self.peak_eq - equity) / self.peak_eq * 100 >= c.max_dd_pct:
            self.hard_halt = True
            r = "max drawdown halt"
        else:
            return None
        self.day_stopped = r
        return r

    # ---------- events ----------
    def on_open(self, tid, now, lots, stop_dist):
        self.open[tid] = lots * stop_dist * self.c.contract

    def on_close(self, tid, now, pnl, sess=None, slip=None):
        c = self.c
        sess = sess or self.session_of(now)
        self.open.pop(tid, None)
        self.day_pnl += pnl
        self.day_peak = max(self.day_peak, self.day_pnl)
        self.sess_hist[sess].append(pnl)
        self.recent.append(pnl)
        if pnl < 0:
            self.losses += 1
            self.cool_until = now + timedelta(seconds=c.cooldown_after_sl_sec)
            if self.losses >= c.loss_pause_at:
                self.cool_until = now + timedelta(minutes=c.loss_pause_min)
                self.losses = c.loss_pause_at - 1   # resume at smallest size
        else:
            self.losses = max(0, self.losses - 1)   # recover one step per win
        eq_base = self.day_start_eq
        if self.state == "PROBATION":
            self.prob_pnl += pnl
            self.prob_n += 1
            if self.prob_n >= c.probation_trades:
                if self.prob_pnl > 0:
                    self.state, self.pause = "NORMAL", c.cb_pause_min
                else:
                    self._halt(now, double=True)
        elif self.state == "NORMAL" and len(self.recent) == c.cb_window:
            if sum(self.recent) <= -c.cb_loss_pct / 100 * eq_base:
                self._halt(now)

    def _halt(self, now, double=False):
        if double:
            self.pause = min(self.pause * 2, self.c.cb_max_pause_min)
        self.state = "HALTED"
        self.halt_until = now + timedelta(minutes=self.pause)
        self.recent.clear()
        self.losses = 0

    def reset(self, equity):
        """Manual reset after a max-drawdown halt."""
        self.hard_halt = False
        self.peak_eq = equity

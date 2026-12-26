"""
rotation.py — Provisioner rotation automation.

Separation of concerns:
  rotation.py — WHEN to act: epoch scheduling, state assessment, seeding logic
  events.py   — HOW to act: deposit race allocation on incoming DUSK

State machine (simplified — no separate bootstrap states):
  IDLE        — automation disabled
  ROTATING    — enabled; periodic state check + rotation window handling
  IN_PROGRESS — rotation sequence or seeding running (blocks deposit race)
  ERROR       — manual reset needed

Periodic state check (every 10 blocks):
  A:1  M:1  ta=1          → healthy, rotation will fire at window
  A:1  M:1  ta=2          → warn: rot_slave not ready, skip rotation
  A:1  M:0  I:1           → seed inactive with 1000 DUSK (retry every 10 blocks)
  A:1  M:0  I:0           → both rot nodes active (abnormal), log error — treat
                             lower-stake one as "extra active", rotation handles it
  A:0  M:2  ta=[1,2]      → healthy stagger, no action
  A:0  M:2  ta=[1,1]      → deactivate smaller, wait for other ta=1, re-seed
  A:0  M:2  ta=[2,2]      → deactivate smaller, wait for other ta=1, re-seed
  A:0  M:1  I:1           → seed inactive with 1000 DUSK
  A:0  M:0  I:2           → seed one with 1000, wait for ta=1, seed second with 1000

Rotation window sequence (at rot_win entry, guarded by pre-check):
  1. liquidate(rot_active)            → stake → pool [wait tx/executed]
  2. terminate(rot_active)            → rewards → pool [wait tx/executed]
  3. stake_activate(rot_active, 1000) → rot_seeded (ta=2)
  4. stake_activate(rot_slave, pool)  → bulk freed stake to ta=1 node

Deposit race integration:
  - A:1 M:0 I:1: the race would drain every deposit into rot_active, so the
    pool never reaches 1000 for the state-check seed. A deposit ≥ 1000 DUSK is
    split instead (events._do_seed_split): 1000 seeds the inactive node, the
    rest tops up rot_active, one wallet batch → same block. The state check
    holds off while that seed is in flight (claim_seed_inflight).
  - Deposit race is paused during IN_PROGRESS (is_rotation_in_progress())
"""

import json
import os
import threading
import time
from collections import deque
from datetime import datetime

from .config import _log, cfg, _ROTATION_LOG_PATH, ROTATION_PAIR

SEED_DUSK    = 1000.0
EPOCH_BLOCKS = 2160
STATE_FILE   = os.path.expanduser("~/.sozu_rotation.json")
STATE_CHECK_BLOCKS = 10   # periodic state check cadence

IDLE        = "idle"
ROTATING    = "rotating"
IN_PROGRESS = "in_progress"
ERROR       = "error"

_state_lock   = threading.Lock()
_rot_log      = deque(maxlen=1000)
_rot_log_lock = threading.Lock()

_rotation_state: dict = {
    "enabled":                False,
    "state":                  IDLE,
    "status_msg":             "",
    "last_rotation_epoch":    -1,
    "last_state_check_block": -1,
    "precheck_done_epoch":    -1,
    "pending_terminate":      None,   # addr to retry terminate
    "pending_deactivate":     None,   # addr to retry deactivate (maturing node fix)
    "waiting_for_ta1_idx":    None,   # idx: waiting for this node to reach ta=1 before re-seeding
    # sweeper
    "sweeper_candidate_block":  -1,   # block when candidate was recorded
    "snatch_done_epoch":         -1,
    "missed_check_epoch":      None,  # [epoch_summary] last epoch seen by the missed-rotation check
    "sweeper_candidate_dusk":  0.0,   # pool balance at candidate block
}

# ── Sweeper event delta tracker ───────────────────────────────────────────────
# Tracks net pool balance change between sweeper checks via RUES events.
# +deposit, +reward  →  pool grows
# -activate (anyone) →  pool shrinks
_sweep_delta: float      = 0.0
_sweep_delta_lock        = threading.Lock()

def sweep_on_event(topic: str, decoded: dict) -> None:
    """
    Tracks net pool balance changes between sweeper checks.
    Pool increases: deposit, reward, liquidate
    Pool decreases: activate
    """
    global _sweep_delta
    try:
        if topic in ("deposit", "reward", "liquidate"):
            amount = int(str(decoded.get("amount") or 0)) / 1e9
            with _sweep_delta_lock:
                _sweep_delta += amount
        elif topic == "activate":
            amount = int(str(decoded.get("amount") or decoded.get("value") or 0)) / 1e9
            with _sweep_delta_lock:
                _sweep_delta -= amount
    except Exception:
        pass


# ── Logging ───────────────────────────────────────────────────────────────────

def _rlog(msg: str, ok: bool | None = None, level: str = "info") -> None:
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    prefix = {
        "info":  "  ",
        "warn":  "⚠ ",
        "error": "✖ ",
        "ok":    "✓ ",
        "step":  "→ ",
    }.get(level, "  ")
    entry = {"ts": ts, "msg": f"{prefix}{msg}", "ok": ok, "level": level}
    with _rot_log_lock:
        _rot_log.appendleft(entry)
    _log(f"[rotation] {prefix}{msg}")
    with _state_lock:
        _rotation_state["status_msg"] = msg
    try:
        with open(_ROTATION_LOG_PATH, "a") as _f:
            _f.write(f"{ts}  {prefix}{msg}\n")
    except Exception:
        pass


def _rlog_ok(msg: str)    -> None: _rlog(msg, ok=True,  level="ok")
def _rlog_warn(msg: str)  -> None: _rlog(msg, ok=False, level="warn")
def _rlog_err(msg: str)   -> None: _rlog(msg, ok=False, level="error")
def _rlog_step(msg: str)  -> None: _rlog(msg, ok=None,  level="step")
def _rlog_info(msg: str)  -> None: _rlog(msg, ok=None,  level="info")


# [epoch_summary] While a rotation runs, its problems are collected here and go
# out with the single end-of-rotation message. None = no rotation running.
_rotation_problems: list | None = None


def _alert_rotation_failure(cur_epoch: int, step: str, detail: str, consequence: str) -> None:
    """Report a rotation problem: collected while a rotation runs, otherwise
    sent right away as this epoch's failure message. Never raises."""
    if _rotation_problems is not None:
        _rotation_problems.append((step, detail, consequence))
        return
    try:
        from .telegram import alert_rotation_result
        alert_rotation_result(cur_epoch, "failed", [(step, detail, consequence)], [], None)
    except Exception as _tg_err:
        _rlog_warn(f"tg rotation-failed alert error: {_tg_err}")


def _set_state(state: str) -> None:
    with _state_lock:
        prev = _rotation_state["state"]
        _rotation_state["state"] = state
    if prev != state:
        _rlog_info(f"state: {prev} → {state}")
    _save_state()


# ── Persistence ───────────────────────────────────────────────────────────────

def _save_state() -> None:
    try:
        with _state_lock:
            data = dict(_rotation_state)
        with open(STATE_FILE, "w") as f:
            json.dump(data, f, indent=2)
    except Exception as e:
        _log(f"[rotation] save error: {e}")


def _load_log_from_file() -> None:
    """Load last 1000 rotation log lines from disk into the in-memory deque."""
    try:
        if not os.path.exists(_ROTATION_LOG_PATH):
            return
        with open(_ROTATION_LOG_PATH) as f:
            lines = f.readlines()
        for line in reversed(lines[-1000:]):
            line = line.rstrip("\n")
            if not line.strip():
                continue
            parts = line.split("  ", 1)
            ts  = parts[0].strip() if len(parts) == 2 else ""
            msg = parts[1] if len(parts) == 2 else line
            level = ("error" if "✖" in msg else ("ok" if "✓" in msg else
                     ("warn" if "⚠" in msg else ("step" if "→" in msg else "info"))))
            with _rot_log_lock:
                _rot_log.append({"ts": ts, "msg": msg, "ok": None, "level": level})
        _log(f"[rotation] loaded {min(len(lines), 1000)} log lines from disk")
    except Exception as e:
        _log(f"[rotation] log load error: {e}")


def _load_state() -> None:
    try:
        if os.path.exists(STATE_FILE):
            with open(STATE_FILE) as f:
                saved = json.load(f)
            with _state_lock:
                _rotation_state.update(saved)
            _rlog_info(f"loaded persisted state: {saved.get('state')} enabled={saved.get('enabled')}")
            # [autostart] A restart in the middle of a rotation persists
            # IN_PROGRESS, but the thread that would clear it is gone: rotation
            # and deposit race would stay blocked forever. The epoch keeps
            # counting as rotated; the state check / sweeper pick up the pair.
            if saved.get("state") == IN_PROGRESS:
                with _state_lock:
                    _rotation_state["state"] = ROTATING
                _rlog_warn("restarted in the middle of a rotation — automation resumed, "
                           "check the rotation pair and the pool")
                _alert_rotation_failure(
                    saved.get("last_rotation_epoch", 0), "rotation interrupted by a service restart",
                    "the dashboard restarted while the rotation was running",
                    "liquidated stake may still be in the pool — check the pair and the pool now")
    except Exception as e:
        _log(f"[rotation] load error: {e}")


_load_log_from_file()
_load_state()


# ── Public API ────────────────────────────────────────────────────────────────

def get_status() -> dict:
    with _state_lock:
        state = dict(_rotation_state)
    with _rot_log_lock:
        log = list(_rot_log)[:200]
    return {**state, "log": log}


def toggle_enabled(pw: str) -> dict:
    if not pw:
        try:
            from .wallet import get_password
            pw = get_password() or ""
        except Exception:
            pass
    with _state_lock:
        enabled = not _rotation_state["enabled"]
        _rotation_state["enabled"] = enabled
        if enabled:
            _rotation_state["missed_check_epoch"] = None   # epochs while disabled are not "missed"
        if enabled and _rotation_state["state"] == IDLE:
            _rotation_state["state"] = ROTATING
    _save_state()
    verb = "enabled" if enabled else "disabled"
    _rlog_ok(f"rotation {verb}") if enabled else _rlog_info(f"rotation {verb}")
    if enabled:
        threading.Thread(target=_detect_and_log_state, daemon=True).start()
    return {"enabled": enabled, "state": _rotation_state["state"]}


def reset_error() -> None:
    with _state_lock:
        _rotation_state["state"] = IDLE
        _rotation_state["pending_terminate"] = None
        _rotation_state["pending_deactivate"] = None
        _rotation_state["waiting_for_ta1_idx"] = None
    _save_state()
    _rlog_info("error cleared — re-enabling rotation")


def is_rotation_in_progress() -> bool:
    with _state_lock:
        return _rotation_state["state"] == IN_PROGRESS


def rotation_started_this_epoch(cur_epoch: int) -> bool:
    """[deposit_pre_rotation_pause] True once this epoch's rotation window
    has been entered (rotation running or done)."""
    with _state_lock:
        return (_rotation_state["last_rotation_epoch"] == cur_epoch
                or _rotation_state["state"] == IN_PROGRESS)


def is_rotation_enabled() -> bool:
    with _state_lock:
        return bool(_rotation_state["enabled"]) and _rotation_state["state"] != ERROR


# [deposit_seed_split] A seed fired by the deposit race is in flight until this
# wall-clock ts (0 = none). The state check must not fire a second seed for the
# same inactive node while the first is still unconfirmed.
_seed_inflight_until: float = 0.0


def claim_seed_inflight(seconds: float) -> bool:
    """Reserve the rotation-pair seed slot. False if a seed is already in flight."""
    global _seed_inflight_until
    with _state_lock:
        now = time.time()
        if _seed_inflight_until > now:
            return False
        _seed_inflight_until = now + seconds
        return True


def release_seed_inflight() -> None:
    global _seed_inflight_until
    with _state_lock:
        _seed_inflight_until = 0.0


def is_seed_inflight() -> bool:
    with _state_lock:
        return _seed_inflight_until > time.time()


def wait_for_ta1(idx: int) -> None:
    """[empty_pair_bootstrap] A lone bootstrap seed is on its way to this node:
    the state check seeds the partner once it reaches ta=1 (keeps the stagger)."""
    with _state_lock:
        _rotation_state["waiting_for_ta1_idx"] = idx


def seed_if_needed(amount_dusk: float, source: str) -> bool:
    """
    Called by events.py when a deposit/reward ≥ 1000 DUSK arrives.
    Seeds an inactive rot node if one exists and no rot_slave is present.
    Returns True if seeding was triggered.
    """
    with _state_lock:
        enabled = _rotation_state["enabled"]
        state   = _rotation_state["state"]
    if not enabled or state not in (ROTATING,):
        return False
    if amount_dusk < SEED_DUSK:
        return False

    st    = _assess()
    nodes = st.get("by_idx", {})
    rot   = _rot_indices()
    rot_inactive = [i for i in rot if nodes.get(i,{}).get("status") == "inactive"]
    rot_slave    = [i for i in rot if nodes.get(i,{}).get("status") in ("maturing","seeded")
                    and nodes.get(i,{}).get("ta") == 1]
    if rot_slave:
        return False  # already have a rot_slave, no seeding needed
    if not rot_inactive:
        return False  # no inactive node to seed

    target_idx = rot_inactive[0]
    _rlog_step(f"deposit fast-path: {amount_dusk:.4f} DUSK arrived, seeding prov[{target_idx}]")
    threading.Thread(target=_seed_node, args=(target_idx, SEED_DUSK, "deposit fast-path", nodes),
                     daemon=True).start()
    return True


# ── Helpers ───────────────────────────────────────────────────────────────────

def _master_idx() -> int:
    """Return the master_pair member currently active on-chain.

    [master_idx_dynamic] Auto-correcting getter.

    Reads cfg("master_idx") as a cached hint. Cross-checks against
    assess._stake_cache (real on-chain state). If the stored hint
    disagrees with reality, auto-corrects cfg and logs the correction.

    Resolution rules:
      - Exactly one MASTER_PAIR member has status=="active" → return it
        (auto-correct cfg if stored hint disagreed)
      - Both active (anomalous) → return the one with more stake_dusk
        (auto-correct cfg)
      - Neither active (mid-consolidate, transition states) → return stored hint
      - _stake_cache empty (dashboard just booted, no fetch yet) → stored hint

    The cfg["master_idx"] field is treated as a cache; the source of truth
    is the chain. This guards against drift from any code path that
    changes role state outside the consolidate flow (rotation events, manual
    operations, slashing, external terminates, etc.).
    """
    stored = cfg("master_idx")
    try:
        stored = int(stored) if stored is not None else -1
    except Exception:
        stored = -1

    # Read fresh state from assess.py's stake cache (no network call —
    # the cache is updated whenever _assess_state() runs, every ~90s).
    try:
        from .assess import _stake_cache, _stake_cache_lock
        from .config import MASTER_PAIR
        with _stake_cache_lock:
            active_members = [
                (i, _stake_cache.get(i, {}).get("stake_dusk", 0.0))
                for i in MASTER_PAIR
                if _stake_cache.get(i, {}).get("status") == "active"
            ]
    except Exception:
        # Cache import or read failed — trust the stored hint
        return stored

    if len(active_members) == 1:
        actual = active_members[0][0]
    elif len(active_members) == 2:
        # Both active (rare / anomalous) — master is the one with more stake
        actual = max(active_members, key=lambda t: t[1])[0]
    else:
        # Neither active (mid-consolidate or transition) — trust the stored hint
        return stored

    # Drift detected — auto-correct the cached hint
    if stored != actual:
        try:
            from .config import _cfg, _save_config, _log
            _cfg["master_idx"] = actual
            try:
                _save_config(_cfg)
            except Exception:
                pass
            _log(f"[master-idx] auto-corrected stale value: {stored} → {actual} "
                 f"(prov{actual} is the actually-active master in MASTER_PAIR)")
        except Exception:
            pass

    return actual


def _rot_indices() -> list[int]:
    """Return the rotation pair indices.

    The split between MASTER_PAIR=(0,1) and ROTATION_PAIR=(2,3) is an
    architectural invariant defined in lib/config.py — it does NOT depend on
    which of {0,1} is currently the active master. Redistribute owns MASTER_PAIR;
    rotation and deposit-race code own ROTATION_PAIR. Mixing them caused the
    standby-leakage bug where, with master_idx=1, the master-pair standby
    prov[0] could be picked up as a rotation candidate.
    """
    return list(ROTATION_PAIR)


def _pw() -> str:
    try:
        from .wallet import get_password
        return get_password() or ""
    except Exception:
        return ""


def _pool_dusk() -> float:
    try:
        from .pool import _pool_fetch_real
        return _pool_fetch_real()
    except Exception as e:
        _rlog_err(f"pool fetch error: {e}")
        return 0.0


def _cmd(cmd_str: str, timeout: int = 90) -> dict:
    from .wallet import operator_cmd
    from .config import _NET
    return operator_cmd(f"{cmd_str}", timeout=timeout, password=_pw())


def _assess() -> dict:
    from .assess import _assess_state
    return _assess_state(0, _pw())


def _addr(idx: int, nodes: dict) -> str:
    return cfg(f"prov_{idx}_address") or nodes.get(idx, {}).get("address", "")


def _bump_epoch(epoch: int) -> None:
    with _state_lock:
        _rotation_state["last_rotation_epoch"] = epoch
    _save_state()


# ── State detection (on enable + for logging) ─────────────────────────────────

def _detect_and_log_state() -> None:
    """Run assess and log current state summary. Called on enable."""
    try:
        st    = _assess()
        nodes = st.get("by_idx", {})
        rot   = _rot_indices()
        epoch = st.get("epoch", "?")

        summary = []
        for i in rot:
            n  = nodes.get(i, {})
            ta = n.get("ta")
            st_label = n.get("status", "inactive")
            ta_str = f" ta={ta}" if ta is not None else ""
            stake  = n.get("stake_dusk", 0.0)
            summary.append(f"prov[{i}]={st_label}{ta_str} {stake:.0f}DUSK")
        _rlog_info(f"state at epoch {epoch}: {' | '.join(summary)}")

        # Classify
        active   = [i for i in rot if nodes.get(i,{}).get("status") == "active"]
        maturing = [i for i in rot if nodes.get(i,{}).get("status") in ("maturing","seeded")]
        inactive = [i for i in rot if nodes.get(i,{}).get("status") == "inactive"]
        _rlog_info(f"A:{len(active)} M:{len(maturing)} I:{len(inactive)} — automation active")
    except Exception as e:
        _rlog_err(f"state detection error: {e}")


# ── Main entry point — called from rues.py on block_accepted ─────────────────

def _check_missed_rotation(cur_epoch: int, can_still_rotate: bool) -> None:
    """[epoch_summary] On the first block of a new epoch, report finished epochs
    in which no rotation was even attempted. Skipped and failed rotations set
    last_rotation_epoch too and have sent their own message. Called from several
    block streams; a lagging one (older epoch) is ignored."""
    with _state_lock:
        seen = _rotation_state.get("missed_check_epoch")
        if seen is None and not can_still_rotate:
            return                      # enabled too late for this epoch's window
        if seen is not None and cur_epoch <= seen:
            return
        _rotation_state["missed_check_epoch"] = cur_epoch
        last = _rotation_state["last_rotation_epoch"]
    _save_state()
    if seen is None:
        return
    first, until = max(last + 1, seen), cur_epoch - 1
    if first > until:
        return
    _rlog_err(f"missed rotation: no rotation attempt in epoch(s) {first}–{until}")
    try:
        from .telegram import alert_rotation_missed
        alert_rotation_missed(first, until)
    except Exception as _tg_err:
        _rlog_warn(f"tg missed-rotation alert error: {_tg_err}")


def on_block(block_height: int) -> None:
    global _sweep_delta
    _log(f"[rotation] on_block called height={block_height}")

    with _state_lock:
        enabled = _rotation_state["enabled"]
        state   = _rotation_state["state"]

    if not enabled or state in (IDLE, ERROR, IN_PROGRESS):
        return

    blk_left   = EPOCH_BLOCKS - (block_height % EPOCH_BLOCKS)
    rot_win    = int(cfg("rotation_window") or 41)
    snatch_win = int(cfg("snatch_window")   or 11)
    cur_epoch  = block_height // EPOCH_BLOCKS + 1
    in_rot_win = snatch_win < blk_left <= rot_win

    _check_missed_rotation(cur_epoch, can_still_rotate=blk_left > snatch_win)

    # ── Retry pending terminate/deactivate (regular window, every 10 blocks) ──
    with _state_lock:
        pending_term  = _rotation_state.get("pending_terminate")
        pending_deact = _rotation_state.get("pending_deactivate")
        last_check    = _rotation_state["last_state_check_block"]

    due = block_height - last_check >= STATE_CHECK_BLOCKS
    if due and blk_left > rot_win:
        if pending_term:
            threading.Thread(target=_retry_terminate, args=(pending_term,), daemon=True).start()
        elif pending_deact:
            threading.Thread(target=_retry_deactivate, args=(pending_deact,), daemon=True).start()

    # ── Periodic state check every STATE_CHECK_BLOCKS ────────────────────────
    if due and blk_left > rot_win:
        with _state_lock:
            _rotation_state["last_state_check_block"] = block_height

        # Snapshot and reset delta atomically before starting any threads
        with _sweep_delta_lock:
            delta_snapshot = _sweep_delta
            _sweep_delta = 0.0

        # ── Sweeper: check if previous candidate is still idle ────────────────
        with _state_lock:
            cand_block = _rotation_state["sweeper_candidate_block"]
            cand_dusk  = _rotation_state["sweeper_candidate_dusk"]
        _sweeper_on = bool(cfg("sweeper_enabled"))
        # Configurable delay between detection and allocation. Floor at
        # STATE_CHECK_BLOCKS — sub-cadence values would be silently rounded
        # up to the next state check anyway. Default 50 blocks ~ 500s on
        # Dusk's 10s blocktime; realistic latency 50–60 blocks.
        _sweeper_delay_blocks_cfg = max(STATE_CHECK_BLOCKS,
                                         int(cfg("sweeper_delay_blocks") or 50))
        if _sweeper_on and cand_block > 0 and block_height - cand_block >= _sweeper_delay_blocks_cfg:
            threading.Thread(target=_run_sweeper,
                             args=(cand_dusk, delta_snapshot, blk_left), daemon=True).start()
            with _state_lock:
                _rotation_state["sweeper_candidate_block"] = -1
                _rotation_state["sweeper_candidate_dusk"]  = 0.0
        elif not _sweeper_on:
            with _state_lock:
                _rotation_state["sweeper_candidate_block"] = -1
                _rotation_state["sweeper_candidate_dusk"]  = 0.0

        threading.Thread(target=_run_state_check,
                         args=(block_height, cur_epoch, blk_left), daemon=True).start()
        return

    # ── Pre-rotation check 5 blocks before window ─────────────────────────────
    with _state_lock:
        precheck_ep = _rotation_state["precheck_done_epoch"]
    if blk_left == rot_win + 5 and cur_epoch != precheck_ep:
        # Mark immediately before spawning thread — prevents duplicate fires
        # from multiple rapid block_accepted events for the same block
        with _state_lock:
            _rotation_state["precheck_done_epoch"] = cur_epoch
        threading.Thread(target=_precheck_rotation,
                         args=(cur_epoch,), daemon=True).start()
        return

    # ── Rotation window entry ─────────────────────────────────────────────────
    with _state_lock:
        last_rot = _rotation_state["last_rotation_epoch"]
    if in_rot_win and cur_epoch != last_rot:
        with _state_lock:
            _rotation_state["last_rotation_epoch"] = cur_epoch
        _rlog_step(f"rotation window entered: blk_left={blk_left} epoch={cur_epoch}")
        threading.Thread(target=_run_rotation, args=(cur_epoch,), daemon=True).start()

    # ── Snatch window: fire sweeper directly on first block ───────────────────
    # No candidate wait — act immediately on whatever is in the pool right now.
    if blk_left == snatch_win and bool(cfg("sweeper_enabled")):
        with _state_lock:
            snatch_done = _rotation_state.get("snatch_done_epoch", -1)
        if cur_epoch != snatch_done:
            with _state_lock:
                _rotation_state["snatch_done_epoch"] = cur_epoch
            threading.Thread(target=_run_snatch, args=(cur_epoch, blk_left), daemon=True).start()



# ── Snatch window direct allocator ───────────────────────────────────────────

def _run_snatch(cur_epoch: int, blk_left: int) -> None:
    """
    Fires on first block of snatch window. No candidate wait — act immediately.
    Only targets ta=1 (rot_slave) — no slash, active next epoch.
    """
    try:
        min_sweep = float(cfg("min_deposit_dusk") or 100.0)
        pool      = _pool_dusk()
        _rlog_info(f"snatch window: pool={pool:.4f} DUSK")
        if pool < min_sweep:
            _rlog_info(f"snatch window: pool {pool:.4f} < {min_sweep:.0f} DUSK — skipping")
            return

        st    = _assess()
        nodes = st.get("by_idx", {})
        rot   = _rot_indices()
        master = _master_idx()

        rot_slave_idx = next((i for i in rot
                              if i != master
                              and nodes.get(i,{}).get("status") in ("maturing","seeded")
                              and nodes.get(i,{}).get("ta") == 1), None)
        if rot_slave_idx is None:
            _rlog_info("snatch window: no ta=1 target — skipping")
            return

        target_addr = _addr(rot_slave_idx, nodes)
        if not target_addr:
            _rlog_err(f"snatch window: no address for prov[{rot_slave_idx}]")
            return

        try:
            from .assess import _fetch_capacity_cached, _invalidate_capacity_cache
            cap       = _fetch_capacity_cached(_pw())
            available = max(0.0, cap.get("active_maximum", 0.0) - cap.get("active_current", 0.0))
            if available < min_sweep:
                _rlog_warn(f"snatch window: capacity full — available={available:.2f} DUSK — skipping")
                return
            alloc_dusk = min(pool, available)
            _invalidate_capacity_cache()
        except Exception as _ce:
            alloc_dusk = pool
            _rlog_warn(f"snatch window: capacity check error: {_ce} — using pool balance")

        from .wallet import WALLET_PATH
        # [pool_balance_clamp] clamp to actual pool balance before activation
        from .pool import clamp_to_pool_balance
        alloc_dusk = clamp_to_pool_balance(alloc_dusk, f"snatch[prov{rot_slave_idx}]")
        if alloc_dusk < 10.0:
            _rlog_warn(f"snatch window: clamped to {alloc_dusk:.4f} DUSK — too small, skipping")
            return
        alloc_lux = round(alloc_dusk * 1e9)
        _rlog_step(f"snatch window: {alloc_dusk:.4f} DUSK → prov[{rot_slave_idx}] (ta=1, no slash)")
        r = _cmd(f"pool stake-activate --skip-confirmation "
                 f"--amount {alloc_lux} --provisioner {target_addr} "
                 f"--provisioner-wallet {WALLET_PATH} --provisioner-password '{_pw()}'")
        if r.get("ok"):
            _rlog_ok(f"snatch window: allocated {alloc_dusk:.4f} DUSK → prov[{rot_slave_idx}]")
            try:
                from .events import mark_sweeper_activation
                mark_sweeper_activation(target_addr)
            except Exception:
                pass
        else:
            _rlog_err(f"snatch window: allocation failed: {r.get('stderr','')[:400]}")
    except Exception as e:
        _rlog_err(f"snatch window error: {e}")

# ── Periodic state check ──────────────────────────────────────────────────────

# ── locked_max_pct sync ──────────────────────────────────────────────────────
_locked_pct_synced_epoch: int = -1

def _sync_locked_max_pct(cur_epoch: int) -> None:
    """Once per epoch, verify on-chain locked-cap pct vs configured value.

    The percentage itself isn't used in slash-headroom math (that uses the
    absolute `cap['locked_maximum']` from chain). This sync exists to:
      - keep the configured value honest as a documented expectation
      - alert when the chain protocol param changes (e.g. testnet 2% →
        mainnet 5%, or any future mainnet bump)
    """
    global _locked_pct_synced_epoch
    if cur_epoch <= _locked_pct_synced_epoch:
        return

    try:
        from .wallet import get_password
        from .assess import _fetch_capacity_cached
        from . import config as _config_mod
    except Exception as e:
        _rlog_warn(f"locked_max_pct sync: import error: {e}")
        return

    pw = get_password()
    if not pw:
        # Wallet not unlocked yet — defer (don't mark this epoch as synced).
        return

    try:
        cap = _fetch_capacity_cached(pw, force=True)
    except Exception as e:
        _rlog_warn(f"locked_max_pct sync: capacity fetch error: {e}")
        return

    active_max = float(cap.get("active_maximum", 0.0) or 0.0)
    locked_max = float(cap.get("locked_maximum", 0.0) or 0.0)

    if active_max <= 0:
        _rlog_warn("locked_max_pct sync: active_maximum=0 from chain — deferring")
        return

    observed_pct   = round(locked_max / active_max * 100.0, 2)
    configured_pct = float(_config_mod._cfg.get("locked_max_pct", 2.0))

    # Mark as synced for this epoch regardless of drift result (we got valid
    # data; another retry this epoch is unnecessary).
    _locked_pct_synced_epoch = cur_epoch

    if abs(observed_pct - configured_pct) < 0.01:
        _rlog_info(
            f"locked_max_pct sync: chain={observed_pct}% matches "
            f"config={configured_pct}% (locked_max={locked_max:,.0f}/"
            f"active_max={active_max:,.0f} DUSK)"
        )
        return

    # Drift detected.
    _rlog_warn(
        f"locked_max_pct DRIFT: chain={observed_pct}% "
        f"(locked_max={locked_max:,.0f} / active_max={active_max:,.0f} DUSK) "
        f"!= config={configured_pct}% — auto-updating config"
    )

    try:
        _config_mod._cfg["locked_max_pct"] = observed_pct
        _config_mod._save_config(_config_mod._cfg)
    except Exception as e:
        _rlog_warn(f"locked_max_pct sync: _save_config failed: {e}")

    # TG alert (best-effort)
    try:
        from .telegram import send_async
        send_async(
            f"\u26a0\ufe0f <b>Slash-cap drift detected</b>\n\n"
            f"Chain reports <code>{observed_pct}%</code> "
            f"(locked_max={locked_max:,.0f} / "
            f"active_max={active_max:,.0f} DUSK)\n"
            f"Previous config: <code>{configured_pct}%</code>\n\n"
            f"Config auto-updated. Chain protocol param has changed.",
            alert_key="locked_max_pct_drift",
        )
    except Exception as e:
        _rlog_warn(f"locked_max_pct sync: TG alert failed: {e}")


def _run_state_check(block_height: int, cur_epoch: int, blk_left: int) -> None:
    """
    Runs every STATE_CHECK_BLOCKS. Assesses provisioner state and acts:
    seeds inactive nodes, fixes unstaggered maturing nodes.
    """
    _rlog_info(f"state check blk={block_height} epoch={cur_epoch} blk_left={blk_left}")

    # ── locked_max_pct sync (once per epoch) ──────────────────────────────────
    try:
        _sync_locked_max_pct(cur_epoch)
    except Exception as _lpct_err:
        _rlog_warn(f"locked_max_pct sync error: {_lpct_err}")
    try:
        st    = _assess()
        nodes = st.get("by_idx", {})
        rot   = _rot_indices()

        active   = [i for i in rot if nodes.get(i,{}).get("status") == "active"]
        maturing = [i for i in rot if nodes.get(i,{}).get("status") in ("maturing","seeded")]
        inactive = [i for i in rot if nodes.get(i,{}).get("status") == "inactive"]
        tas      = {i: nodes.get(i,{}).get("ta") for i in rot}
        _rlog_info(f"A:{len(active)} M:{len(maturing)} I:{len(inactive)} ta={tas}")

        # [empty_pair_bootstrap] A failed stake-info query reports every node as
        # inactive — never act on that.
        if all(nodes.get(i,{}).get("registered") is None for i in rot):
            _rlog_warn("stake-info unavailable — state check skipped")
            return

        # ── Record sweeper candidate (regular window only, sweeper enabled) ──
        # During rotation window, the pool holds freed liquidation stake — don't touch it.
        # Plus a 10-block buffer before rotation window: a sweeper tx fired right
        # before pre-check can stay stuck in mempool and block the rotation liquidate
        # with "spendId exists in mempool" errors. Also skip the buffer block itself
        # (re-check would fire at rotation_window+1 blocks otherwise).
        _rot_win = int(cfg("rotation_window") or 41)
        _sweeper_buffer = 10  # blocks of breathing room between sweeper and rotation
        if bool(cfg("sweeper_enabled")) and blk_left > _rot_win + _sweeper_buffer:
            try:
                pool_now   = _pool_dusk()
                min_sweep  = float(cfg("min_deposit_dusk") or 100.0)
                if pool_now >= min_sweep:
                    with _state_lock:
                        _rotation_state["sweeper_candidate_block"] = block_height
                        _rotation_state["sweeper_candidate_dusk"]  = pool_now
                    _rlog_info(f"sweeper: {pool_now:.4f} DUSK in pool — checking again in {STATE_CHECK_BLOCKS} blocks")
            except Exception:
                pass

        # ── Check if we were waiting for a node to reach ta=1 for re-seed ────
        with _state_lock:
            waiting_idx = _rotation_state.get("waiting_for_ta1_idx")
        if waiting_idx is not None:
            waiting_ta = nodes.get(waiting_idx, {}).get("ta")
            # [empty_pair_bootstrap] The awaited seed never landed (or was eaten
            # by an unstake), or the node went active unseen: waiting on would
            # block every later check (testnet 2026-12-25, epoch 2412).
            if waiting_ta not in (1, 2) and not is_seed_inflight():
                _rlog_warn(f"prov[{waiting_idx}] is not maturing (ta={waiting_ta}) — "
                           f"no longer waiting for its ta=1")
                with _state_lock:
                    _rotation_state["waiting_for_ta1_idx"] = None
            elif waiting_ta == 1:
                # Find the inactive one to re-seed
                inactive_rot = [i for i in rot if nodes.get(i,{}).get("status") == "inactive"
                                and i != waiting_idx]
                if inactive_rot:
                    _rlog_step(f"prov[{waiting_idx}] now ta=1 — re-seeding prov[{inactive_rot[0]}]")
                    with _state_lock:
                        _rotation_state["waiting_for_ta1_idx"] = None
                    threading.Thread(target=_seed_node,
                                     args=(inactive_rot[0], SEED_DUSK, "stagger fix", nodes),
                                     daemon=True).start()
                    return
                else:
                    _rlog_info(f"prov[{waiting_idx}] ta=1, no inactive node to re-seed — clearing wait")
                    with _state_lock:
                        _rotation_state["waiting_for_ta1_idx"] = None
            else:
                pass  # waiting for ta=1 — silent, logged when it happens
                return  # still waiting, don't act on other things

        # ── A:1 M:1 ta=1 → healthy ────────────────────────────────────────────
        if len(active) == 1 and len(maturing) == 1:
            slave_idx = maturing[0]
            slave_ta  = tas.get(slave_idx)
            if slave_ta == 1:
                pass  # healthy — no log (fires every 10 blocks, noisy)
            elif slave_ta == 2:
                pass  # ta=2 not ready — pre-check will warn 5 blocks before window
            return

        # ── A:1 M:0 I:1 → seed inactive ──────────────────────────────────────
        if len(active) == 1 and len(maturing) == 0 and len(inactive) == 1:
            if is_seed_inflight():
                _rlog_info(f"no rot_slave — deposit-race seed of prov[{inactive[0]}] in flight, waiting")
                return
            _rlog_warn(f"no rot_slave — seeding inactive prov[{inactive[0]}] with {SEED_DUSK:.0f} DUSK")
            threading.Thread(target=_seed_node,
                             args=(inactive[0], SEED_DUSK, "periodic check", nodes),
                             daemon=True).start()
            return

        # ── A:1 M:0 I:0 → both rot nodes active (abnormal) ───────────────────
        if len(active) == 2 and len(maturing) == 0:
            stakes = {i: nodes.get(i,{}).get("stake_dusk", 0.0) for i in active}
            smaller = min(stakes, key=stakes.get)
            _rlog_warn(f"both rot nodes active — abnormal state. "
                       f"rotation will liquidate prov[{smaller}] (smaller stake {stakes[smaller]:.0f} DUSK) "
                       f"at next rotation window")
            return

        # ── A:0 M:2 → check stagger ───────────────────────────────────────────
        if len(active) == 0 and len(maturing) == 2:
            ta_vals = sorted([tas.get(i) for i in maturing if tas.get(i) is not None])
            if ta_vals == [1, 2]:
                return  # healthy stagger — silent
            # Both same ta — bad stagger, deactivate smaller
            stakes = {i: nodes.get(i,{}).get("stake_dusk", 0.0) for i in maturing}
            smaller = min(stakes, key=stakes.get)
            larger  = max(stakes, key=stakes.get)
            _rlog_warn(f"both maturing with ta={ta_vals} — deactivating prov[{smaller}] "
                       f"({stakes[smaller]:.0f} DUSK) to fix stagger")
            _rlog_step(f"will re-seed prov[{smaller}] after prov[{larger}] reaches ta=1")
            with _state_lock:
                _rotation_state["waiting_for_ta1_idx"] = larger
            threading.Thread(target=_deactivate_maturing,
                             args=(smaller, nodes), daemon=True).start()
            return

        # ── A:0 M:1 I:1 → seed inactive ──────────────────────────────────────
        if len(active) == 0 and len(maturing) == 1 and len(inactive) == 1:
            if is_seed_inflight():
                _rlog_info(f"no active provisioner — deposit-race seed of prov[{inactive[0]}] in flight, waiting")
                return
            # [empty_pair_bootstrap] Seeding next to a ta=2 node leaves both at
            # ta=2 (bad stagger) — hold until it reaches ta=1.
            if tas.get(maturing[0]) != 1:
                _rlog_info(f"prov[{maturing[0]}] at ta=2 — seeding prov[{inactive[0]}] once it reaches ta=1")
                wait_for_ta1(maturing[0])
                return
            _rlog_warn(f"no active provisioner, one maturing — seeding prov[{inactive[0]}]")
            threading.Thread(target=_seed_node,
                             args=(inactive[0], SEED_DUSK, "periodic check", nodes),
                             daemon=True).start()
            return

        # ── A:0 M:0 I:2 → seed one, wait for ta=1, then seed second ──────────
        if len(active) == 0 and len(maturing) == 0 and len(inactive) == 2:
            if is_seed_inflight():
                _rlog_info("rotation pair empty — deposit-race seed in flight, waiting")
                return
            # [empty_pair_bootstrap] A node without residual rewards can be
            # seeded at once; one with rewards needs a ~50s reset first.
            dirty  = [i for i in inactive if nodes.get(i,{}).get("reward_dusk", 0.0) > 0]
            target, other = sorted(inactive, key=lambda i: (i in dirty, i))
            pool   = _pool_dusk()
            if pool < SEED_DUSK:
                # Use the idle time for the reset, so that the next deposit can
                # be seeded without it. Once per node and epoch, and early
                # enough to be done (≤ 5 min) before the rotation window.
                todo = [i for i in dirty if _reward_reset_epoch.get(i) != cur_epoch]
                if todo and blk_left > _rot_win + 40:
                    _reward_reset_epoch[todo[0]] = cur_epoch
                    threading.Thread(target=_clear_residual_rewards,
                                     args=(todo[0], nodes), daemon=True).start()
                    return
                _rlog_warn(f"A:0 M:0 I:2 — need {SEED_DUSK:.0f} DUSK but pool={pool:.2f}. waiting…")
                return
            _rlog_step(f"A:0 M:0 I:2 — seeding prov[{target}] with {SEED_DUSK:.0f} DUSK")
            _rlog_step(f"will seed prov[{other}] after prov[{target}] reaches ta=1")
            with _state_lock:
                _rotation_state["waiting_for_ta1_idx"] = target
            threading.Thread(target=_seed_node,
                             args=(target, SEED_DUSK, "initial bootstrap", nodes),
                             daemon=True).start()
            return

        _rlog_warn(f"unhandled state: A:{len(active)} M:{len(maturing)} I:{len(inactive)} ta={tas}")

    except Exception as e:
        _rlog_err(f"state check error: {e}")


# ── Sweeper ───────────────────────────────────────────────────────────────────

def _run_sweeper(candidate_dusk: float, delta: float, blk_left: int) -> None:
    """
    Fires 10 blocks after a pool candidate was recorded.
    delta is snapshotted atomically in on_block before this thread starts.
    idle_est = candidate + delta (deposits + rewards + liquidations - activations)
    """
    try:
        rot_win    = int(cfg("rotation_window") or 41)
        snatch_win = int(cfg("snatch_window")   or 11)
        min_sweep  = float(cfg("min_deposit_dusk") or 100.0)

        idle_est = max(0.0, candidate_dusk + delta)

        _rlog_info(f"sweeper: re-check — candidate={candidate_dusk:.4f} delta={delta:+.4f} idle≈{idle_est:.4f} DUSK")

        if idle_est < min_sweep:
            _rlog_info(f"sweeper: idle {idle_est:.4f} < {min_sweep:.0f} DUSK threshold — skipping")
            return

        # Fresh pool fetch to confirm
        pool = _pool_dusk()
        _rlog_info(f"sweeper: real pool={pool:.4f} DUSK")
        if pool < min_sweep:
            _rlog_info(f"sweeper: pool empty or below threshold — skipping")
            return

        # Use the lower of estimate and actual (be conservative)
        alloc_dusk = min(idle_est, pool)
        if alloc_dusk < min_sweep:
            return

        in_snatch_or_rot = blk_left <= rot_win

        # Pick target based on window
        st    = _assess()
        nodes = st.get("by_idx", {})
        rot   = _rot_indices()
        master = _master_idx()

        rot_slave_idx  = next((i for i in rot
                               if i != master
                               and nodes.get(i,{}).get("status") in ("maturing","seeded")
                               and nodes.get(i,{}).get("ta") == 1), None)
        rot_active_idx = next((i for i in rot
                               if i != master
                               and nodes.get(i,{}).get("status") == "active"
                               and nodes.get(i,{}).get("ta") == 0), None)

        if in_snatch_or_rot and rot_slave_idx is not None:
            # Cap to global available capacity (no slash penalty but capacity still applies)
            try:
                from .assess import _fetch_capacity_cached
                cap       = _fetch_capacity_cached(_pw())
                available = max(0.0, cap.get("active_maximum", 0.0) - cap.get("active_current", 0.0))
                if available < min_sweep:
                    _rlog_warn(f"sweeper: capacity full — available={available:.2f} DUSK — skipping")
                    return
                alloc_dusk = min(alloc_dusk, available)
            except Exception as _ce:
                _rlog_warn(f"sweeper: capacity check error: {_ce}")
                return
            target_idx = rot_slave_idx
            label = "rot/snatch → rot_slave (ta=1, no slash)"
        elif rot_active_idx is not None:
            # Check BOTH global capacity AND slash headroom for active top-up
            try:
                from .assess import _fetch_capacity_cached, _max_topup_active
                cap       = _fetch_capacity_cached(_pw())
                # Global capacity: active_current already includes locked
                available = max(0.0, cap.get("active_maximum", 0.0) - cap.get("active_current", 0.0))
                if available < min_sweep:
                    _rlog_warn(f"sweeper: capacity full — available={available:.2f} DUSK — skipping")
                    return
                # Slash headroom: additional constraint for topping up active node
                headroom = _max_topup_active(cap)
                if headroom <= 0:
                    _rlog_warn(f"sweeper: rot_active slash headroom exhausted — skipping {alloc_dusk:.2f} DUSK")
                    try:
                        from .events import _dlog
                        _dlog({"type":"deposit_skipped","step":0,
                               "msg":f"sweeper: rot_active slash headroom exhausted — {alloc_dusk:.4f} DUSK stays in pool",
                               "amount":alloc_dusk,"ok":False})
                    except Exception:
                        pass
                    return
                # Cap to the more restrictive of the two limits
                alloc_dusk = min(alloc_dusk, available, headroom)
            except Exception as e:
                _rlog_warn(f"sweeper: capacity check error: {e}")
                return
            target_idx = rot_active_idx
            label = "regular → rot_active (slash-capped)"
        else:
            return  # no valid target

        target_addr = _addr(target_idx, nodes)
        if not target_addr:
            _rlog_err(f"sweeper: no address for prov[{target_idx}]")
            return

        from .wallet import WALLET_PATH
        # [pool_balance_clamp] clamp to actual pool balance before activation
        from .pool import clamp_to_pool_balance
        alloc_dusk = clamp_to_pool_balance(alloc_dusk, f"sweeper[prov{target_idx}]")
        if alloc_dusk < 10.0:
            _rlog_warn(f"sweeper: clamped to {alloc_dusk:.4f} DUSK — too small, skipping")
            return
        alloc_lux = round(alloc_dusk * 1e9)
        _rlog_step(f"sweeper: {alloc_dusk:.4f} DUSK idle → prov[{target_idx}] [{label}]")
        r = _cmd(f"pool stake-activate --skip-confirmation "
                 f"--amount {alloc_lux} --provisioner {target_addr} "
                 f"--provisioner-wallet {WALLET_PATH} --provisioner-password '{_pw()}'")
        # Invalidate capacity cache regardless of result — either we used capacity or tx failed
        try:
            from .assess import _invalidate_capacity_cache
            _invalidate_capacity_cache()
        except Exception:
            pass

        if r.get("ok"):
            _rlog_ok(f"sweeper: allocated {alloc_dusk:.4f} DUSK → prov[{target_idx}]")
            try:
                from .events import mark_sweeper_activation
                mark_sweeper_activation(target_addr)
            except Exception:
                pass
        else:
            _rlog_err(f"sweeper: allocation failed: {r.get('stderr','')[:400]}")

    except Exception as e:
        _rlog_err(f"sweeper error: {e}")


# ── Pre-rotation check ────────────────────────────────────────────────────────

def _precheck_rotation(cur_epoch: int) -> None:
    """5 blocks before rotation window. Go/no-go for rotation this epoch."""
    try:
        st    = _assess()
        nodes = st.get("by_idx", {})
        rot   = _rot_indices()

        rot_active_idx = next((i for i in rot
                               if nodes.get(i,{}).get("status") == "active"
                               and nodes.get(i,{}).get("ta") == 0), None)
        rot_slave_idx  = next((i for i in rot
                               if nodes.get(i,{}).get("status") in ("maturing","seeded")
                               and nodes.get(i,{}).get("ta") == 1), None)

        with _state_lock:
            _rotation_state["precheck_done_epoch"] = cur_epoch
        _save_state()

        if rot_active_idx is None:
            _rlog_warn(f"pre-check epoch {cur_epoch}: no rot_active (ta=0) — skipping rotation")
            _alert_rotation_failure(cur_epoch, "rotation skipped: no active rotation node",
                                    "pre-check found neither rotation node active (or could not read the stakes)",
                                    "no txs sent this epoch")
            _bump_epoch(cur_epoch)
            return

        if rot_slave_idx is None:
            # Check for A:2 — both rot nodes active, no maturing node.
            # Special case: liquidate the smaller one to recover healthy state.
            both_active = [i for i in rot if nodes.get(i,{}).get("status") == "active"]
            if len(both_active) == 2:
                stakes = {i: nodes.get(i,{}).get("stake_dusk", 0.0) for i in both_active}
                smaller_idx = min(stakes, key=stakes.get)
                _rlog_warn(f"pre-check epoch {cur_epoch}: A:2 detected — "
                           f"will liquidate prov[{smaller_idx}] ({stakes[smaller_idx]:.2f} DUSK) "
                           f"to recover healthy state")
                # Allow rotation to proceed — _run_rotation handles A:2 path
                return
            ta_summary = {i: nodes.get(i,{}).get("ta") for i in rot}
            _rlog_warn(f"pre-check epoch {cur_epoch}: no rot_slave (ta=1) found, "
                       f"ta={ta_summary} — skipping rotation this epoch")
            _alert_rotation_failure(cur_epoch, "rotation skipped: no maturing rotation node",
                                    f"epochs until active: {ta_summary}",
                                    "no txs sent this epoch")
            _bump_epoch(cur_epoch)
            return

        rot_active_stake = nodes.get(rot_active_idx,{}).get("stake_dusk", 0.0)
        rot_slave_stake  = nodes.get(rot_slave_idx,{}).get("stake_dusk", 0.0)
        _rlog_ok(f"pre-check epoch {cur_epoch}: ✓ ready — "
                 f"rot_active=prov[{rot_active_idx}] {rot_active_stake:.2f} DUSK | "
                 f"rot_slave=prov[{rot_slave_idx}] {rot_slave_stake:.2f} DUSK (ta=1)")

    except Exception as e:
        _rlog_err(f"pre-check error: {e}")


# ── Seed node ─────────────────────────────────────────────────────────────────

# [empty_pair_bootstrap] node idx → epoch of its last idle-time reward reset
_reward_reset_epoch: dict = {}


def _reset_provisioner(idx: int, addr: str, reward_dusk: float) -> bool:
    """Liquidate + terminate an inactive node that still holds rewards, so that
    it can be seeded again. True once both are confirmed."""
    _rlog_step(f"seed prov[{idx}]: residual reward {reward_dusk:.4f} DUSK detected — "
               f"liquidate+terminate to reset before seeding")
    from .rues import (
        register_tx_confirm as _rtc_pre,
        get_tx_confirm_result as _gtcr_pre,
        wait_for_block as _wait_pre,
    )

    # ── Pre-reset liquidate (with confirmation) ────────────────────────
    _liq_evt_pre = _rtc_pre("liquidate", addr)
    r_liq = _cmd(f"pool liquidate --skip-confirmation --provisioner {addr}")
    if not r_liq.get("ok"):
        err = r_liq.get("stderr", "")[:300]
        if any(x in err.lower() for x in ("no stake", "nothing to liquidate", "does not exist")):
            _rlog_warn(f"seed prov[{idx}]: pre-liquidate: already empty — proceeding")
            _liq_evt_pre.set()
        else:
            _rlog_err(f"seed prov[{idx}]: pre-liquidate failed: {err}")
            return False
    else:
        _rlog_info(f"seed prov[{idx}]: pre-liquidate tx sent — waiting for confirmation (120s)…")
    if not _liq_evt_pre.wait(timeout=120):
        _rlog_err(f"seed prov[{idx}]: pre-liquidate confirmation timeout — aborting")
        return False

    # n+2 block gap before terminate
    _liq_res_pre   = _gtcr_pre("liquidate", addr)
    _liq_block_pre = (_liq_res_pre or {}).get("block_height", 0)
    if _liq_block_pre:
        _target_pre = _liq_block_pre + 1
        _rlog_step(f"  ↳ pre-liquidate executed at block {_liq_block_pre}; "
                   f"waiting for block {_target_pre} (n+2 safety)")
        if not _wait_pre(_target_pre, timeout=60):
            _rlog_warn(f"  ↳ block-gap wait timeout — proceeding anyway")
    else:
        _rlog_warn(f"  ↳ no block_height in pre-liquidate result — falling back to 22s sleep")
        import time as _time_pre; _time_pre.sleep(22)

    # ── Pre-reset terminate (with confirmation) ────────────────────────
    _term_evt_pre = _rtc_pre("terminate", addr)
    r_term = _cmd(f"pool terminate --skip-confirmation --provisioner {addr}")
    if not r_term.get("ok"):
        _rlog_err(f"seed prov[{idx}]: pre-terminate failed: {r_term.get('stderr','')[:300]}")
        return False
    _rlog_info(f"seed prov[{idx}]: pre-terminate tx sent — waiting for confirmation (120s)…")
    if not _term_evt_pre.wait(timeout=120):
        _rlog_err(f"seed prov[{idx}]: pre-terminate confirmation timeout — aborting")
        return False
    _rlog_ok(f"seed prov[{idx}]: provisioner reset — proceeding with seed")
    return True


def _clear_residual_rewards(idx: int, nodes: dict) -> None:
    """[empty_pair_bootstrap] Reset an empty rotation node while there is nothing
    to seed it with. The freed rewards go to the pool, as with any terminate."""
    _set_state(IN_PROGRESS)
    try:
        addr = _addr(idx, nodes)
        if addr:
            _reset_provisioner(idx, addr, nodes.get(idx, {}).get("reward_dusk", 0.0))
    except Exception as e:
        _rlog_err(f"reset prov[{idx}] error: {e}")
    finally:
        _set_state(ROTATING)


def _seed_node(idx: int, amount_dusk: float, reason: str, nodes: dict = None) -> None:
    """Stake exactly amount_dusk into an inactive provisioner.
    If the node has residual rewards (inactive but reward_dusk > 0),
    runs liquidate + terminate first to fully reset the provisioner record.
    """
    _set_state(IN_PROGRESS)
    try:
        from .wallet import WALLET_PATH
        addr = cfg(f"prov_{idx}_address") or ""
        if not addr:
            _rlog_err(f"seed: prov_{idx}_address not configured")
            _set_state(ROTATING); return

        # Pre-reset: if node has residual rewards, liquidate+terminate to clean state
        # ── [n2_gap_hotfix] full tx_confirm + n+2 block gap (was unconfirmed before) ──
        reward_dusk = (nodes or {}).get(idx, {}).get("reward_dusk", 0.0) if nodes else 0.0
        if reward_dusk > 0:
            if not _reset_provisioner(idx, addr, reward_dusk):
                _set_state(ROTATING); return

        pool = _pool_dusk()
        if pool < amount_dusk:
            _rlog_warn(f"seed prov[{idx}] ({reason}): pool {pool:.2f} < {amount_dusk:.0f} DUSK — skipping")
            _set_state(ROTATING); return

        # Check global capacity — active_current already includes locked
        try:
            from .assess import _fetch_capacity_cached
            cap       = _fetch_capacity_cached(_pw())
            available = max(0.0, cap.get("active_maximum", 0.0) - cap.get("active_current", 0.0))
            if available < amount_dusk:
                _rlog_warn(f"seed prov[{idx}] ({reason}): capacity full — "
                           f"available={available:.2f} DUSK < {amount_dusk:.0f} DUSK — skipping")
                _set_state(ROTATING); return
        except Exception as _ce:
            _rlog_warn(f"seed prov[{idx}]: capacity check error: {_ce} — proceeding")

        amount_lux = round(amount_dusk * 1e9)
        _rlog_step(f"seeding prov[{idx}] {amount_dusk:.0f} DUSK [{reason}]")
        from .rues import register_tx_confirm as _rtc, get_tx_confirm_result as _gtcr
        _seed_evt = _rtc("stake_activate", addr)
        r = _cmd(
            f"pool stake-activate --skip-confirmation "
            f"--amount {amount_lux} --provisioner {addr} "
            f"--provisioner-wallet {WALLET_PATH} --provisioner-password '{_pw()}'")
        if not r.get("ok"):
            err = r.get("stderr","")[:120]
            _rlog_err(f"seed prov[{idx}] failed (CLI): {err}")
        else:
            _rlog_info(f"seed prov[{idx}] tx sent — waiting for on-chain confirmation (120s)…")
            if _seed_evt.wait(timeout=120):
                _seed_res = _gtcr("stake_activate", addr)
                _oc_err   = (_seed_res or {}).get("err")
                if _oc_err:
                    _rlog_err(f"seed prov[{idx}] FAILED on-chain: {str(_oc_err)[:120]}")
                else:
                    _rlog_ok(f"prov[{idx}] seeded {amount_dusk:.0f} DUSK → maturing (ta=2)")
            else:
                _rlog_warn(f"seed prov[{idx}] confirmation timeout — state check will verify")
    except Exception as e:
        _rlog_err(f"seed prov[{idx}] error: {e}")
    finally:
        _set_state(ROTATING)


# ── Deactivate maturing node (stagger fix) ────────────────────────────────────

def _deactivate_maturing(idx: int, nodes: dict) -> None:
    """Deactivate a maturing node (no slash — safe for ta=1 or ta=2)."""
    _set_state(IN_PROGRESS)
    try:
        addr = _addr(idx, nodes)
        if not addr:
            _rlog_err(f"deactivate prov[{idx}]: address not configured")
            _set_state(ROTATING); return

        _rlog_step(f"deactivating maturing prov[{idx}] to fix stagger")
        r = _cmd(f"pool stake-deactivate --skip-confirmation --provisioner {addr}")
        if r.get("ok"):
            _rlog_ok(f"prov[{idx}] deactivated — stake returned to pool")
            with _state_lock:
                _rotation_state["pending_deactivate"] = None
        else:
            err = r.get("stderr","")[:120]
            _rlog_err(f"deactivate prov[{idx}] failed: {err} — will retry")
            with _state_lock:
                _rotation_state["pending_deactivate"] = addr
            _save_state()
    except Exception as e:
        _rlog_err(f"deactivate prov[{idx}] error: {e}")
    finally:
        _set_state(ROTATING)


# ── A:2 recovery sequence ─────────────────────────────────────────────────────

def _run_rotation_a2(cur_epoch: int, smaller_idx: int, nodes: dict) -> str | None:
    """
    Abnormal A:2 recovery: both rot nodes active, no maturing node.
    Liquidate + terminate the smaller one, re-seed it → back to A:1 M:1 next epoch.
    No bulk allocation (no ta=1 target exists).
    """
    from .wallet import WALLET_PATH
    from .rues import register_tx_confirm, get_tx_confirm_result

    addr        = _addr(smaller_idx, nodes)
    stake_dusk  = nodes[smaller_idx].get("stake_dusk", 0.0)
    locked_dusk = nodes[smaller_idx].get("locked_dusk", 0.0)
    reward_dusk = nodes[smaller_idx].get("reward_dusk", 0.0)

    _rlog_step(f"─── A:2 recovery epoch {cur_epoch} ───")
    _rlog_info(f"liquidating smaller rot node prov[{smaller_idx}] "
               f"stake={stake_dusk:.2f} locked={locked_dusk:.2f} DUSK")

    # ── Step 1: liquidate ─────────────────────────────────────────────────────
    _rlog_step(f"[1/3] liquidate prov[{smaller_idx}]")
    liq_evt = register_tx_confirm("liquidate", addr)
    r_liq   = _cmd(f"pool liquidate --skip-confirmation --provisioner {addr}")
    if not r_liq.get("ok"):
        err = r_liq.get("stderr","")[:300]
        if any(x in err.lower() for x in ("no stake", "does not exist", "nothing to liquidate")):
            _rlog_warn("[1/3] liquidate: already empty — proceeding")
            liq_evt.set()
        else:
            _rlog_err(f"[1/3] liquidate FAILED: {err} — aborting A:2 recovery")
            _alert_rotation_failure(cur_epoch, f"A:2 recovery: liquidate prov[{smaller_idx}] failed (CLI)",
                                    err or "wallet CLI error",
                                    "A:2 recovery aborted; pair stays in the abnormal A:2 state, retry next epoch")
            _set_state(ROTATING); _bump_epoch(cur_epoch); return
    else:
        _rlog_info("[1/3] liquidate tx sent — waiting for confirmation (120s)…")

    if not liq_evt.wait(timeout=120):
        _rlog_err("[1/3] liquidate confirmation timeout — aborting A:2 recovery")
        _alert_rotation_failure(cur_epoch, f"A:2 recovery: liquidate prov[{smaller_idx}] confirmation timeout",
                                "no tx/executed event within 120s",
                                "A:2 recovery aborted; VERIFY on-chain whether the liquidate landed "
                                "(stake may be sitting in the pool)")
        _set_state(ROTATING); _bump_epoch(cur_epoch); return
    # Verify on-chain err (tx made it to a block but may have reverted)
    _liq_res = get_tx_confirm_result("liquidate", addr)
    _liq_err = (_liq_res or {}).get("err")
    if _liq_err:
        _rlog_err(f"[1/3] liquidate REVERTED on-chain: {str(_liq_err)[:200]} — aborting A:2 recovery")
        _alert_rotation_failure(cur_epoch, f"A:2 recovery: liquidate prov[{smaller_idx}] reverted on-chain",
                                str(_liq_err)[:200],
                                "A:2 recovery aborted; pair stays in the abnormal A:2 state, retry next epoch")
        _set_state(ROTATING); _bump_epoch(cur_epoch); return
    _rlog_ok(f"[1/3] liquidate confirmed — {stake_dusk + locked_dusk:.4f} DUSK freed to pool")

    # ── [n2_gap_hotfix] n+2 block gap before terminate ──────────────
    # Wait until block_accepted >= executed_block + 1 so terminate cannot be
    # included earlier than executed_block + 2 (contract requirement).
    _liq_block_a2 = (_liq_res or {}).get("block_height", 0)
    if _liq_block_a2:
        from .rues import wait_for_block as _wait_for_block_a2
        _target_a2 = _liq_block_a2 + 1
        _rlog_step(f"  ↳ liquidate executed at block {_liq_block_a2}; waiting for block {_target_a2} (n+2 safety)")
        if not _wait_for_block_a2(_target_a2, timeout=60):
            _rlog_warn(f"  ↳ block-gap wait timeout (target {_target_a2}) — proceeding anyway")
    else:
        _rlog_warn("  ↳ no block_height in liquidate result — falling back to 22s sleep")
        import time as _time_a2; _time_a2.sleep(22)

    # ── Step 2: terminate ─────────────────────────────────────────────────────
    _rlog_step(f"[2/3] terminate prov[{smaller_idx}] (free rewards)")
    term_evt = register_tx_confirm("terminate", addr)
    r_term   = _cmd(f"pool terminate --skip-confirmation --provisioner {addr}")
    if not r_term.get("ok"):
        err = r_term.get("stderr","")[:300]
        _rlog_err(f"[2/3] terminate FAILED: {err} — marking for retry")
        with _state_lock:
            _rotation_state["pending_terminate"] = addr
        _save_state()
    else:
        _rlog_info("[2/3] terminate tx sent — waiting for confirmation (120s)…")
        if term_evt.wait(timeout=120):
            _term_res = get_tx_confirm_result("terminate", addr)
            _term_err = (_term_res or {}).get("err")
            if _term_err:
                _rlog_err(f"[2/3] terminate REVERTED on-chain: {str(_term_err)[:200]} — marking for retry")
                with _state_lock:
                    _rotation_state["pending_terminate"] = addr
                _save_state()
            else:
                _rlog_ok(f"[2/3] terminate confirmed — {reward_dusk:.4f} DUSK rewards freed")
                with _state_lock:
                    _rotation_state["pending_terminate"] = None
                _save_state()
        else:
            _rlog_err("[2/3] terminate confirmation timeout — marking for retry")
            with _state_lock:
                _rotation_state["pending_terminate"] = addr
            _save_state()

    # ── Step 3: re-seed → ta=2 ────────────────────────────────────────────────
    # No bulk allocation — the other active node stays untouched.
    # Freed stake goes into pool; re-seed takes 1000 back out.
    _rlog_step(f"[3/3] re-seed prov[{smaller_idx}] with {SEED_DUSK:.0f} DUSK → ta=2")
    seed_evt = register_tx_confirm("stake_activate", addr)
    seed_lux = round(SEED_DUSK * 1e9)
    r_seed   = _cmd(
        f"pool stake-activate --skip-confirmation "
        f"--amount {seed_lux} --provisioner {addr} "
        f"--provisioner-wallet {WALLET_PATH} --provisioner-password '{_pw()}'")
    if not r_seed.get("ok"):
        _rlog_err(f"[3/3] re-seed FAILED (CLI): {r_seed.get('stderr','')[:300]}")
        _rlog_info("[3/3] state check will retry seeding from pool on next tick")
        _alert_rotation_failure(cur_epoch, f"A:2 recovery: re-seed of prov[{smaller_idx}] failed (CLI)",
                                r_seed.get('stderr','')[:200] or "wallet CLI error",
                                "liquidated stake is in the pool but the node is not re-seeded — "
                                "state check retries from pool")
        _set_state(ROTATING); _bump_epoch(cur_epoch); return
    _rlog_info("[3/3] re-seed tx sent — waiting for on-chain confirmation (120s)…")
    if not seed_evt.wait(timeout=120):
        _rlog_warn("[3/3] re-seed confirmation timeout — state check will verify")
    else:
        _a2_res = get_tx_confirm_result("stake_activate", addr)
        if (_a2_res or {}).get("err"):
            _rlog_err(f"[3/3] re-seed FAILED on-chain: {str(_a2_res['err'])[:200]}")
            _rlog_info("[3/3] state check will retry seeding from pool on next tick")
            _alert_rotation_failure(cur_epoch, f"A:2 recovery: re-seed of prov[{smaller_idx}] reverted on-chain",
                                    str(_a2_res['err'])[:200],
                                    "liquidated stake is in the pool but the node is not re-seeded — "
                                    "state check retries from pool")
            _set_state(ROTATING); _bump_epoch(cur_epoch); return
        _rlog_ok(f"[3/3] prov[{smaller_idx}] re-seeded {SEED_DUSK:.0f} DUSK → ta=2 (confirmed)")

    _rlog_ok(f"─── A:2 recovery epoch {cur_epoch} complete ✓ ───")
    _rlog_info(f"next state: prov[{smaller_idx}] → ta=1 next epoch → healthy A:1 M:1")

    # [redistribute_preseed_a2] Optional (default off): the A:2 recovery has
    # no bulk allocation, so an ARMED pre-seed would otherwise lose the whole
    # window. perform_preseed() checks pool + capacity itself and defers when
    # the pool cannot fund the seeds.
    if cfg("redistribute_preseed_on_a2"):
        try:
            from .redistribute import wants_preseed, perform_preseed
            if wants_preseed(cur_epoch):
                _rlog_step("redistribute: pre-seeding the landing node(s) after A:2 recovery")
                perform_preseed(cur_epoch)
        except Exception as _rd_err:
            _rlog_warn(f"redistribute preseed hook (A:2) error: {_rd_err}")
    _set_state(ROTATING)
    _bump_epoch(cur_epoch)
    return "recovered"


# ── Main rotation sequence ────────────────────────────────────────────────────

def _run_rotation(cur_epoch: int) -> None:
    """[epoch_summary] Run the rotation and report it on Telegram.
    Problems go out right away (the operator may still act before the snatch
    window); the node table follows at the start of the next epoch."""
    global _rotation_problems
    _rotation_problems = []
    try:
        outcome = _rotation_sequence(cur_epoch)
    finally:
        problems, _rotation_problems = _rotation_problems, None
    if outcome == "consolidated" and not problems:
        return   # redistribute has sent its own result
    outcome = outcome or "failed"
    if problems or outcome == "failed":
        try:
            from .telegram import alert_rotation_result
            alert_rotation_result(cur_epoch, outcome, problems, [], None)
        except Exception as _err:
            _rlog_warn(f"rotation summary: telegram error: {_err}")
        outcome = "status"
    _send_epoch_start_report(cur_epoch, outcome)


def _rotation_sequence(cur_epoch: int) -> str | None:
    """Returns "complete", "recovered" (A:2), "consolidated", or None if aborted."""
    _set_state(IN_PROGRESS)
    try:
        # ── [redistribute] consolidate hook (epoch N+1) ─────────────────
        # If a redistribution is PRESEEDED and the new master has reached ta==1,
        # run the consolidate FIRST — it liquidates the current master and must
        # complete inside the rotation window before the snatch window. The
        # normal rotation below still runs afterwards to bring rot_master to
        # target. If consolidate isn't ready this epoch it no-ops and holds.
        try:
            from .redistribute import wants_consolidate, perform_consolidate
            if wants_consolidate(cur_epoch):
                _rlog_step("redistribute: running CONSOLIDATE (owns this window)")
                if perform_consolidate(cur_epoch):
                    # Consolidate took over the whole window (liquidated the
                    # rotation pair too) — skip the normal rotation body.
                    _rlog_ok(f"─── consolidate epoch {cur_epoch}: normal rotation skipped ───")
                    _set_state(ROTATING); _bump_epoch(cur_epoch); return "consolidated"
        except Exception as _rd_err:
            _rlog_warn(f"redistribute consolidate hook error: {_rd_err}")

        from .wallet import WALLET_PATH
        from .rues import register_tx_confirm, get_tx_confirm_result

        st    = _assess()
        nodes = st.get("by_idx", {})
        rot   = _rot_indices()

        rot_active_idx = next((i for i in rot
                               if nodes.get(i,{}).get("status") == "active"
                               and nodes.get(i,{}).get("ta") == 0), None)
        rot_slave_idx  = next((i for i in rot
                               if nodes.get(i,{}).get("status") in ("maturing","seeded")
                               and nodes.get(i,{}).get("ta") == 1), None)

        if rot_active_idx is None:
            _rlog_warn("rotation: no rot_active (ta=0) — skipping (pre-check should have caught this)")
            _alert_rotation_failure(cur_epoch, "rotation skipped: no rot_active (ta=0) node",
                                    "neither rotation-pair node is active",
                                    "no txs sent; investigate if this repeats next epoch")
            _set_state(ROTATING); _bump_epoch(cur_epoch); return

        if rot_slave_idx is None:
            # A:2 special case — both rot nodes active, no maturing node.
            both_active = [i for i in rot if nodes.get(i,{}).get("status") == "active"]
            if len(both_active) == 2:
                stakes = {i: nodes.get(i,{}).get("stake_dusk", 0.0) for i in both_active}
                smaller_idx = min(stakes, key=stakes.get)
                return _run_rotation_a2(cur_epoch, smaller_idx, nodes)
            _rlog_warn("rotation: no rot_slave (ta=1) and not A:2 — skipping")
            _alert_rotation_failure(cur_epoch, "rotation skipped: no rot_slave (ta=1) node",
                                    "no maturing node to allocate to and not the A:2 pattern",
                                    "no txs sent; rotation pair state unchanged this epoch")
            _set_state(ROTATING); _bump_epoch(cur_epoch); return

        rot_active_addr = _addr(rot_active_idx, nodes)
        rot_slave_addr  = _addr(rot_slave_idx, nodes)
        stake_dusk  = nodes[rot_active_idx].get("stake_dusk", 0.0)
        locked_dusk = nodes[rot_active_idx].get("locked_dusk", 0.0)
        reward_dusk = nodes[rot_active_idx].get("reward_dusk", 0.0)

        # Freed amounts computed from assessed state — deterministic, no pool query needed.
        # freed_by_liquidate = stake + locked (locked is returned to pool on liquidation)
        # freed_by_terminate = rewards
        freed_by_liquidate = stake_dusk + locked_dusk
        freed_by_terminate = reward_dusk

        _rlog_step(f"─── rotation epoch {cur_epoch} ───")
        _rlog_info(f"rot_active = prov[{rot_active_idx}] | "
                   f"stake={stake_dusk:.2f} locked={locked_dusk:.2f} reward={reward_dusk:.4f} DUSK")
        _rlog_info(f"rot_slave  = prov[{rot_slave_idx}] (ta=1, no slash penalty)")

        # ── Step 1: liquidate ─────────────────────────────────────────────────
        _rlog_step(f"[1/4] liquidate prov[{rot_active_idx}]")
        liq_evt = register_tx_confirm("liquidate", rot_active_addr)
        r_liq   = _cmd(f"pool liquidate --skip-confirmation --provisioner {rot_active_addr}")
        if not r_liq.get("ok"):
            err = r_liq.get("stderr","")[:300]
            if any(x in err.lower() for x in ("no stake", "does not exist", "nothing to liquidate")):
                _rlog_warn(f"[1/4] liquidate: already empty — proceeding")
                liq_evt.set()
            else:
                _rlog_err(f"[1/4] liquidate FAILED: {err} — aborting rotation")
                _alert_rotation_failure(cur_epoch, f"[1/4] liquidate prov[{rot_active_idx}] failed (CLI)",
                                        err or "wallet CLI error",
                                        "rotation aborted; stake untouched on the node, retry next epoch")
                _set_state(ROTATING); _bump_epoch(cur_epoch); return
        else:
            _rlog_info(f"[1/4] liquidate tx sent — waiting for tx/executed confirmation (120s)…")

        if not liq_evt.wait(timeout=120):
            _rlog_err("[1/4] liquidate confirmation timeout — aborting rotation")
            _alert_rotation_failure(cur_epoch, f"[1/4] liquidate prov[{rot_active_idx}] confirmation timeout",
                                    "no tx/executed event within 120s",
                                    "rotation aborted; VERIFY on-chain whether the liquidate landed "
                                    "(stake may be sitting in the pool)")
            _set_state(ROTATING); _bump_epoch(cur_epoch); return
        # Verify on-chain err (tx made it to a block but may have reverted)
        _liq_res = get_tx_confirm_result("liquidate", rot_active_addr)
        _liq_err = (_liq_res or {}).get("err")
        if _liq_err:
            _rlog_err(f"[1/4] liquidate REVERTED on-chain: {str(_liq_err)[:200]} — aborting rotation")
            _alert_rotation_failure(cur_epoch, f"[1/4] liquidate prov[{rot_active_idx}] reverted on-chain",
                                    str(_liq_err)[:200],
                                    "rotation aborted; stake untouched on the node, retry next epoch")
            _set_state(ROTATING); _bump_epoch(cur_epoch); return
        _rlog_ok(f"[1/4] liquidate confirmed — {freed_by_liquidate:.4f} DUSK freed to pool")

        # ── [n2_gap_hotfix] n+2 block gap before terminate ───────────
        # Wait until block_accepted >= executed_block + 1 so terminate cannot
        # be included earlier than executed_block + 2 (contract requirement).
        _liq_block = (_liq_res or {}).get("block_height", 0)
        if _liq_block:
            from .rues import wait_for_block as _wait_for_block
            _target = _liq_block + 1
            _rlog_step(f"  ↳ liquidate executed at block {_liq_block}; waiting for block {_target} (n+2 safety)")
            if not _wait_for_block(_target, timeout=60):
                _rlog_warn(f"  ↳ block-gap wait timeout (target {_target}) — proceeding anyway")
        else:
            _rlog_warn("  ↳ no block_height in liquidate result — falling back to 22s sleep")
            import time as _time; _time.sleep(22)

        # ── Step 2: terminate ─────────────────────────────────────────────────
        _rlog_step(f"[2/4] terminate prov[{rot_active_idx}] (free rewards)")
        term_evt = register_tx_confirm("terminate", rot_active_addr)
        r_term   = _cmd(f"pool terminate --skip-confirmation --provisioner {rot_active_addr}")
        if not r_term.get("ok"):
            err = r_term.get("stderr","")[:300]
            _rlog_err(f"[2/4] terminate FAILED: {err} — marking for retry next epoch")
            freed_by_terminate = 0.0
            with _state_lock:
                _rotation_state["pending_terminate"] = rot_active_addr
            _save_state()
        else:
            _rlog_info(f"[2/4] terminate tx sent — waiting for tx/executed confirmation (120s)…")
            if term_evt.wait(timeout=120):
                _term_res = get_tx_confirm_result("terminate", rot_active_addr)
                _term_err = (_term_res or {}).get("err")
                if _term_err:
                    _rlog_err(f"[2/4] terminate REVERTED on-chain: {str(_term_err)[:200]} — marking for retry")
                    freed_by_terminate = 0.0
                    with _state_lock:
                        _rotation_state["pending_terminate"] = rot_active_addr
                    _save_state()
                else:
                    _rlog_ok(f"[2/4] terminate confirmed — {reward_dusk:.4f} DUSK rewards freed to pool")
                    with _state_lock:
                        _rotation_state["pending_terminate"] = None
                    _save_state()
            else:
                _rlog_err("[2/4] terminate confirmation timeout — marking for retry")
                freed_by_terminate = 0.0
                with _state_lock:
                    _rotation_state["pending_terminate"] = rot_active_addr
                _save_state()

        # ── Step 3: allocate bulk to rot_slave (ta=1) ─────────────────────────
        # Allocate BEFORE re-seeding so the large amount lands safely first.
        # Recycling the liquidated stake is capacity-neutral: active_current dropped
        # by (stake + locked) and we put that amount back. The terminate rewards
        # are NOT neutral — they were never in active_current, so re-staking them
        # grows it.
        # [redistribute_preseed_reserve] When a redistribution is ARMED and its
        # pre-seed will run after this rotation, that seed also comes out of the
        # pool. Reserve a second SEED_DUSK here (pool AND capacity headroom) or
        # the pre-seed reverts "should not exceed the pending stake" on a pool
        # the rotation just emptied (mainnet epoch 2536, 2026-10-12).
        # [six_nodes] one SEED_DUSK per landing node (the bootstrap seeds several).
        _preseed_reserve = 0.0
        try:
            from .redistribute import preseed_reserve_dusk as _rd_preseed_reserve
            _preseed_reserve = float(_rd_preseed_reserve(cur_epoch) or 0.0)
            if _preseed_reserve > 0:
                _rlog_info(f"[3/4] redistribute pre-seed pending — reserving an extra "
                           f"{_preseed_reserve:.0f} DUSK in the pool for it")
        except Exception as _rd_err:
            _rlog_warn(f"[3/4] redistribute pre-seed check error: {_rd_err} — no extra reserve")
        pool_reserve = SEED_DUSK + _preseed_reserve

        alloc_dusk = max(0.0, freed_by_liquidate + freed_by_terminate - pool_reserve)
        _rlog_step(f"[3/4] allocate freed stake → rot_slave prov[{rot_slave_idx}] (ta=1, no slash)")
        _rlog_info(
            f"[3/4] liquidate freed {freed_by_liquidate:.4f} DUSK + "
            f"terminate freed {freed_by_terminate:.4f} DUSK - "
            f"reserve {pool_reserve:.0f} DUSK"
            f" = {alloc_dusk:.4f} DUSK to allocate")

        # [seed_capacity_reserve] At the cap, the re-staked rewards eat the headroom
        # the [4/4] re-seed needs → seed reverts "should have enough max capacity"
        # and the pair is stuck A:1 M:0 I:1. Keep SEED_DUSK of headroom free; the
        # surplus stays in the pool. Never clamp below the recycled stake itself
        # (capacity-neutral, always fits) so a bad capacity read can't strand it.
        try:
            from .assess import _fetch_capacity_cached
            _cap = _fetch_capacity_cached(_pw(), force=True)
            if _cap.get("active_maximum", 0.0) > 0:
                _reserve  = pool_reserve + 0.001   # float slack, cap is DUSK floats
                _headroom = _cap["active_maximum"] - _cap.get("active_current", 0.0)
                _fits     = max(0.0, _headroom - _reserve, freed_by_liquidate - _reserve)
                if alloc_dusk > _fits:
                    _rlog_warn(f"[3/4] capacity headroom {_headroom:.4f} DUSK — allocating {_fits:.4f} "
                               f"instead of {alloc_dusk:.4f} to keep {pool_reserve:.0f} DUSK free for the "
                               f"seed(s); {alloc_dusk - _fits:.4f} DUSK stays in pool")
                    alloc_dusk = _fits
        except Exception as _cap_err:
            _rlog_warn(f"[3/4] capacity check error: {_cap_err} — allocating unclamped")

        # [pool_balance_clamp] clamp to actual pool balance before activation.
        # [seed_pool_reserve] Keep SEED_DUSK in the pool for the [4/4] re-seed:
        # user unstakes are served from the pool, so one landing between the
        # liquidate and here (26.8k DUSK in the terminate block, testnet epoch
        # 2076) otherwise lets the clamp hand the whole pool to rot_slave and
        # the seed reverts "should not exceed the pending stake".
        from .pool import clamp_to_pool_balance
        alloc_dusk = clamp_to_pool_balance(alloc_dusk, f"[3/4] alloc[prov{rot_slave_idx}]",
                                           reserve_dusk=pool_reserve)
        if alloc_dusk < 10.0:
            _rlog_warn(f"[3/4] only {alloc_dusk:.2f} DUSK to allocate — nothing sent to rot_slave")
        else:
            alloc_lux = round(alloc_dusk * 1e9)
            alloc_evt = register_tx_confirm("stake_activate", rot_slave_addr)
            r_alloc   = _cmd(
                f"pool stake-activate --skip-confirmation "
                f"--amount {alloc_lux} --provisioner {rot_slave_addr} "
                f"--provisioner-wallet {WALLET_PATH} --provisioner-password '{_pw()}'")
            if r_alloc.get("ok"):
                _rlog_info(f"[3/4] allocation tx sent — waiting for confirmation (120s)…")
                if alloc_evt.wait(timeout=120):
                    _alloc_res = get_tx_confirm_result("stake_activate", rot_slave_addr)
                    if (_alloc_res or {}).get("err"):
                        _rlog_err(f"[3/4] allocation FAILED on-chain: {str(_alloc_res['err'])[:200]}")
                        _rlog_info("[3/4] remaining stake stays in pool — deposit race will handle it")
                        _alert_rotation_failure(cur_epoch,
                                                f"[3/4] allocation to rot_slave prov[{rot_slave_idx}] reverted on-chain",
                                                str(_alloc_res['err'])[:200],
                                                f"{alloc_dusk:,.0f} DUSK stranded in the pool — "
                                                f"EXPOSED to the snatch window unless re-allocated")
                    else:
                        _rlog_ok(f"[3/4] {alloc_dusk:.4f} DUSK → prov[{rot_slave_idx}] (ta=1) confirmed")
                else:
                    _rlog_warn(f"[3/4] allocation confirmation timeout — stake likely landed, continuing")
            else:
                _rlog_err(f"[3/4] allocation failed (CLI): {r_alloc.get('stderr','')[:300]}")
                _rlog_info("[3/4] remaining stake stays in pool — deposit race will handle it")
                _alert_rotation_failure(cur_epoch,
                                        f"[3/4] allocation to rot_slave prov[{rot_slave_idx}] failed (CLI)",
                                        r_alloc.get('stderr','')[:200] or "wallet CLI error",
                                        f"{alloc_dusk:,.0f} DUSK stranded in the pool — "
                                        f"EXPOSED to the snatch window unless re-allocated")

        # ── Step 4: re-seed rot_active → ta=2 ────────────────────────────────
        _rlog_step(f"[4/4] re-seed prov[{rot_active_idx}] with {SEED_DUSK:.0f} DUSK → rot_seeded (ta=2)")
        # [seed_pool_reserve] The seed is a fixed 1000 DUSK and reverts on-chain
        # when the pool holds less (unstakes keep draining it). Check first and
        # leave the retry to the state check / deposit-race seed split instead of
        # burning a reverted tx. A failed query sends the seed unchecked.
        try:
            from .pool import _query_pool_balance_dusk as _seed_pool_q
            _seed_pool = _seed_pool_q(strict=True)
        except Exception as _pe:
            _rlog_warn(f"[4/4] pool balance query failed ({_pe}) — sending the seed unchecked")
            _seed_pool = None
        if _seed_pool is not None and _seed_pool < SEED_DUSK:
            _rlog_warn(f"[4/4] pool {_seed_pool:.4f} < {SEED_DUSK:.0f} DUSK — re-seed skipped; "
                       f"state check retries from pool, the next deposit ≥ {SEED_DUSK:.0f} DUSK "
                       f"is split to seed prov[{rot_active_idx}]")
            _alert_rotation_failure(cur_epoch,
                                    f"[4/4] re-seed of prov[{rot_active_idx}] skipped — pool "
                                    f"{_seed_pool:,.0f} DUSK < {SEED_DUSK:.0f}",
                                    "pool drained below the seed amount (user unstakes are served from the pool)",
                                    "no new rot_seeded node — state check retries from pool; the next "
                                    f"deposit ≥ {SEED_DUSK:.0f} DUSK is split to seed it")
            _set_state(ROTATING); _bump_epoch(cur_epoch); return
        seed_evt = register_tx_confirm("stake_activate", rot_active_addr)
        seed_lux = round(SEED_DUSK * 1e9)
        r_seed   = _cmd(
            f"pool stake-activate --skip-confirmation "
            f"--amount {seed_lux} --provisioner {rot_active_addr} "
            f"--provisioner-wallet {WALLET_PATH} --provisioner-password '{_pw()}'")
        if not r_seed.get("ok"):
            _rlog_err(f"[4/4] re-seed FAILED (CLI): {r_seed.get('stderr','')[:300]}")
            _rlog_info("[4/4] state check will retry seeding from pool on next tick")
            _alert_rotation_failure(cur_epoch, f"[4/4] re-seed of prov[{rot_active_idx}] failed (CLI)",
                                    r_seed.get('stderr','')[:200] or "wallet CLI error",
                                    "no new rot_seeded node — state check retries; if it stays unseeded "
                                    "the pair degrades to A:2 next epoch")
            _set_state(ROTATING); _bump_epoch(cur_epoch); return
        _rlog_info(f"[4/4] re-seed tx sent — waiting for on-chain confirmation (120s)…")
        if not seed_evt.wait(timeout=120):
            _rlog_warn("[4/4] re-seed confirmation timeout — state check will verify")
        else:
            _seed_res = get_tx_confirm_result("stake_activate", rot_active_addr)
            if (_seed_res or {}).get("err"):
                _rlog_err(f"[4/4] re-seed FAILED on-chain: {str(_seed_res['err'])[:200]}")
                _rlog_info("[4/4] state check will retry seeding from pool on next tick")
                _alert_rotation_failure(cur_epoch, f"[4/4] re-seed of prov[{rot_active_idx}] reverted on-chain",
                                        str(_seed_res['err'])[:200],
                                        "no new rot_seeded node — state check retries; if it stays unseeded "
                                        "the pair degrades to A:2 next epoch")
                _set_state(ROTATING); _bump_epoch(cur_epoch); return
            _rlog_ok(f"[4/4] prov[{rot_active_idx}] re-seeded {SEED_DUSK:.0f} DUSK → ta=2 (confirmed)")

        # ── [redistribute] preseed hook (epoch N) ──────────────────────
        # After the normal rotation, if a redistribution is ARMED and this epoch
        # is clear of the fronting-target hazard, pre-seed the new master node
        # with 1k so it enters the maturation pipeline (ta=2 → ta=1 next epoch).
        try:
            from .redistribute import wants_preseed, perform_preseed
            if wants_preseed(cur_epoch):
                _rlog_step("redistribute: pre-seeding the landing node(s) after rotation")
                perform_preseed(cur_epoch)
        except Exception as _rd_err:
            _rlog_warn(f"redistribute preseed hook error: {_rd_err}")

        _rlog_ok(f"─── rotation epoch {cur_epoch} complete ✓ ───")
        _rlog_info(f"next state: prov[{rot_slave_idx}] → active next epoch | "
                   f"prov[{rot_active_idx}] → ta=1 in 2 epochs")
        _set_state(ROTATING)
        _bump_epoch(cur_epoch)
        return "complete"

    except Exception as e:
        _rlog_err(f"rotation sequence error: {e}")
        _alert_rotation_failure(cur_epoch, "rotation sequence crashed", str(e)[:200],
                                "rotation incomplete this epoch — check the rotation log and node states")
        _set_state(ROTATING)
        _bump_epoch(cur_epoch)
        return None


# [epoch_start_report] ─────────────────────────────────────────────────────────
def _wait_for_next_epoch(cur_epoch: int) -> bool:
    """Block until the epoch after cur_epoch has started AND the wallet reports
    it: in the first block of an epoch stake-info still shows the old one."""
    from .rues  import wait_for_block
    from .nodes import get_remote_height
    boundary  = cur_epoch * EPOCH_BLOCKS          # first block of cur_epoch + 1
    height    = get_remote_height() or 0
    # Rotation ended late, already past the boundary: nothing to compare with.
    old_epoch = _assess().get("epoch") if height < boundary else None
    if height < boundary + 2 and not wait_for_block(boundary + 2, timeout=1800):
        return False
    for _ in range(10):
        epoch = _assess().get("epoch")
        if epoch is not None and (old_epoch is None or epoch > old_epoch):
            return True
        time.sleep(10)
    return False


def _send_epoch_start_report(cur_epoch: int, outcome: str) -> None:
    """Send the node table as of the start of epoch cur_epoch + 1. Runs in the
    rotation's own thread, after the automation has resumed. Never raises."""
    summaries, pool, in_new_epoch = [], None, False
    try:
        from .assess import _invalidate_all_caches
        from .config import NODE_INDICES, MASTER_PAIR, EXTRA_MASTERS
        in_new_epoch = _wait_for_next_epoch(cur_epoch)
        if not in_new_epoch:
            _rlog_warn("rotation summary: epoch change not seen — reporting the current state")
        _invalidate_all_caches()
        st = _assess()
        # A failed stake-info reads as "all inactive": leave the table out then.
        if st.get("epoch") is not None:
            nodes, master_idx, rot = st.get("by_idx", {}), _master_idx(), _rot_indices()
            for i in NODE_INDICES:
                n     = nodes.get(i, {})
                stake = n.get("stake_dusk", 0.0)
                ta    = n.get("ta")
                if i == master_idx:      role = "master"
                elif i in MASTER_PAIR:   role = "standby"
                elif i in EXTRA_MASTERS: role = "static"
                elif i in rot:           role = "rotation"
                else:                    role = "-"
                status = ("empty" if n.get("status") == "inactive" else
                          {0: "active", 1: "active in 1 epoch", 2: "active in 2 epochs"}.get(ta, "unknown"))
                summaries.append({"idx": i, "stake": stake, "role": role, "status": status})
            pool = _pool_dusk()
    except Exception as _err:
        _rlog_warn(f"rotation summary: could not read the node states: {_err}")
    try:
        from .telegram import alert_rotation_result
        rd_line = None
        try:
            from .redistribute import status_line
            rd_line = status_line()
        except Exception as _rd_err:
            _rlog_warn(f"rotation summary: redistribute status unavailable: {_rd_err}")
        alert_rotation_result(cur_epoch, outcome, [], summaries, pool,
                              state_epoch=cur_epoch + 1 if in_new_epoch else None,
                              redistribution=rd_line)
    except Exception as _err:
        _rlog_warn(f"rotation summary: telegram error: {_err}")


# ── Retry helpers ─────────────────────────────────────────────────────────────

def _retry_terminate(addr: str) -> None:
    _rlog_step(f"retrying pending terminate for {addr[:20]}…")
    r = _cmd(f"pool terminate --skip-confirmation --provisioner {addr}")
    if r.get("ok"):
        _rlog_ok("pending terminate OK — rewards freed")
        with _state_lock:
            _rotation_state["pending_terminate"] = None
        _save_state()
    else:
        _rlog_err(f"terminate still failing: {r.get('stderr','')[:80]}")


def _retry_deactivate(addr: str) -> None:
    _rlog_step(f"retrying pending deactivate for {addr[:20]}…")
    r = _cmd(f"pool stake-deactivate --skip-confirmation --provisioner {addr}")
    if r.get("ok"):
        _rlog_ok("pending deactivate OK")
        with _state_lock:
            _rotation_state["pending_deactivate"] = None
        _save_state()
    else:
        _rlog_err(f"deactivate still failing: {r.get('stderr','')[:80]}")

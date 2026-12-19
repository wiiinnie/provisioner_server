"""
config.py — Network constants, sozu-wallet config reader, dashboard config, SK storage.

All other modules import from here.  No imports from sibling modules.
"""
import json
import os
import re
import shutil
import threading
import logging
from datetime import datetime

# ── Logging ───────────────────────────────────────────────────────────────────
_log_lock = threading.Lock()

def _log(msg: str) -> None:
    ts = datetime.now().strftime("%H:%M:%S")
    with _log_lock:
        print(f"{ts}  {msg}", flush=True)

class _OptionsFilter(logging.Filter):
    def filter(self, record):
        return "OPTIONS" not in record.getMessage()

class _CompactFormatter(logging.Formatter):
    _DATE_PAT = re.compile(r' - - \[[\d/A-Za-z: ]+\]')
    def format(self, record):
        msg = super().format(record)
        return self._DATE_PAT.sub("", msg)

def configure_werkzeug_logger():
    wz = logging.getLogger("werkzeug")
    wz.handlers.clear()
    h = logging.StreamHandler()
    h.setFormatter(_CompactFormatter(fmt="%(asctime)s  %(message)s", datefmt="%H:%M:%S"))
    h.addFilter(_OptionsFilter())
    wz.addHandler(h)
    wz.propagate = False

# ── Network / wallet constants ─────────────────────────────────────────────────
WALLET_BIN      = "sozu-wallet"
WALLET_PATH     = os.path.expanduser("~/sozu_provisioner")
OPERATOR_WALLET = os.path.expanduser("~/sozu_operator")
NETWORK         = os.environ.get("SOZU_NETWORK", "testnet")   # override via SOZU_NETWORK env var
_NET            = f"-n {NETWORK}"
RUSK_VERSION    = "1.5"
# [six_nodes] NODE_INDICES is derived from the `node_count` config key once the
# dashboard config is loaded (see the bottom of this module). Default 4; a
# change needs a process restart because every module imports the list once.
NODE_INDICES    = [0, 1, 2, 3]
MIN_NODE_COUNT  = 4
MAX_NODE_COUNT  = 8

# ── Architecture invariant: provisioner role split ───────────────────────
# prov[0] and prov[1] are the master pair (redistribute-managed only).
# prov[2] and prov[3] are the rotation pair (rotation-managed only).
# These sets are disjoint and constant. Redistribute owns MASTER_PAIR,
# rotation and deposit-race code owns ROTATION_PAIR. Mixing them produces
# the kind of standby-leakage bug fixed in this branch.
# [six_nodes] Every index beyond the two pairs (4, 5, …) is a STATIC master:
# it holds a share of the master stake, is never rotated, and is only ever
# (re)filled as a redistribute landing node. Unstakes front the operator's
# provisioners in ascending index order, so these sit behind the master pair
# and the rotation pair and are never nibbled while prov[0] holds stake.
MASTER_PAIR     = (0, 1)
ROTATION_PAIR   = (2, 3)
EXTRA_MASTERS   = []      # filled from NODE_INDICES after config load
PORT            = 7373


def _default_ws_port(idx: int) -> int:
    """Local rusk websocket port of instance idx+1. The fleet convention is
    8080 for the first instance, then 8282 / 8383 / 8484 / 8585 / 8686."""
    return 8080 if idx == 0 else (81 + idx) * 101


def _default_log_path(idx: int) -> str:
    return f"/var/log/rusk-{idx + 1}.log"


def profile_idx(node_idx: int) -> int:
    """[six_nodes] sozu-wallet profile index behind a node index. Defaults to
    the node index; config key node_N_profile_idx overrides it (burned
    profiles can leave gaps: node 4 → profile 6, node 5 → profile 7)."""
    v = cfg(f"node_{node_idx}_profile_idx")
    try:
        return int(v) if v is not None and str(v) != "" else int(node_idx)
    except Exception:
        return int(node_idx)

# ── sozu-wallet config.toml reader ────────────────────────────────────────────
_SOZU_WALLET_CONFIG_TOML = os.path.expanduser("~/.config/sozu-wallet/config.toml")

_NETWORK_DEFAULTS = {
    "testnet": {
        "state":     "https://testnet.nodes.dusk.network",
        "pool":      "72883945ac1aa032a88543aacc9e358d1dfef07717094c05296ce675f23078f2",
        "hub":       "bae85f8c24730a5a19fbe3d3bd58248ac8c302b62fe414a8c640d8c0ed286b9e",
        "relayer":   "51ced4fad52fc590def2736969c9e3e30013275a996c53714b81d8a08774aa37",
        "substrate": "0077ecbf88aa20d6d0a6afa20bd26300a2b562fdbac368bf1e3c1325e8555941",
    },
    "mainnet": {
        "state":     "https://nodes.dusk.network",
        "pool":      "6fdfdc713a18fc6ca2ad20eb2b4a3305a935ef47d6a872d9a4df8bc9fd9d169e",
        "hub":       "b32c917e76abc6fcf2edbee0fa70231d8e19c405b18421794a11badfc66d2f26",
        "relayer":   "1cc415d05b1cfbf2583bf2e8a0e39b2c768d263ef92d6a21a4787f76c6afa924",
        "substrate": "bc6f50f7404d098cdd1117b15dddab6f6f3dad01c5ce3c5ce9b68a8b60bc4c1d",
    },
    "devnet": {
        "state":     "https://devnet.nodes.dusk.network",
        "pool":      "", "hub":  "", "relayer":  "", "substrate": "",
    },
    "local": {
        "state":     "http://127.0.0.1:8080",
        "pool":      "", "hub":  "", "relayer":  "", "substrate": "",
    },
}

def _read_sozu_wallet_config(network: str = NETWORK) -> dict:
    defaults = dict(_NETWORK_DEFAULTS.get(network, _NETWORK_DEFAULTS["testnet"]))
    try:
        with open(_SOZU_WALLET_CONFIG_TOML) as f:
            content = f.read()
        section_re = re.compile(r'^\[network\.([^\]]+)\]', re.MULTILINE)
        kv_re      = re.compile(r'^(\w+)\s*=\s*"([^"]*)"', re.MULTILINE)
        sections = {}
        for m in section_re.finditer(content):
            sec_name  = m.group(1)
            sec_start = m.end()
            next_sec  = section_re.search(content, sec_start)
            sec_end   = next_sec.start() if next_sec else len(content)
            body      = content[sec_start:sec_end]
            sections[sec_name] = {k: v for k, v in kv_re.findall(body)}
        net_section       = sections.get(network, {})
        contracts_section = sections.get(f"{network}.contracts", {})
        if net_section.get("state"):
            defaults["state"] = net_section["state"]
        for key in ("pool", "hub", "relayer", "substrate"):
            if contracts_section.get(key):
                defaults[key] = contracts_section[key]
        _log(f"[config] loaded sozu-wallet config for network={network}: "
             f"state={defaults['state']} pool={defaults['pool'][:12]}…")
    except FileNotFoundError:
        _log(f"[config] {_SOZU_WALLET_CONFIG_TOML} not found — using built-in defaults")
    except Exception as e:
        _log(f"[config] failed to parse sozu-wallet config: {e} — using built-in defaults")
    return defaults

_SOZU_NET_CFG   = _read_sozu_wallet_config(NETWORK)
_NODE_STATE_URL = _SOZU_NET_CFG["state"]
GRAPHQL_URL     = f"{_NODE_STATE_URL}/on/graphql/query"
CONTRACT_ID     = _SOZU_NET_CFG["pool"]

# [slash_events] Dusk genesis stake contract — provisioner records (stake,
# eligibility, faults) live here; slash/hard_slash events are emitted here,
# NOT by the pool contract. Same id on testnet and mainnet.
# dusk-core: STAKE_CONTRACT = reserved(0x2) — first byte 0x02, rest zeros.
# Overridable via dashboard config key "stake_contract_id".
STAKE_CONTRACT_ID = "0200000000000000000000000000000000000000000000000000000000000000"

# ── Dashboard config ───────────────────────────────────────────────────────────
_CONFIG_PATH       = os.path.expanduser("~/.sozu_dashboard_config.json")
_ROTATION_LOG_PATH = os.path.expanduser("~/.sozu_rotation.log")
_ROTATION_STATE_PATH = os.path.expanduser("~/.sozu_rotation_enabled")

_CONFIG_DEFAULTS = {
    "node_state_url":          "",   # override _NODE_STATE_URL when set; restart required
    "network_id":              2,
    "contract_address":        CONTRACT_ID,
    "stake_contract_id":       STAKE_CONTRACT_ID,  # [slash_events]
    # [log24h] how long RUES keeps event/raw frames in memory. Airdrops land
    # about once a day, so the default has to span more than one.
    "rues_log_retention_hours": 24,
    "operator_address":        "",
    # [six_nodes] number of provisioner instances (4..8). prov_N_address,
    # node_N_log and node_N_ws_port defaults are generated per index in
    # _load_config(); restart required after a change.
    "node_count":              4,
    "prov_0_address":          "",
    "prov_1_address":          "",
    "prov_2_address":          "",
    "prov_3_address":          "",
    "node_0_log":              "/var/log/rusk-1.log",
    "node_1_log":              "/var/log/rusk-2.log",
    "node_2_log":              "/var/log/rusk-3.log",
    "node_3_log":              "/var/log/rusk-4.log",
    "node_0_ws_port":          8080,
    "node_1_ws_port":          8282,
    "node_2_ws_port":          8383,
    "node_3_ws_port":          8484,
    "rotation_window":         41,
    "snatch_window":           11,
    "backfill_blocks":         200,
    "master_idx":              -1,
    "locked_max_pct":              2.0,  # max combined locked stake as % of active_maximum (auto-synced from chain once per epoch)
    "telegram_bot_token":      "",
    "telegram_chat_id":        "",
    # [notification_rework] per-alert enable/disable toggles
    "notification_settings": {
        "rotation_success":    True,   # one summary per clean rotation
        "rotation_failed":     True,   # failed / skipped / missed / with problems
        "automation_stalled":  True,   # no blocks received for 5 minutes
        "provisioner_slashed": True,
    },
    "min_deposit_dusk":        100.0,
    "snatch_min_deposit_dusk": 100.0,
    "deposit_race_paused":     False,    # [deposit_race_pause]
    "gas_limit":               2000000,
    "gas_price":               1,
    "sweeper_enabled":         False,
    "sweeper_delay_blocks":    50,
    "deposit_pause_pre_rotation_blocks": 0,      # [deposit_pre_rotation_pause] 0 = off
    "redistribute_preseed_on_a2":        False,  # [redistribute_preseed_a2]
}

_cfg: dict       = {}
_cfg_mtime: float = 0.0
_cfg_lock = threading.RLock()  # [atomic_config] one load or save at a time

def _load_config() -> dict:
    with _cfg_lock:
        return _load_config_locked()


def _load_config_locked() -> dict:
    global _cfg, _cfg_mtime
    stored = {}
    if os.path.exists(_CONFIG_PATH):
        try:
            mtime = os.path.getmtime(_CONFIG_PATH)
            with open(_CONFIG_PATH) as f:
                stored = json.load(f)
            if not isinstance(stored, dict):
                raise ValueError("not a JSON object")
            _cfg_mtime = mtime
        except Exception as e:
            # [atomic_config] Never swap a working config for the defaults: the
            # next save would write them to disk (testnet 2026-12-18 lost its
            # operator address and nodes 4/5 that way).
            if _cfg:
                return _cfg
            _log(f"[config] ERROR: {_CONFIG_PATH} unreadable ({e}) — running on defaults")
            stored = {}
    merged = {**_CONFIG_DEFAULTS, **stored}
    # Fixup stale defaults from old versions
    if merged.get("backfill_blocks", 200) == 50:   merged["backfill_blocks"] = 200
    if merged.get("rotation_window") == 100:        merged["rotation_window"] = 41
    if merged.get("snatch_window")   == 50:         merged["snatch_window"]   = 11
    # [six_nodes] per-node keys for every configured index. The dashboard
    # derives its node list from the prov_N_address keys present here, so
    # only indices < node_count get keys.
    for i in range(_node_count_of(merged)):
        merged.setdefault(f"prov_{i}_address", "")
        merged.setdefault(f"node_{i}_log",     _default_log_path(i))
        merged.setdefault(f"node_{i}_ws_port", _default_ws_port(i))
        merged.setdefault(f"node_{i}_profile_idx", i)
    _cfg = merged
    return _cfg


def _node_count_of(conf: dict) -> int:
    try:
        n = int(conf.get("node_count") or MIN_NODE_COUNT)
    except Exception:
        n = MIN_NODE_COUNT
    return max(MIN_NODE_COUNT, min(MAX_NODE_COUNT, n))

def _save_config(data: dict) -> None:
    """[atomic_config] Write a temp file and rename it into place, so neither a
    concurrent read nor a full disk can leave an empty or partial config."""
    global _cfg, _cfg_mtime
    with _cfg_lock:
        new = {**_CONFIG_DEFAULTS, **data}
        tmp = f"{_CONFIG_PATH}.tmp"
        with open(tmp, "w") as f:
            json.dump(new, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        if os.path.exists(_CONFIG_PATH):
            shutil.copymode(_CONFIG_PATH, tmp)
        os.replace(tmp, _CONFIG_PATH)
        _cfg = new
        _cfg_mtime = os.path.getmtime(_CONFIG_PATH)

def cfg(key: str):
    global _cfg_mtime
    if not _cfg:
        _load_config()
        return _cfg.get(key, _CONFIG_DEFAULTS.get(key))
    try:
        mtime = os.path.getmtime(_CONFIG_PATH) if os.path.exists(_CONFIG_PATH) else 0.0
        if mtime > _cfg_mtime:
            _load_config()
    except Exception:
        pass
    return _cfg.get(key, _CONFIG_DEFAULTS.get(key))

_load_config()

# [six_nodes] Resolve the node list from config, in place so every importer
# sees the same list object. Restart required after node_count changes.
NODE_INDICES[:] = list(range(_node_count_of(_cfg)))
EXTRA_MASTERS[:] = [i for i in NODE_INDICES if i not in MASTER_PAIR and i not in ROTATION_PAIR]
if EXTRA_MASTERS:
    _log(f"[config] node_count={len(NODE_INDICES)} — static masters: {EXTRA_MASTERS}")


# ── Apply node_state_url override from dashboard config ──────────────────────
# If the user has set a custom Node State URL via the config modal, override
# the network default. Modules that import _NODE_STATE_URL pick up the new
# value at next process restart (which is what we tell the user in the UI).
_user_state_url = (_cfg.get("node_state_url") or "").strip()
if _user_state_url:
    _NODE_STATE_URL = _user_state_url.rstrip("/")
    GRAPHQL_URL     = f"{_NODE_STATE_URL}/on/graphql/query"
    _log(f"[config] node_state_url override active: {_NODE_STATE_URL}")
def CONTRACT_ADDRESS(): return cfg("contract_address") or CONTRACT_ID
def STAKE_CONTRACT_ADDRESS(): return (cfg("stake_contract_id") or "").strip() or STAKE_CONTRACT_ID  # [slash_events]
def OPERATOR_ADDRESS(): return cfg("operator_address")
def NETWORK_ID():       return cfg("network_id") or 2
def GAS_LIMIT():        return int(cfg("gas_limit") or 2000000)
def GAS_PRICE():        return int(cfg("gas_price") or 1)

# ── Rotation phase persistence ─────────────────────────────────────────────────
_ROTATION_PHASE_PATH = os.path.expanduser("~/.sozu_rotation_phase")

def _load_rotation_phase() -> str:
    try:
        with open(_ROTATION_PHASE_PATH) as f:
            return json.load(f) or "bootstrap_waiting"
    except Exception:
        return "bootstrap_waiting"

def _save_rotation_phase(phase: str) -> None:
    try:
        with open(_ROTATION_PHASE_PATH, "w") as f:
            json.dump(phase, f)
    except Exception as e:
        _log(f"WARNING: could not persist rotation phase: {e}")

def _load_rotation_enabled() -> bool:
    try:
        with open(_ROTATION_STATE_PATH) as f:
            return json.load(f) is True
    except Exception:
        return False

def _save_rotation_enabled(enabled: bool) -> None:
    try:
        with open(_ROTATION_STATE_PATH, "w") as f:
            json.dump(enabled, f)
    except Exception as e:
        _log(f"[rotation] WARNING: could not persist enabled state: {e}")

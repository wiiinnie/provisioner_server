"""
rues.py — RUES WebSocket event stream.

Protocol:
  1. Connect to wss://<node>/on  -> receive session ID string
  2. Subscribe: HTTP GET /on/<path>  with Rusk-Session-Id header
  3. Binary frame: [u32 LE header_len][JSON header][raw payload]
     Header contains Content-Location identifying the topic.
"""
import json
import struct
import threading
import time
from collections import deque
from datetime import datetime

from .config import _log, RUSK_VERSION

_ws_url:      str  = ""
_session_id:  str  = ""
_connected:   bool = False
_running:     bool = False
_sub_results: dict = {}
_sub_lock          = threading.Lock()
_state_lock        = threading.Lock()

# [log24h] Retention. Airdrops land roughly once a day, so the log has to span
# more than a day to prove one was seen — 1000 entries was about 3 hours of
# block_accepted alone (~8,640/day at 10s blocks).
#
# Two independent limits, because either can bite first:
#   - age    — drop anything older than rues_log_retention_hours (default 24)
#   - count  — hard ceiling so a tx storm cannot exhaust RAM on the VPS
# The deques are bounded by the count cap; _prune_logs enforces the age cap.
#
# These are held in memory only: a dashboard restart empties them.
_EVENT_LOG_MAX = 20000
_RAW_LOG_MAX   = 6000

_event_log: deque = deque(maxlen=_EVENT_LOG_MAX)
_log_lock          = threading.Lock()

# Raw frame log — stores every WS message regardless of parse success
_raw_log: deque = deque(maxlen=_RAW_LOG_MAX)
_raw_log_lock     = threading.Lock()

_last_prune: float = 0.0


def _retention_secs() -> int:
    from .config import cfg
    try:
        hours = float(cfg("rues_log_retention_hours") or 24)
    except (TypeError, ValueError):
        hours = 24.0
    return int(max(1.0, hours) * 3600)


def _prune_logs(force: bool = False) -> None:
    """Drop entries past the age cap. Throttled to once a minute — the count cap
    on the deques already bounds memory, so this only needs to run occasionally.

    Entries are appendleft'd, so the oldest sit at the right end and pruning is
    a pop() from the right until the tail is inside the window.
    """
    global _last_prune
    now = time.time()
    if not force and now - _last_prune < 60:
        return
    _last_prune = now
    cutoff = now - _retention_secs()
    for log, lock in ((_event_log, _log_lock), (_raw_log, _raw_log_lock)):
        with lock:
            while log and log[-1].get("ts_epoch", now) < cutoff:
                log.pop()

# ── Tx confirmation registry ──────────────────────────────────────────────────
# rotation.py registers an Event keyed by (fn_name, prov_addr).
# prov_addr="" means match any address (wildcard fallback).
# Format: {(fn_name, prov_addr): {"event": threading.Event, "result": dict|None}}
_tx_confirm: dict       = {}
_tx_confirm_lock        = threading.Lock()


def register_tx_confirm(fn_name: str, prov_addr: str = "") -> threading.Event:
    """Register interest in the next tx/executed for (fn_name, prov_addr). Returns Event to wait on."""
    evt = threading.Event()
    key = (fn_name, prov_addr)
    with _tx_confirm_lock:
        _tx_confirm[key] = {"event": evt, "result": None}
    return evt


def get_tx_confirm_result(fn_name: str, prov_addr: str = "") -> dict | None:
    """After Event fires, retrieve the tx/executed decoded payload."""
    key = (fn_name, prov_addr)
    with _tx_confirm_lock:
        entry = _tx_confirm.pop(key, None)
        return entry["result"] if entry else None


def _signal_tx_confirms(fn_name: str, decoded: dict, prov_addr: str = "") -> None:
    """Called from _append_log when tx/executed arrives — signals exact (fn_name, prov_addr) match."""
    with _tx_confirm_lock:
        # Try exact match first, then fall back to wildcard (prov_addr="")
        for key in [(fn_name, prov_addr), (fn_name, "")]:
            entry = _tx_confirm.get(key)
            if entry and not entry["event"].is_set():
                entry["result"] = decoded
                entry["event"].set()
                break


# ── Block-reached registry ────────────────────────────────────────────────────
# Used by multi-tx sequences (redistribute consolidate) to wait N blocks between sequential txs (e.g. liquidate →
# terminate needs a 2-block gap). Callers register an Event keyed on target block;
# _signal_block_reached fires any events whose target is <= incoming block.

# Latest block height observed via block_accepted — used as fallback when
# contract events arrive without their own block context (RUES dispatcher
# only attaches height for block_accepted topic).
_last_known_height: int = 0
_last_block_ts: float   = 0.0   # [stall_alert] wall clock of the last block_accepted
_block_waiters:      dict = {}           # {target_block: threading.Event}
_block_waiters_lock       = threading.Lock()


def wait_for_block(target_block: int, timeout: int = 120) -> bool:
    """Block until block_accepted height >= target_block. Returns True if reached
    in time, False on timeout. Used for enforcing inter-tx block gaps."""
    evt = threading.Event()
    with _block_waiters_lock:
        _block_waiters.setdefault(target_block, []).append(evt)
    return evt.wait(timeout=timeout)


def _signal_block_reached(block_height: int) -> None:
    """Called from the block_accepted handler. Fires any registered Events
    whose target block is <= the new block height."""
    with _block_waiters_lock:
        to_fire = [(t, evts) for t, evts in _block_waiters.items() if t <= block_height]
        for target, evts in to_fire:
            for e in evts:
                e.set()
            del _block_waiters[target]


# All subscribable topics: key -> URL path template (CONTRACT_ID substituted at runtime)
# Paths match Dusk RUES API exactly as documented.
TOPIC_PATHS = {
    "block_accepted":   "/on/blocks/accepted",
    "activate":         "/on/contracts:{cid}/activate",
    "deactivate":       "/on/contracts:{cid}/deactivate",
    "deposit":          "/on/contracts:{cid}/deposit",
    "donate":           "/on/contracts:{cid}/donate",
    "liquidate":        "/on/contracts:{cid}/liquidate",
    "reward":           "/on/contracts:{cid}/reward",
    "unstake":          "/on/contracts:{cid}/unstake",
    "capacity_update":  "/on/contracts:{cid}/update_operator_max_capacity",
    # [slash_events] genesis stake contract topics (provisioner slashing)
    "slash":            "/on/contracts:{stake_cid}/slash",
    "hard_slash":       "/on/contracts:{stake_cid}/hard_slash",
    "tx/included":      "/on/transactions/included",
    "tx/executed":      "/on/transactions/executed",
}

# No virtual filters needed — reward events are filtered by operation in the UI if desired

DEFAULT_SUBSCRIBE = list(TOPIC_PATHS.keys())


def _path(key: str) -> str:
    from .config import CONTRACT_ID, STAKE_CONTRACT_ADDRESS
    return (TOPIC_PATHS[key]
            .replace("{stake_cid}", STAKE_CONTRACT_ADDRESS())
            .replace("{cid}", CONTRACT_ID))


# Reverse map: URL path suffix -> display key
# e.g. "stake_activate" -> "activate"
_LOCATION_TO_KEY = {
    _path_val.split("/")[-1].replace("{cid}", ""): key
    for key, _path_val in TOPIC_PATHS.items()
    if not _path_val.startswith("/on/blocks") and not _path_val.startswith("/on/transactions")
}
# Add tx and block mappings explicitly
_LOCATION_TO_KEY.update({
    "accepted": "block_accepted",
    "included": "tx/included",
    "executed": "tx/executed",
    "update_operator_max_capacity": "capacity_update",
})


def _topic_from_location(location: str) -> str:
    """Derive display key from Content-Location."""
    loc = location.rstrip("/")
    segment = loc.split("/")[-1]
    # Strip contract entity prefix if present (e.g. "contracts:HASH" -> use segment after)
    return _LOCATION_TO_KEY.get(segment, segment)


def _parse_frame(raw: bytes):
    """Parse RUES binary frame.

    Two formats observed in the wild:
    A) [u32 LE header_len][JSON header bytes][payload bytes]  — documented format
    B) [some binary prefix][JSON header starting with {][payload bytes]  — some nodes

    Try A first, fall back to B (scan for first '{').
    """
    # Try format A: u32 LE header length
    if len(raw) >= 4:
        header_len = struct.unpack_from("<I", raw, 0)[0]
        if 0 < header_len < len(raw) - 4:
            try:
                header = json.loads(raw[4:4 + header_len])
                if isinstance(header, dict) and "Content-Location" in header:
                    return header, raw[4 + header_len:]
            except Exception:
                pass

    # Fall back to format B: scan for JSON header starting with '{'
    brace_idx = raw.find(b'{')
    if brace_idx == -1:
        return None
    json_bytes = raw[brace_idx:]
    depth = 0
    for i, b in enumerate(json_bytes):
        if b == ord('{'): depth += 1
        elif b == ord('}'): depth -= 1
        if depth == 0:
            try:
                header = json.loads(json_bytes[:i + 1])
                if isinstance(header, dict) and "Content-Location" in header:
                    return header, json_bytes[i + 1:]
            except Exception:
                pass
            break
    return None


def _http(sid: str, path: str, method: str = "GET") -> bool:
    import urllib.request as _ur, urllib.error as _ue
    from .config import _NODE_STATE_URL
    url = _NODE_STATE_URL.rstrip("/") + path
    try:
        req = _ur.Request(url, method=method,
                          headers={"Rusk-Session-Id": sid,
                                   "rusk-version": RUSK_VERSION})
        with _ur.urlopen(req, timeout=10) as r:
            r.read()
        return True
    except _ue.HTTPError as e:
        if e.code == 424:
            return True
        _log(f"[rues] HTTP {method} {path} => {e.code}")
        return False
    except Exception as e:
        _log(f"[rues] HTTP {method} {path} error: {e}")
        return False


def _decode_fn_args_inplace(parsed: dict) -> None:
    """Walk a decoded tx dict, find fn_args fields and decode them via the driver endpoint.
    Modifies parsed in-place, adding a '_fn_args_decoded' key alongside fn_args.
    Handles both tx/included (call at top level) and tx/executed (call under 'inner').

    Decoding is routed to the driver of the contract the tx actually targets.
    Txs against contracts we have no driver for (e.g. every mainnet staker's
    stake/unstake/withdraw on the genesis stake contract) are skipped —
    asking the pool driver for those made rusk log a 500 per tx.
    """
    import base64 as _b64, subprocess as _sp
    from .config import _NODE_STATE_URL, CONTRACT_ID, _SOZU_NET_CFG

    # Find the call dict — either top-level or under 'inner'
    call = parsed.get("call") or (parsed.get("inner") or {}).get("call")
    if not call:
        return

    fn_name = call.get("fn_name", "")
    fn_args = call.get("fn_args", "")
    if not fn_name or not fn_args:
        return

    # Route to the target contract's driver; skip contracts without one.
    target = str(call.get("contract") or call.get("contract_id") or "").lower()
    if target.startswith("0x"):
        target = target[2:]
    known = {str(_SOZU_NET_CFG.get(k) or "").lower()
             for k in ("pool", "hub", "relayer", "substrate")} - {""}
    if not target:
        target = CONTRACT_ID  # old payload shape without a contract field
    elif target not in known:
        return

    try:
        raw_bytes = _b64.b64decode(fn_args)
        hex_val   = "0x" + raw_bytes.hex()
        url = f"{_NODE_STATE_URL}/on/driver:{target}/decode_input_fn:{fn_name}"
        r = _sp.run(
            ["curl", "-s", "-X", "POST", url,
             "-H", f"rusk-version: {RUSK_VERSION}",
             "-H", "Content-Type: text/plain",
             "-d", hex_val],
            capture_output=True, text=True, timeout=8)
        result = r.stdout.strip()
        if result and not result.startswith("<") and len(result) > 2:
            try:
                call["_fn_args_decoded"] = json.loads(result)
            except Exception:
                call["_fn_args_decoded"] = result[:500]
    except Exception as e:
        _log(f"[rues] fn_args decode {fn_name}: {e}")


def _decode_payload(location: str, payload: bytes) -> dict:
    loc = location.strip()
    is_block = "blocks" in loc  # handles blocks:HASH/accepted and /on/blocks/...
    is_tx    = "transactions" in loc  # handles transactions:HASH/executed and /on/transactions/...

    if is_block or is_tx:
        # Try JSON first (local nodes send JSON, testnet sends binary/protobuf)
        text = payload.decode("utf-8", errors="replace").strip()
        if text.startswith("{") or text.startswith("["):
            try:
                parsed = json.loads(text)
                # Decode fn_args in place if present (base64 -> hex -> driver decode)
                _decode_fn_args_inplace(parsed)
                return parsed
            except Exception:
                pass

        # Binary payload — try driver decode endpoint
        # Use decode_raw_transaction for tx events, decode_block for blocks
        topic_name = loc.rstrip("/").split("/")[-1]  # "accepted", "executed", "included"
        try:
            import subprocess as _sp
            from .config import _NODE_STATE_URL, CONTRACT_ID
            hex_val = "0x" + payload.hex()
            # Try the generic driver decode
            driver_topic = "decode_raw_transaction" if is_tx else "decode_block"
            url = f"{_NODE_STATE_URL}/on/driver:{CONTRACT_ID}/decode_event:{driver_topic}"
            r = _sp.run(
                ["curl", "-s", "-X", "POST", url,
                 "-H", f"rusk-version: {RUSK_VERSION}",
                 "-d", hex_val],
                capture_output=True, text=True, timeout=8)
            result = r.stdout.strip()
            _log(f"[rues] driver decode {driver_topic}: {result[:80]}")
            if result and not result.startswith("<") and not result.startswith("error"):
                try:
                    return json.loads(result)
                except Exception:
                    return {"_decoded_text": result[:500]}
        except Exception as e:
            _log(f"[rues] driver decode error: {e}")

        # Fall back: return hex preview so UI can show something
        return {
            "_raw_bytes": len(payload),
            "_hex_preview": payload[:32].hex(),
        }

    # contracts:HASH/stake_activate  or  /on/contracts:HASH/...
    if "contracts:" in loc:
        topic_name = loc.rstrip("/").split("/")[-1]
        try:
            import subprocess as _sp
            from .config import _NODE_STATE_URL, CONTRACT_ID
            # [slash_events] decode against the contract that emitted the event
            # (slash/hard_slash come from the genesis stake contract, not the pool)
            emitter = CONTRACT_ID
            for seg in loc.split("/"):
                if seg.startswith("contracts:"):
                    emitter = seg.split(":", 1)[1]
                    break
            hex_val = "0x" + payload.hex()
            url     = f"{_NODE_STATE_URL}/on/driver:{emitter}/decode_event:{topic_name}"
            r = _sp.run(
                ["curl", "-s", "-X", "POST", url,
                 "-H", f"rusk-version: {RUSK_VERSION}",
                 "-d", hex_val],
                capture_output=True, text=True, timeout=8)
            result = r.stdout.strip()
            if result and not result.startswith("<"):
                return json.loads(result)
        except Exception as e:
            _log(f"[rues] decode_event {topic_name}: {e}")
        return {"_raw_bytes": len(payload), "_hex": payload[:16].hex()}

    return {"_raw_bytes": len(payload)}


def _append_log(topic: str, header: dict, decoded: dict, payload: bytes) -> None:
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    global _last_known_height, _last_block_ts
    height = None
    if topic == "block_accepted":
        h = decoded.get("header") or {}
        height = (int(h.get("height", 0) or 0)
                  or int(decoded.get("height", 0) or 0))
        # Content-Location: blocks:HASH/accepted — no height there
        # Try Rusk-Origin header if set
        if not height:
            origin = header.get("Rusk-Origin", "")
            import re as _re
            m = _re.search(r":(\d+)/", header.get("Content-Location", ""))
            if m:
                height = int(m.group(1))
        if height:
            _last_known_height = height
            _last_block_ts = time.time()
            _log(f"[rues] block height={height}")
    entry = {
        "ts":          ts,
        "ts_epoch":    time.time(),   # [log24h] wall clock — "ts" has no date
        "topic":       topic,
        "height":      height,
        "decoded":     decoded,
        "payload_len": len(payload),
    }
    with _log_lock:
        _event_log.appendleft(entry)
    _prune_logs()
    if height:
        try:
            from .nodes import _on_remote_block
            _on_remote_block(height)
        except Exception:
            pass
    # Fire event action engine
    try:
        from .events import on_event
        # For contract events (activate, deposit, reward, etc.) RUES doesn't
        # attach a height. Use the most recent block_accepted height as fallback
        # — accurate within ~one block since contract events fire in the same
        # block as the originating tx.
        _eff_height = height if height else _last_known_height
        on_event(topic, decoded, _eff_height)
    except Exception as _ev_err:
        _log(f"[events] on_event({topic}) error: {_ev_err}")

    # Signal any rotation waiting for tx confirmation
    if topic == "tx/executed" and isinstance(decoded, dict):
        try:
            inner    = decoded.get("inner") or decoded
            call     = inner.get("call") or {}
            fn_name  = call.get("fn_name", "")
            err      = decoded.get("err")
            # Extract provisioner address for precise matching.
            # Three shapes observed:
            #   - dict with 'provisioner' key        (e.g. stake_activate → fn_dec.provisioner)
            #   - dict with 'keys.account' path      (alternate stake shape)
            #   - dict with 'provisioners' list      (batch shape)
            #   - bare string (BLS address)          (liquidate, terminate — the address IS the args)
            fn_dec   = call.get("_fn_args_decoded") or {}
            if isinstance(fn_dec, str):
                # liquidate/terminate: _fn_args_decoded is the bare provisioner address
                prov_addr = fn_dec
            else:
                prov_addr = (fn_dec.get("provisioner") or
                             (fn_dec.get("keys") or {}).get("account") or
                             ((fn_dec.get("provisioners") or [None])[0]) or "")
            _log(f"[rues] tx/executed fn_name={fn_name!r} err={err!r} prov={prov_addr[:12] if prov_addr else '—'} "
                 f"waiting={[f'{k[0]}:{k[1][:8] if k[1] else "*"}' for k in _tx_confirm.keys()]}")
            # Signal regardless of err — caller checks result.get("err")
            if fn_name:
                _signal_tx_confirms(fn_name, decoded, prov_addr)
        except Exception as _sig_err:
            _log(f"[rues] tx/executed signal error: {_sig_err}")

    # Fire rotation engine on every confirmed block
    if topic == "block_accepted" and height:
        # Fire any block-waiter Events whose target has been reached
        try:
            _signal_block_reached(height)
        except Exception as _bw_err:
            _log(f"[rues] block_reached signal error: {_bw_err}")
        try:
            from .rotation import on_block
            on_block(height)
        except Exception as _rot_err:
            _log(f"[rotation] on_block error: {_rot_err}")

    # Feed sweeper delta tracker for deposit/reward/activate events
    try:
        from .rotation import sweep_on_event
        sweep_on_event(topic, decoded)
    except Exception:
        pass

    # tx/included: warm assess+capacity caches so they're hot when contract event fires
    if topic == "tx/included" and isinstance(decoded, dict):
        try:
            from .events import _warm_caches
            inner   = decoded.get("inner") or decoded
            call    = inner.get("call") or {}
            fn_name = call.get("fn_name", "")
            if fn_name in ("deposit", "stake", "recycle", "terminate"):
                import threading as _thr
                _thr.Thread(target=_warm_caches, daemon=True).start()
        except Exception:
            pass



def _rues_thread() -> None:
    global _session_id, _connected, _running, _ws_url
    try:
        import websocket as _ws
    except ImportError:
        _log("[rues] websocket-client not installed")
        return

    from .config import _NODE_STATE_URL
    ws_url = (_NODE_STATE_URL
              .replace("https://", "wss://")
              .replace("http://",  "ws://")
              .rstrip("/") + "/on")

    with _state_lock:
        _ws_url = ws_url

    backoff = 2
    _log(f"[rues] connecting to {ws_url}")

    while _running:
        ws = None
        try:
            ws = _ws.create_connection(ws_url, timeout=30)

            # First message = session ID
            raw_sid = ws.recv()
            sid = (raw_sid.decode() if isinstance(raw_sid, bytes) else raw_sid).strip().strip('"')
            with _state_lock:
                _session_id = sid
            _log(f"[rues] connected session={sid}")

            time.sleep(0.3)

            # Subscribe
            with _sub_lock:
                _sub_results.clear()
            for key in DEFAULT_SUBSCRIBE:
                path_str = _path(key)
                ok = _http(sid, path_str, "GET")
                with _sub_lock:
                    _sub_results[key] = "ok" if ok else "failed"
                _log(f"[rues] subscribe '{key}' {path_str} => {'OK' if ok else 'FAILED'}")

            _log("[rues] subscribed, listening for frames...")
            with _state_lock:
                _connected = True
            backoff     = 2
            frame_count = 0

            # Dedicated ping thread
            _ping_stop = threading.Event()
            def _ping_loop(wsc=ws, stop=_ping_stop):
                while not stop.wait(20):
                    try:
                        wsc.ping()
                    except Exception:
                        break
            threading.Thread(target=_ping_loop, daemon=True).start()

            while _running:
                ws.settimeout(30)
                try:
                    raw = ws.recv()
                except _ws.WebSocketTimeoutException:
                    _log(f"[rues] recv timeout ({frame_count} frames so far)")
                    continue
                except Exception as exc:
                    _log(f"[rues] recv error: {exc}")
                    break

                if not raw:
                    continue

                raw_bytes = raw if isinstance(raw, bytes) else raw.encode()
                frame_count += 1
                if frame_count <= 5:
                    _log(f"[rues] frame #{frame_count}: {len(raw_bytes)}B hex={raw_bytes[:16].hex()}")

                ts_raw = datetime.now().strftime("%H:%M:%S.%f")[:-3]
                raw_entry = {
                    "ts": ts_raw,
                    "ts_epoch": time.time(),   # [log24h]
                    "len": len(raw_bytes),
                    "hex": raw_bytes[:64].hex(),
                    "text": raw_bytes[:300].decode("utf-8", errors="replace"),
                    "parsed": False,
                    "payload_text": "",
                }
                with _raw_log_lock:
                    _raw_log.appendleft(raw_entry)

                result = _parse_frame(raw_bytes)
                if result is None:
                    continue

                header, payload = result
                raw_entry["parsed"]       = True
                raw_entry["location"]     = header.get("Content-Location", "")
                raw_entry["payload_text"] = payload.decode("utf-8", errors="replace")

                location = header.get("Content-Location", "")
                if not location:
                    continue

                topic   = _topic_from_location(location)
                decoded = _decode_payload(location, payload)
                # Update raw_entry payload_text with the fully decoded dict
                # (includes _fn_args_decoded if decode_input_fn succeeded)
                if isinstance(decoded, dict) and "_raw_bytes" not in decoded:
                    try:
                        raw_entry["payload_text"] = json.dumps(decoded, indent=2)
                    except Exception:
                        pass
                _append_log(topic, header, decoded, payload)

            _ping_stop.set()

        except Exception as exc:
            _log(f"[rues] error: {exc}")
        finally:
            try:
                if ws:
                    ws.close()
            except Exception:
                pass

        with _state_lock:
            _connected  = False
            _session_id = ""

        if _running:
            _log(f"[rues] reconnect in {backoff}s")
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)

# ── Stall alert ───────────────────────────────────────────────────────────────
STALL_ALERT_SECS = 5 * 60


def _diagnose_stall() -> str:
    """Ask the node itself whether it still advances."""
    import urllib.request as _ur
    from .config import GRAPHQL_URL
    try:
        req = _ur.Request(GRAPHQL_URL, data=b"{block(height:-1){header{height timestamp}}}",
                          headers={"rusk-version": RUSK_VERSION}, method="POST")
        with _ur.urlopen(req, timeout=8) as r:
            hdr = json.loads(r.read())["block"]["header"]
        age = time.time() - float(hdr["timestamp"])
    except Exception as e:
        return f"The node does not answer ({type(e).__name__})."
    if age > STALL_ALERT_SECS:
        return f"The node itself is stuck at block {hdr['height']} ({age / 3600:.1f} h old)."
    return f"The node is fine (block {hdr['height']}), only the event stream is silent: restart sozu-dashboard."


def _stall_monitor() -> None:
    """[stall_alert] One message when blocks stop arriving, one when they are back."""
    started, stalled_since = time.time(), None
    while _running:
        time.sleep(30)
        try:
            last = _last_block_ts or started
            if stalled_since is None and time.time() - last > STALL_ALERT_SECS:
                stalled_since = last
                diagnosis = _diagnose_stall()
                _log(f"[rues] STALLED: no block for {int(time.time() - last)}s. {diagnosis}")
                from .telegram import alert_stream_stalled
                alert_stream_stalled(int((time.time() - last) / 60), _last_known_height, diagnosis)
            elif stalled_since is not None and _last_block_ts > stalled_since:
                mins, stalled_since = int((_last_block_ts - stalled_since) / 60), None
                _log(f"[rues] blocks are arriving again after {mins} min")
                from .telegram import alert_stream_recovered
                alert_stream_recovered(mins, _last_known_height)
        except Exception as e:
            _log(f"[rues] stall monitor error: {e}")


def start() -> None:
    global _running
    if _running:
        return
    _running = True
    threading.Thread(target=_stall_monitor, daemon=True, name="rues-stall").start()
    threading.Thread(target=_rues_thread, daemon=True, name="rues").start()


def _entry_fn_name(entry: dict) -> str:
    """[log24h] fn_name of a tx entry, for server-side virtual-topic filtering."""
    dec = entry.get("decoded")
    if not isinstance(dec, dict):
        return ""
    inner = dec.get("inner") or dec
    if not isinstance(inner, dict):
        return ""
    return ((inner.get("call") or {}).get("fn_name")) or ""


def _entry_matches_topic(entry: dict, topic: str) -> bool:
    """Real topics match directly. Virtual keys mirror the dashboard's
    _virtualKey(): reward/<operation>, and sozu_airdrop by tx fn_name."""
    etopic = entry.get("topic", "")
    if etopic == topic:
        return True
    if topic.startswith("reward/"):
        dec = entry.get("decoded")
        op  = dec.get("operation") if isinstance(dec, dict) else None
        return etopic == "reward" and f"reward/{op}" == topic
    if topic == "sozu_airdrop":
        return etopic.startswith("tx/") and _entry_fn_name(entry) == "sozu_airdrop"
    return False


def get_status(limit: int = 400, topic: str = "", raw_limit: int | None = None) -> dict:
    """[log24h] The dashboard polls this every 3s, so it returns a SLICE by
    default — shipping the full 24h window on every poll would be tens of MB.
    Pass a large limit (and optionally a topic) to pull history on demand.
    """
    _prune_logs()
    with _state_lock:
        sid  = _session_id
        conn = _connected
        url  = _ws_url
    with _sub_lock:
        subs = dict(_sub_results)
    with _log_lock:
        log_all = list(_event_log)
    with _raw_log_lock:
        raw_all = list(_raw_log)

    if topic:
        log_all = [e for e in log_all if _entry_matches_topic(e, topic)]

    now = time.time()

    def _span(entries):
        """Age of the oldest retained entry, in hours."""
        if not entries:
            return 0.0
        oldest = entries[-1].get("ts_epoch") or now
        return round((now - oldest) / 3600.0, 2)

    if raw_limit is None:
        raw_limit = limit

    return {
        "connected":      conn,
        "session_id":     sid,
        "ws_url":         url,
        "subscriptions":  subs,
        "all_topics":     list(TOPIC_PATHS.keys()),
        "log":            log_all[:limit],
        "raw_log":        raw_all[:raw_limit],
        # [log24h] retention metadata — lets the UI show what is actually held
        "retention": {
            "hours_configured": _retention_secs() / 3600.0,
            "event_count":      len(log_all),
            "event_span_hours": _span(log_all),
            "event_max":        _EVENT_LOG_MAX,
            "raw_count":        len(raw_all),
            "raw_span_hours":   _span(raw_all),
            "raw_max":          _RAW_LOG_MAX,
            "truncated":        len(log_all) > limit or len(raw_all) > raw_limit,
        },
    }


def subscribe_topic(key: str, action: str = "subscribe") -> dict:
    with _state_lock:
        sid = _session_id
    if not sid:
        return {"ok": False, "error": "no active session"}
    if key not in TOPIC_PATHS:
        return {"ok": False, "error": f"unknown topic: {key}"}
    method = "DELETE" if action == "unsubscribe" else "GET"
    ok     = _http(sid, _path(key), method)
    with _sub_lock:
        _sub_results[key] = ("ok" if ok else "failed") if action == "subscribe" else "unsubscribed"
    return {"ok": ok, "topic": key, "action": action}

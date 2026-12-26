# lib/telegram.py — TG alert helpers
#
# [epoch_summary] One rotation message per epoch, sent at the start of the next
# epoch with the node table ([epoch_start_report]). Only a rotation with problems
# sends two: the problems right away, the table at the epoch start.
# Everything else is event-driven and rare: redistribution results, slashes,
# a stalled block stream, a changed slash cap.
import html
import threading
import requests

from .config import _log, cfg


def _is_enabled(alert_key: str) -> bool:
    """config["notification_settings"][alert_key], default True.
    Untagged alerts (alert_info) always send."""
    if not alert_key:
        return True
    return (cfg("notification_settings") or {}).get(alert_key, True)


def send(message: str, alert_key: str = "", parse_mode: str = "HTML") -> bool:
    token = cfg("telegram_bot_token") or ""
    chat  = cfg("telegram_chat_id")   or ""
    if not token or not chat:
        return False
    if not _is_enabled(alert_key):
        return False
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data={
                "chat_id":    chat,
                "text":       message,
                "parse_mode": parse_mode,
                "disable_web_page_preview": True,
            },
            timeout=8,
        )
        if r.status_code != 200:
            _log(f"[telegram] send failed: {r.status_code} {r.text[:120]}")
            return False
        return True
    except Exception as e:
        # requests puts the full URL into its errors; keep the token out of the log
        _log(f"[telegram] send error: {str(e).replace(token, '***')}")
        return False


def send_async(message: str, alert_key: str = "", parse_mode: str = "HTML") -> None:
    threading.Thread(
        target=send, args=(message, alert_key, parse_mode), daemon=True
    ).start()


# ── Rotation: one message per epoch ───────────────────────────────────────────

_ROTATION_TITLES = {
    # (outcome, had problems) → title
    ("complete",  False): "✅ <b>Rotation complete</b>",
    ("complete",  True):  "⚠️ <b>Rotation complete, with problems</b>",
    ("recovered", False): "♻️ <b>Rotation pair repaired</b>",
    ("recovered", True):  "⚠️ <b>Rotation pair repaired, with problems</b>",
    ("status",    False): "📋 <b>State after the rotation</b>",
}


def alert_rotation_result(
        cur_epoch: int,
        outcome: str,
        problems: list,
        node_summaries: list,
        pool_dusk: float | None,
        state_epoch: int | None = None,
        redistribution: str | None = None,
) -> None:
    """outcome: "complete" | "recovered" | "failed" | "status" (table that
    follows a problem message). state_epoch: epoch whose start the table shows.
    redistribution: [rd_status_line] where an armed redistribution stands.
    problems: [(step, detail, consequence)].
    node_summaries: [{idx, stake, role, status}], may be empty."""
    title = _ROTATION_TITLES.get((outcome, bool(problems)), "🔴 <b>Rotation failed</b>")
    lines = [f"{title} · epoch {cur_epoch}"]
    if outcome == "recovered":
        lines.append("Both rotation nodes were active (missed rotation). The smaller one was "
                     "re-seeded; normal rotation resumes next epoch.")
    for step, detail, consequence in problems:
        # Wallet / contract errors may contain <, > or &: unescaped, Telegram
        # rejects the whole message and the alert is lost.
        lines += ["", f"<b>{html.escape(str(step))}</b>",
                  html.escape(str(detail)), f"→ {html.escape(str(consequence))}"]
    if node_summaries:
        lines += ["", f"State at the start of epoch {state_epoch}:" if state_epoch else
                  "Current state (epoch change not confirmed):"]
        rows = [f"{n['idx']} {n['stake']:>11,.0f}  {n['role']}, {n['status']}" for n in node_summaries]
        if pool_dusk is not None:
            total = sum(n["stake"] for n in node_summaries) + pool_dusk
            rows += [f"P {pool_dusk:>11,.0f}  pool", f"Σ {total:>11,.0f}  DUSK"]
        lines.append("<pre>" + html.escape("\n".join(rows)) + "</pre>")
    if redistribution:
        lines += ["", f"🔀 <b>Redistribution</b> · {html.escape(redistribution)}"]
    key = "rotation_success" if outcome in ("complete", "recovered") and not problems else "rotation_failed"
    send_async("\n".join(lines), alert_key=key)


def alert_rotation_missed(first_epoch: int, last_epoch: int) -> None:
    span = f"epoch {first_epoch}" if first_epoch == last_epoch else f"epochs {first_epoch}–{last_epoch}"
    send_async(
        f"🔴 <b>Rotation missed</b> · {span}\n"
        f"The automation did not process the rotation window (service down or no blocks received). "
        f"The rotation pair is checked and repaired in the next window.",
        alert_key="rotation_failed")


# ── Other operator events ─────────────────────────────────────────────────────

def alert_stream_stalled(minutes: int, last_height: int, diagnosis: str) -> None:
    send_async(
        f"🔴 <b>No blocks for {minutes} minutes</b>\n"
        f"Last block: {last_height or 'none since start'}\n"
        f"{html.escape(diagnosis)}\n"
        f"→ Rotation and deposit race are not running.",
        alert_key="automation_stalled")


def alert_stream_recovered(minutes: int, height: int) -> None:
    send_async(f"✅ <b>Blocks are arriving again</b> · block {height}, after {minutes} minutes",
               alert_key="automation_stalled")


def alert_slashed(kind: str, hits: list, block_height: int | None) -> None:
    """hits: [(prov_idx, amount_dusk or None)]"""
    title = "Hard slash" if kind == "hard_slash" else "Slash"
    rows = [f"prov[{i}]" + (f": {a:,.2f} DUSK" if a is not None else "") for i, a in hits]
    send_async(f"🔴 <b>{title}</b> · block {block_height or '?'}\n" + "\n".join(rows),
               alert_key="provisioner_slashed")


def alert_login_blocked(client: str, minutes: int, level: int) -> None:
    """[login_guard] An address was blocked after repeated wrong logins."""
    send_async(f"🔒 <b>Dashboard login blocked</b>\n{html.escape(client)}: too many wrong logins, "
               f"blocked for {minutes} min (block {level}).\n"
               f"Further blocks in the next 30 min are only in the log.",
               alert_key="login_blocked")


def alert_info(message: str) -> None:
    """Plain message, always sent (redistribution results)."""
    send_async(f"ℹ️ <b>SOZU</b>\n\n{message}")

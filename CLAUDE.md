# SOZU Provisioner Manager (`provisioner_server`)

Automation + dashboard for operating a fleet of Dusk Network staking
provisioners. A Flask app (served by gunicorn) that watches chain events,
runs the stake **rotation** state machine, handles the **deposit race**, and
now supports manual **stake redistribution**. Operated by Hermes Blockchain
Ventures on testnet and mainnet.

---

## Deploy model (READ FIRST)

- Code is edited **locally** (this repo on the Mac), pushed to GitHub, then
  **`git pull` on each VPS** followed by `sudo systemctl restart sozu-dashboard`.
- Two VPSs, both at `/root/provisioner_server`:
  - `sozu-testnet.hermes-stakepool.de`
  - `sozu-mainnet.hermes-stakepool.de`
- **Testnet-first, always.** Anything that can touch stake gets validated on
  testnet across at least one full cycle before it goes near mainnet.
- Historically changes were shipped as **idempotent patcher scripts** (marker
  comments like `[redistribute]`, backups, anchor-uniqueness checks, syntax
  checks). That pattern still lives in the repo history. Going forward, direct
  edits + git are fine, but keep the testnet-first discipline.
- `main` branch = last known-good, mainnet-deployable. Feature work branches
  off it. **Never merge to main / deploy to mainnet until testnet confirms.**

---

## Repository layout

```
provisioner_server/
├── provisioner_dashboard.html   # single-file dashboard UI (HTML+CSS+JS, ~3600 lines)
├── lib/
│   ├── rotation.py              # rotation state machine; on_block() dispatcher (LARGE, ~1700 lines)
│   ├── fronting.py              # substrate unstake-target (fronting) check
│   ├── redistribute.py          # manual consolidate-and-hop stake redistribution
│   ├── pool.py                  # SOZU pool contract balance + clamp helper
│   ├── assess.py                # per-node state assessment + operator capacity
│   ├── events.py                # RUES event handling, deposit race
│   ├── config.py                # config load/save, constants, node indices
│   ├── telegram.py              # Telegram alert helpers
│   ├── wallet.py                # wallet path + password access
│   ├── nodes.py                 # remote height, node sync
│   ├── rues.py                  # RUES websocket, tx-confirm registry, block waits
│   └── routes/
│       └── system.py            # dashboard API endpoints (Flask blueprint)
```

---

## Domain model (Dusk staking)

### Nodes and roles
- **4 to 8 provisioners**, `NODE_INDICES = range(node_count)` (config key
  `node_count`, default 4, restart required). Per-node config keys
  `prov_N_address` / `node_N_log` / `node_N_ws_port` are generated per index
  (ws port convention 8080, 8282, 8383, 8484, 8585, 8686 =
  `config._default_ws_port`). Marker `[six_nodes]`.
- **Node index ≠ wallet profile index.** `config.profile_idx(node_idx)` reads
  `node_N_profile_idx` (default N). Profiles can be "burnt" (a stake-contract
  edge case after a bad liquidate/terminate sequence makes the key useless;
  NOT visible as faults in stake-info), so the mapping is free-form. Testnet
  2026-10-19: node 2 → 3, node 3 → 4, node 4 → 5, node 5 → 6 (profile 2 is
  burnt). Every `--profile-idx` call goes through it; the automation itself is
  address-based (`--provisioner`) and unaffected. Note `sozu-wallet stake-info`
  ignores `--profile-idx` — query with `--provisioner <addr>`.
- `MASTER_PAIR = (0, 1)` and `ROTATION_PAIR = (2, 3)` — **disjoint and
  constant** architectural invariant (config.py). Redistribute owns the
  master pair; rotation + deposit-race own the rotation pair. Mixing them
  caused a real "standby-leakage" bug historically — do not blur the split.
- **Static masters** `EXTRA_MASTERS = [4, 5, …]` (every index beyond the two
  pairs): hold a share of the master stake, never rotate,
  and are only ever (re)filled as redistribute **landing
  nodes**. Unstakes front the operator's provisioners in ascending index
  order, so they sit behind prov[0] and keep their stake untouched as long as
  prov[0] holds stake. Re-filling an *active* static master costs 2 epochs
  idle (it must be liquidated first) — by design they are left alone.
- One master-pair node is the active **master** (`_master_idx()` in rotation.py
  auto-corrects the cached hint from on-chain state). The other is the standby
  / landing zone.
- Rotation pair alternates each epoch: one is **rot_active** (ta=0), one is
  **rot_slave** (ta=1).

### Timing / eligibility (`ta` = "time to active", epochs)
- `ta=2` (`seeded`): eligibility ≥ epoch+2. `ta=1` (`maturing`): eligibility ==
  epoch+1. `ta=0` (`active`): eligible now. `inactive`: stake < 1000 DUSK.
- Decrements at each epoch boundary: 2 → 1 → 0.
- **Mainnet epoch = 2160 blocks = 6 hours. Blocktime ~10s.** (`EPOCH_BLOCKS=2160`)
- `blk_left = EPOCH_BLOCKS - (block_height % EPOCH_BLOCKS)`.
- **Rotation window** = `blk_left` 12–41 (`in_rot_win = snatch_win < blk_left <= rot_win`).
- **Snatch window** = `blk_left` 1–11. Liquidated stake sitting in the pool is
  only grabbable by other operators during the snatch window — so any
  liquidate→re-stake sequence MUST complete before `blk_left` reaches
  `snatch_win`.

### The slash rule (critical for redistribution)
- Topping up a **ta==1 (maturing)** node keeps it ta==1 and it activates at the
  next boundary — **NO slash**. This is the mechanic rotation already relies on
  (rot_slave gets topped up during the window and becomes the next rot_master).
- Topping up an **active (ta==0)** node incurs a **10% slash** (10% of the
  top-up goes to locked collateral).
- **Maturing AND slashed stake both count toward `active_maximum`.** So
  `active_current` is the full committed figure; `active_headroom =
  active_maximum − active_current` is automatically correct for gating seeds.

### Capacity (from `assess._fetch_capacity`, via `substrate capacity --format json`)
- `active_current` / `active_maximum` (DUSK) — obey the max; near-cap on mainnet
  (was ~14.24M/15M, ~763k headroom at last check).
- `locked_current` / `locked_maximum` — the slash collateral cap (was ~52/300k).
- `_max_topup_active(cap)` computes the biggest active-node top-up that stays
  within locked headroom (integer LUX math, contract floors `locked_added =
  topup // 10`).
- **Always query capacity fresh before a stake_activate and clamp.** Also clamp
  to on-chain pool balance via `pool.clamp_to_pool_balance(intended_dusk, ctx)`.

### Unstake / fronting order
- Unstakes/withdrawals hit ONE operator per epoch, drawn from that operator's
  provisioners in **ascending node-index order** (node 0 first).
- `fronting.is_unstake_target_this_epoch(cur_epoch) -> bool` (cached per epoch,
  fail-open) tells whether we're the target. The biggest stake ideally sits in
  the lowest-index node to absorb unstakes without disturbing others.

---

## Wallet command primitives (rotation.py `_cmd`)

Issued via the wallet CLI against the local node (`state = http://127.0.0.1:8080`):

```
pool liquidate      --skip-confirmation --provisioner {addr}
pool terminate      --skip-confirmation --provisioner {addr}
pool stake-activate --skip-confirmation --amount {lux} --provisioner {addr} \
                    --provisioner-wallet {WALLET_PATH} --provisioner-password '{pw}'
pool stake-deactivate --skip-confirmation --provisioner {addr}
```

Standard tx pattern (confirm + on-chain revert check):

```python
evt = register_tx_confirm(kind, addr)          # from lib.rues
r   = _cmd("pool ... ")
if not r.get("ok"): ...                          # CLI failure
if not evt.wait(timeout=120): ...                # no tx/executed in time
res = get_tx_confirm_result(kind, addr)
if (res or {}).get("err"): ...                   # reverted on-chain
# n+2 block gap before a dependent tx:
blk = (res or {}).get("block_height", 0)
if blk: wait_for_block(blk + 1, timeout=60)      # from lib.rues
```

- 1 DUSK = 1e9 LUX. Amounts to the CLI are integer LUX.
- `_assess()` returns `{by_idx: {idx: {address,status,ta,stake_dusk,locked_dusk,reward_dusk,...}}}`.
- `_addr(idx, nodes)`, `_pw()`, `_pool_dusk()`, `_master_idx()`, `_rot_indices()`
  are the helpers redistribute reuses.
- Logging: `_rlog_ok/warn/err/step/info` (rotation), `_rdlog*` (redistribute).

---

## Rotation (lib/rotation.py)

- `on_block(block_height)` is the block-tick dispatcher. It gates on window
  position: precheck at `rot_win+5`, rotation at window
  entry (`in_rot_win`), snatch sweeper at `blk_left == snatch_win`, periodic
  state checks every `STATE_CHECK_BLOCKS`.
- `_run_rotation(cur_epoch)` runs the liquidate → (terminate) → activate
  sequence for the rotation pair. It also hosts the redistribute hooks.
- Normal rotation: liquidate rot_active → pool, re-seed it 1k (→ new rot_slave),
  top up rot_slave with pool balance (→ new rot_active/rot_master at target).
- **Empty rotation pair** (`[empty_pair_bootstrap]`, 2026-12-26): when unstakes
  drain both nodes, the deposit race seeds one node with 1000 DUSK from the first
  deposit ≥ 1000 (`_pick_seed_split`, rest stays in the pool), the state check
  seeds the partner once the first is ta=1. Residual rewards are reset
  (liquidate + terminate) while the pool is empty, once per node and epoch. A
  wait for a node that is not maturing is dropped (it used to block the state
  check for good). `registered=None` = stake-info failed: every node then reads
  as inactive, never act on it.

---

## Redistribution (lib/redistribute.py) — the current feature

### Goal
`rot_master` accumulates far more stake than the rotation target (e.g. 3.6M when
only 1M is wanted). Every rotation liquidates + re-stakes the whole amount,
earning only the "rotation" role and idling it during the window. Move the
excess onto a master-tier node that never recycles — **without the 10% slash**.

### Landing list (bootstrap of the static masters) — `[six_nodes]`
`arm(target_dusk, landing=[idx…], shares=[pct…])`: the moved stake
(excess + cur_master stake + locked) is split by `shares` over the `landing`
nodes. The list MUST contain the master-pair standby (the hop target) and may
add any empty static master. Default = standby at 100% (old behaviour).
- **A new static master must be registered with the operator first** ("add
  provisioner" button = `pool add-provisioner`, operator wallet). Otherwise
  the seed reverts with `[pool] The provisioner should be associated with an
  operator` (happened on testnet 2026-10-19: prov[4]/[5] failed, prov[1]
  seeded alone → partial). Marker `[landing_registered]`: `assess` sets
  `registered` per node (address present in the operator's stake-info list),
  the preview flags it, `arm()` refuses it, `wants_preseed` defers on it.
  Note the "list provisioners" button lists WALLET PROFILES, not the on-chain
  registration — use `stake-info --operator` for that.
- Every landing node is pre-seeded in the SAME epoch-N window (one wallet
  batch; the rotation reserves `n × 1000` via `preseed_reserve_dusk`) so all
  are ta==1 together in N+1 — the split cannot be spread over epochs.
- The consolidate runs three wallet batches (`_send_batch`, `--batch` +
  `batch propagate`, same block each): A liquidate cur_master + rot_master,
  one-block gap, B terminate both, C all stake-activates (landing by share,
  rot_slave → target, rot_active 1k seed). If the wallet refuses `--batch`
  the batch degrades to the old one-tx-at-a-time path automatically.
- Partial pre-seed: the consolidate proceeds with the seeded subset (shares
  renormalised, TG warning).
- **Lost seed → retry, not abort** (marker `[reseed_retry]`, 2026-10-21). The
  fronting guard only sees epoch N; the 1k seed on prov[0] sits at fronting
  position 0 through all of N+1 and an unstake there eats it (testnet
  2026-10-20: master prov[1] lost 675k to an unstake, prov[0] seed gone,
  prov[4]/[5] went active at 1k as orphans). Hop 1→0 is always exposed, hop
  0→1 is shielded by the big prov[0]. Now `_lost_seed_retry`: the surviving
  seeds (ta 1/2) are `stake-deactivate`d back to the pool (one batch), state
  goes back to ARMED with `reseed_retries += 1`, and the normal pre-seed path
  re-seeds every landing node after this window's rotation (reserve applies).
  Master never touched; nothing big idles. After `RESEED_RETRIES=4` lost
  seeds it gives up (survivors still deactivated, then reset). A survivor
  whose deactivate fails is reported as an orphan (goes active at 1k) and
  must be freed manually before `wants_preseed` seeds again. Deactivate and
  re-seed of the same key in one window is NOT yet proven on the contract.
- Orphaned active 1k seeds are cleaned up MANUALLY (liquidate, 2 blocks,
  terminate; no auto cleanup by decision, 2026-10-19).
- Batch C budget = `max(active headroom, recycled stake)` capped by the pool
  balance — never clamp below what was just liquidated (capacity-neutral).
- Dry-run harness (stubs chain + wallet, 6 scenarios) was used during
  development; `--batch` on liquidate/terminate is NOT yet proven on testnet.

### Consolidate-and-hop (master role alternates between 0 and 1)
The master role hops between the two `MASTER_PAIR` nodes. Whichever isn't the
active master is the landing zone for the next redistribution. Recycles forever,
no 5th node.

- `cur_master` = the active master now (touched last, liquidated only after its
  replacement is safe).
- `new_master` = the other master-pair node (inactive → pre-seeded → topped up).

### Two-phase flow
- **Epoch N (rotation window):** normal rotation runs, PLUS pre-seed `new_master`
  with 1000 DUSK → ta=2. (`wants_preseed` / `perform_preseed`, hooked at the
  end of `_run_rotation`.)
- **Boundary N→N+1:** new_master ta 2 → 1.
- **Epoch N+1 (rotation window, BEFORE snatch):** the consolidate
  (`wants_consolidate` / `perform_consolidate`, hooked at the TOP of
  `_run_rotation` so it finishes before snatch):
  1. confirm new_master is **ta==1** (no-master guard)
  2. liquidate rot_master → pool
  3. liquidate cur_master → pool
  4. top-up new_master (ta==1) with `excess + cur_master stake` (NO slash)
  5. activate rot_slave → rot_master at target
- **Boundary N+1→N+2:** new_master active (huge, new master), cur_master freed,
  rot_master at target. Master hopped.

### Guards (all present)
- **Fronting-target defer:** only pre-seed when new_master isn't exposed to
  fronting while we're the unstake target. Rule: exposed iff `new_idx <=
  cur_master_idx` (`_new_master_exposed_to_fronting`). Uses
  `fronting.is_unstake_target_this_epoch`.
- **ta==1 no-master precondition:** never liquidate cur_master until new_master
  is confirmed ta==1. A landing node still ta==2 → hold one epoch; a landing
  node with no stake → `[reseed_retry]` (see above), master untouched.
- **Snatch-window timing:** `perform_consolidate` defers if `blk_left <=
  snatch_win + 10` (not enough room for the tx sequence before snatch).
- **Capacity clamp:** `_stake_activate_clamped` clamps to active headroom + pool
  balance and REFUSES to top up an active node.

### Failure-recovery ladder (highest priority)
If cur_master is liquidated but the new_master top-up fails, don't strand the
master stake in the pool through snatch. `_recover_stranded_stake`:
1. retry new_master (ta==1) up to `TOPUP_RETRIES` — cleanest, active in 1 epoch
2. rot_slave (ta==1) — active in 1 epoch (the natural fallback)
3. any other ta==1 node — active in 1 epoch
4. any non-active node — 2 epochs but safe
"Out of pool before snatch" beats "idle 2 epochs" beats "lost to a competitor".

### State machine + persistence
- States: `IDLE → ARMED → PRESEEDED → (reset to IDLE)`.
- State file `~/.sozu_redistribute.json`, log `~/.sozu_redistribute.log`.
  `SEED_DUSK=1000`, `DEFAULT_TARGET_DUSK=1_000_000`,
  `TX_CONFIRM_TIMEOUT=120`, `TOPUP_RETRIES=2`.
- Public API: `arm(target_dusk)`, `get_state()`, `get_status()`, `reset()`.

### API endpoints (routes/system.py, marker `[redistribute]`)
- `GET  /api/redistribute/status`
- `GET  /api/redistribute/preview?target=<dusk>[&landing=1,4,5&shares=34,33,33]`
  (returns `landing`, `shares`, `per_node`, `candidates`, `landing_error`)
- `POST /api/redistribute/arm` (body `{"target_dusk": ..., "landing": [...], "shares": [...]}`)
- `POST /api/redistribute/reset`

### Dashboard UI (provisioner_dashboard.html, marker `[redistribute_ui]`)
- "redistribute stake" button in the actions nav-row.
- `#modal-redistribute` with editable target, landing-node checkboxes + share
  inputs (`_rdLanding`, `rdEqualShares`), live preview (calls `/preview`),
  state line, arm (confirm), reset. JS: `openRedistribute`, `rdPreview`, `rdArm`,
  `rdReset`, `rdRefreshState`.
- Config modal renders the per-node fields from `node_count`
  (`_renderCfgNodeFields`); `_ownAddrs()` covers every `prov_N_address`.

---

## Startup and Telegram — `[autostart]` `[epoch_summary]` `[stall_alert]`

- The automation starts when gunicorn loads the app (`_start_automation`), not
  on the first page request. Unattended restarts (~06:00, apt upgrades) had left
  it dead until somebody opened the dashboard (mainnet epochs 2766, 2802).
- One Telegram message per rotation: `_run_rotation` wraps `_rotation_sequence`,
  `_alert_rotation_failure` collects problems while it runs. It is sent at the
  START OF THE NEXT EPOCH with the node table (`[epoch_start_report]`); problems
  go out at once, the table then follows separately. In the first block of an
  epoch stake-info still reports the old epoch, hence the wait. A service restart
  between rotation and epoch start loses that message. While a redistribution is
  armed/preseeded the message ends with its state and last reason
  (`redistribute.status_line`, `_note`, marker `[rd_status_line]`). Further messages:
  missed rotation, no blocks for 5 min (+ recovery), own provisioner slashed,
  redistribution results, slash-cap change. Never alert from the state check.

---

## Dashboard login — `[login_guard]`

- `lib/loginguard.py`: 3 different wrong logins from one address block it for
  5 min, then 15, 60, 240, 1440. Per address (IPv6 /64), never per user name.
  The same wrong login repeated counts once (open tabs after a password change).
  In memory: `systemctl restart sozu-dashboard` lifts all blocks.
- The login belongs in `/etc/sozu-dashboard/login.env` (root, 0600), loaded with
  `EnvironmentFile=`, not in the world-readable unit file.

---

## Heal — REMOVED

- The automated master-replacement ("heal") state machine was removed entirely
  (branch `remove-heal-automation`, 2026-07-27). Master re-funding is now
  exclusively the manual redistribute flow.
- What remains of it:
  - `fronting.is_unstake_target_this_epoch` — extracted from heal.py; the only
    heal symbol with a live consumer (redistribute's fronting guard).
  - The master low-stake TG alert was removed too (2026-12-18), with its config
    keys `master_alert_threshold_pct`, `rotation_floor_pct`, `master_threshold_pct`.
- Removed config keys (ignored if still present in a VPS's
  `~/.sozu_dashboard_config.json`): `master_heal_enabled`,
  `master_heal_threshold_pct`, `max_harvest_deferrals`,
  `min_viable_master_dusk`, and the `heal_*` / `insufficient_operator_stake`
  notification toggles. Stale `~/.sozu_heal.json` / `~/.sozu_heal.log` on the
  VPSs are inert and can be deleted.

---

## Known issues / open work

1. **Single-window brittleness.** Redistribution depends on the consolidate hook
   firing during exactly one epoch (ta==1). A LOST seed is handled by
   `[reseed_retry]`; a MISSED window (seeds over-mature to active 1k because
   the hook did not fire) still fails the cycle and needs manual cleanup.
   Harden: detect the over-mature case and auto-liquidate the stranded seed +
   reset; consider a wider catch than "exactly ta==1".
2. **Rotation ↔ redistribute window contention.** Both run in the same epoch N+1
   window and share pool balance / capacity. Consolidate is ordered BEFORE the
   normal rotation body; verify on testnet they don't step on each other.
3. **rusk version pin.** `node_installer_multi.sh` v4 already handles the
   `dusk-rusk-<ver>` tag scheme, the `-default` feature suffix and
   `RUSK_CONSENSUS_SPIN_TIME` (mainnet 1781175600, testnet 1779886800); the
   pinned version is 1.7.1 (bumped 2026-10-19 for the rusk-5/6 install). Bump
   the `VERSIONS` table when upstream moves on. There is still no upgrade-only
   script for existing instances (reinstall = state wipe).

---

## Infrastructure notes (the fleet)

- Multi-instance nodes: `/opt/dusk{1..4}`, systemd units `rusk-1..rusk-4`, each
  with `RUSK_PROFILE_PATH=/opt/duskN/rusk`. HTTP API on 8080 (ufw only allows
  22, 9001-9004/udp, 7373/tcp externally — 8080 is local-only, which is why the
  wallet can use `127.0.0.1:8080` safely).
- rusk logs to `/var/log/rusk-N.log` (NOT journald — journald only shows systemd
  bookkeeping). Recovery log at `/var/log/rusk-N-recovery.log`.
- **State corruption recovery:** if a node crash-loops with `pointer out of
  bounds` / `Cannot find block header for state root`, its state is corrupt.
  Recover by downloading a fresh snapshot. TESTNET endpoint:
  `https://testnet.nodes.dusk.network/state/list` (latest = last line; use the
  plain number, not the `-archive` variant). The stock `download_state.sh` is
  **mainnet-only and buggy** (`service rusk stop` should be `rusk-N`) — recover
  manually: stop the unit, `rm -rf state chain.db`, `tar -xzf snapshot -C
  /opt/duskN/rusk/` (extract to disk, NOT tmpfs `/tmp`), `chown -R dusk:dusk`,
  start. On-chain stake is unaffected by state resets.
- ext4 mounted `errors=remount-ro,commit=30` — the 30s commit window means an
  unclean host reboot can truncate state mid-write (suspected root cause of a
  4-instance simultaneous corruption event).

---

## Conventions

- **No secrets in git.** Telegram bot token and wallet password live only in
  runtime config on the VPS, never committed. Scan diffs before pushing.
  (`{R._pw()}` and `{WALLET_PATH}` in commands are runtime calls, not literals —
  those are fine.)
- **Testnet-first** for anything touching stake, especially the master.
- Prefer durable, verifiable instructions. When editing large files
  (rotation.py ~1700 lines, dashboard ~3600 lines) work against precise anchors.
- Keep `main` deployable; feature branches for in-test work
  (current: `feature/master-bootstrap` — six nodes + landing list + batches).
- git over SSH (`git@github.com:wiiinnie/provisioner_server.git`).

---

## Good first tasks for Claude Code

- Harden redistribute against a missed ta==1 window (issue #1).

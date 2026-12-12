# Fangde API automation for Linux

Fangde adapter for the command formats and Linux workflow in
[GigaMoney-Automation-Linux](https://github.com/mhliu94/GigaMoney-Automation-Linux),
based on commit `031709523a00607a50f1caaabf05afca23081c61`.

Use the rooted Pixel 8 Pro on the home Windows computer to export each account's
authenticated session. Each Linux server receives its own account configuration,
session file, Kafka consumer group, and persistent working directory.

## Linux quick start

With Git, Python 3.10+ and its venv package installed, upload the private account
deployment file to the assigned server, then run:

```bash
git clone https://github.com/mhliu94/Fangde-Automation.git
cd Fangde-Automation
chmod 600 /private/account.deployment.json
./install.sh /private/account.deployment.json
./start.sh
```

`start.sh` starts only the **Kafka trading runner**. The HTTPS monitor has its own
command, `./start-monitor.sh`, after configuring its dashboard password and TLS
certificate/key. Neither process automatically launches the other. Installation
starts neither process; `./start.sh --check` validates local files without connecting.
Use `./start_live.sh` to enable live trading and launch the runner in the background
with `nohup`; stop any existing runner first. `./start_live.sh --check` only validates
the local setup. Live trading stays enabled across subsequent restarts.

The one-file bundle holds the account export and server settings, including Kafka.
Setup derives the account binding and consumer group, installs dependencies, and
keeps credentials, logs and order records outside the checkout. Reinstallation
preserves renewed tokens and runtime state. See [deployment](docs/deployment.md)
for creating the bundle on Windows, updates and separate systemd services.

## Implemented

| Function | Fangde behavior |
|---|---|
| Holdings | USD cash and US stock positions; average cost, market value, daily P/L |
| Market order | Broker market order during the regular US session |
| Extended-hours market command | Converted to a DAY limit using the opposite side of a fresh Kafka book |
| Limit order | DAY limit; price rounding follows GigaMoney's cent rounding toward the order side |
| Emulated FOK | Submit a limit, wait, then cancel an unfilled remainder and confirm broker status |
| Cancellation | One exact order number or all currently active, cancelable US orders |
| Today's orders | Fangde's today endpoint; retains broker-listed carryover/strategy orders |
| History | Optional date-range query with complete pagination |
| Kafka | Commands, independent 0.5-second order polling, full account snapshots every 30 seconds and after orders |
| Order status | KTrader v1 snapshots, exact string IDs, durable change queue and acknowledged delivery; local rejection feedback |
| Command center | HTTPS login, CSRF protection, runner start/stop, logs and machine health |
| Operations | Session inspection/import, account binding, persistent order journal, systemd unit rendering |
| Authentication | Password login after logout/expiry, independent trading-password unlock, atomic token storage |

The emulated FOK workflow **can partially fill** and cannot roll back fills. It
is not an exchange-native all-or-nothing FOK instruction. A cancel acknowledgment
is followed by status checks; a fill racing with cancellation is reported as a fill.

## Validation and limits

The adapter's holdings, today-order, order-detail, security-settings and paginated
history reads have been checked against Fangde 7.7.1.
Order submission/cancellation payloads were implemented from the app's code and
tested with simulated responses. **No live financial write was performed.**

Live Linux service operation and the actual Kafka cluster still need deployment
validation. CI checks Linux installation and local startup prerequisites using
synthetic credentials. The offline suite covers transport, account binding, status mapping,
partial fills, uncertain submissions, cancellation races, command handling,
price books, outbox recovery, and command-center HTTP authentication.
Extended-hours regressions exercise Kafka command routing through the signed
Fangde form for buys, sells and explicit limits, including fresh trading unlock,
DST/session boundaries, and authentication failures without automatic replay.

Password login and trading unlock were verified live on 2026-10-27, followed by
holdings reads. A password-enabled export lets Linux recover a rejected login
and unlock a missing/expired trading session. It uses password authentication;
no Fangde refresh-token mechanism is assumed. SMS verification is outside scope.

Reads can resume after successful recovery. For password-enabled sessions, order
submission/cancellation first validates login with an account read, then obtains
a fresh trading token through password unlock. A holdings read alone does not
establish trading authorization. A dispatched order or cancellation is never
automatically replayed. A failed/interrupted password attempt is latched
to prevent repeated attempts. The runner then reports `authentication_required`.
After correcting credentials, explicitly retry or import a fresh export.
Authentication failures retain the broker code, scope and endpoint in logs and
runner state, and in the order journal when a ticket has been prepared.

The private export contains password-equivalent values as well as tokens and
device headers. Base64 is not encryption. Password setup upgrades the account
binding to version 3, distinguishing brokerage accounts that share one user.
Switching accounts on the phone can revoke sessions; check the assigned server.
Long-term token lifetime and remote-server access still need deployment validation.

Current trading support is US stocks, whole-share buys and long sells, DAY
market/limit orders. Portfolio publishing stops on unsupported assets rather
than publishing an incomplete account. Existing strategy orders are queryable
and cancelable when their status is understood; creating strategy orders is not
part of this adapter.

All new orders require a fresh Kafka price-book reference, including explicit
limits and regular-session markets, because Fangde's app supplies a reference
price. For a market order this reference is **not a price cap**. The calendar uses
`exchange_calendars` XNYS sessions, including holidays, DST and early closes;
it cannot detect unexpected closures or instrument halts. Overnight market
commands are rejected. Explicit limits retain the GigaMoney extended-session
behavior. See [protocol notes](docs/protocol.md).

## Use

See [deployment and account exports](docs/deployment.md),
[commands and Kafka contracts](docs/commands.md), and
[validation record](VALIDATION.md).

The original `fangde_holdings.py` and `export_session.py` remain available with
their original configuration format. See [legacy instructions](docs/legacy-holdings.md).
Use `python -m fangde.session_export` for the full package's account-bound exports.

```bash
python3 -m venv .venv
.venv/bin/pip install -e '.[kafka,dev]'
.venv/bin/python -m pytest -q
.venv/bin/fangde --help
```

The direct CLI defaults to a preview for orders and cancellations. Use `--execute`
to send them yourself. The Kafka runner executes commands after trading is enabled;
new configurations default to trading disabled. Cancellation commands remain
available while new-order intake is disabled.

Keep `work/api/orders/`, `work/api/order-status/`, and `work/trading-state.json`
when updating or moving an account. They contain duplicate protection, publication
sequences and the account's enabled state. Do not share one state directory between accounts.

`config/server.example.json` is the operational template. The larger
`config/fangde.config.example.json` lists all inherited settings, including dormant
command-center emulator settings. The backend is API-only; Linux needs the private
account export but no phone, emulator, Android SDK, interception proxy, or GigaMoney
signing profile. Configure passwords locally on Windows as described in deployment.

KTrader and Nextgen use `LIMIT_ORDER_IOC` with `time_in_force: IOC` for a limit followed by cancellation of its remaining shares. The one-second cancellation clock starts when the exact ticket is verified. A successful unnumbered acceptance can link one new matching ticket after independent detail verification. A working ticket resumes the original IOC, including remainder cancellation and partial-fill reporting. The listener also accepts the previous `LIMIT_ORDER_FOK` spelling for retained commands.

### Worker latency

The listener emits JSON events named `broker_latency` to its service log.
`command_received` records the Kafka timestamp, worker pickup timestamp and
their difference in milliseconds. `command_execution`, `broker_request` and
`report_delivery` record UTC Unix start/end milliseconds and monotonic
`elapsed_ms`. A short hash of the command ID links related events. Broker
timestamps retain their original precision. Pickup comparisons across hosts
include any difference between their clocks.

## Nextgen status recovery

The Kafka listener handles `REPLAY_ORDER_STATUS` separately from trading commands.
Supply `account_id`, the original `target_command_id`, an offset-aware `ts` and optionally
the exact `target_order_id`. The worker returns only an already acknowledged, uniquely
correlated `order-status` snapshot with its original key, sequence and timestamps.
It accepts requests up to 60 seconds old with five seconds of clock tolerance into the future.
Only one lookup runs at once, with at most one start per second. A miss stays unresolved.
No placement, cancellation or broker API call is made by the replay handler.

An unnumbered acceptance still requires independent broker evidence. After Eastern
midnight, the worker checks the original submission dates in paginated history and
requires a unique new ticket with matching terminal detail, timestamp and fills.
It never withdraws a ticket identified only by this history check. One unknown outcome
no longer prevents checking later dispatched tickets. For a long passive IOC the worker
prepares the ticket's short-lived cancel authorization in the last second of the existing
wait. Both the first verified ticket time and the single cancellation claim remain durable.

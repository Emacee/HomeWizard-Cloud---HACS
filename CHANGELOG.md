# Changelog

## 0.1.2 — 2026-12-27
Reliability:
- A single rejected login no longer stops the streams and asks for new credentials:
  re-authentication starts after three rejected logins in a row.
- Opening a WebSocket times out after 30 s instead of possibly hanging forever.
- An unexpected error inside a stream reconnects instead of silently stopping it. If
  a stream does stop, the cloud connection shows *off* and the sensors become
  unavailable, instead of keeping frozen values.
- The state stream counts silence from the last message about this meter, so other
  traffic on the socket cannot hide a dead stream.
- One failing entity no longer prevents the other entities from updating.
- After a reconnect the entities become unavailable exactly when the grace period of
  the stream that dropped ends (before, a second drop could postpone it).
- A token refreshed by one stream is no longer thrown away by the other stream.
- When the realtime stream stays silent, it forces a fresh login at most once an
  hour instead of on every retry.
- Energy import/export: a briefly missing tariff register now gives *unknown*
  instead of a lower sum, which the Energy dashboard recorded as a meter reset
  followed by a huge spike.
- NaN, infinity and unreadable epoch times are treated as missing values; a tariff
  outside 1–4 shows *unknown* instead of breaking the update.
- External meters (gas, water, heat) become unavailable when the P1 meter is offline,
  like the other state sensors.

Resource use:
- Entities only write their state when their value or availability changed. Before,
  every push (every 5 s by default with the realtime stream) rewrote all ~40
  entities of the meter.
- Realtime samples only update the realtime sensors, state changes only the state
  sensors; the scan for new sensors is skipped for realtime-only pushes.
- The device document is copied once per push to the entities, not on every patch.
- WebSocket messages are parsed with Home Assistant's faster JSON parser (orjson),
  which also rejects NaN/Infinity.

Maintenance:
- Login uses an explicit Basic `Authorization` header (same encoding as before);
  `aiohttp.BasicAuth` is deprecated and will be removed in aiohttp 4.
- CI tests on Python 3.13 (newest Home Assistant for 3.13) and 3.14 (current Home
  Assistant), installs the library versions Home Assistant pins itself, pins GitHub
  Actions to commit SHAs (checkout and setup-python v7), runs with read-only
  permissions, and Dependabot keeps actions and test requirements up to date.
- ruff 0.17.4 → 0.17.8.

## 0.1.1 — 2026-11-07
- Moved from the private `Emacee/ha-app` monorepo to its own public repository, so it
  can be installed through HACS as a custom repository.
- `documentation`, `issue_tracker` and the device's configuration URL now point to
  this repository. Removed the redundant `loggers` entry from `manifest.json`.
- Added `hacs.json`, GitHub Actions for hassfest, HACS validation, ruff and the test
  suite, plus `requirements_test.txt`.
- New original icon. It ships in `brand/` as local brand images (`icon.png`
  256×256, `icon@2x.png` 512×512), shown by Home Assistant 2026.3 and newer. The
  source is in `assets/icon.svg`, plus a GitHub social preview image.
- README: compatibility overview of the HomeWizard products (only the P1 meter is
  supported), when to use cloud versus local, and a trademark note.
- README and changelog are now in English. Entity names are still translated (English
  and Dutch).
- Licensed under MIT (`LICENSE`).
- CI fix: ruff is pinned (`ruff==0.17.4`) and the lint rules are set explicitly in
  `pyproject.toml`. Before this, CI ran a newer ruff whose defaults no longer include
  `DTZ007`, so the intended `# noqa: DTZ007` in `protocol.py` failed as an unused
  directive (`RUF100`).
- No functional changes. Existing installs keep their entities, because the domain
  and unique ids are unchanged.

## 0.1.0 — 2026-11-06
- First version. Reads a HomeWizard Wi-Fi P1 meter through the (unofficial)
  HomeWizard cloud, for meters that are not on the Home Assistant network.
- Config flow:
  - log in with the HomeWizard Energy account;
  - pick a P1 meter when the account has several (one entry per meter, unique id =
    cloud device id);
  - re-authentication when the login is rejected;
  - options for the realtime stream, phases and the minimum time between updates
    (default 5 s).
- Two streams:
  - the state stream: full state plus JSON patches, with the same field names as
    local API v1;
  - the optional realtime stream: power every second, per phase.
- Stream handling: automatic reconnect with increasing delay, resubscribe after
  120 s of silence, token renewed 5 minutes before it expires, and a 3-minute
  availability grace period while reconnecting.
- Sensors appear as soon as their field shows up in the cloud state:
  - power (total and per phase), voltage, current, frequency;
  - energy import/export: the total (falling back to the sum of T1–T4) and per tariff;
  - tariff, 15-minute average demand and monthly peak;
  - external M-Bus meters (gas, water, heat), falling back to `total_gas_m3`;
  - voltage sags/swells, power failures, Wi-Fi strength, DSMR version, meter model;
  - realtime power (total and per phase);
  - binary sensors *Cloud connection* and *P1 meter online*.
- Diagnostics include the full last cloud message, with credentials and identifiers
  redacted.
- No external requirements. Requires Home Assistant 2025.2 or newer.
- Not yet tested against the real HomeWizard cloud.

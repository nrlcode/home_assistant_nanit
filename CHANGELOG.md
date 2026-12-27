# Changelog

## 1.1.4

- Retry each camera independently when video stops, even if the cloud
  relay is reconnecting. Return to local video on the next local keyframe.
- Keep the Frigate connection open during source changes and preserve
  decoder settings and frame timing for low frame rate cameras.
- Close stalled video connections, release timed-out camera requests and
  share session renewal across concurrent requests.

Existing RTMP URLs, MQTT settings and saved sessions remain compatible.
Updating restarts the bridge and briefly interrupts recording.

## 1.1.3

- Restore empty `{}` last-event compatibility, complete the
  historical sensor documentation, and make the Home Assistant history-date
  select usable with discovery options and retained selected-date state.
  Historical storage keeps the approved intentional 64 MiB aggregate cap so
  the supported 30-day history is not evicted prematurely.

## 1.1.2

- Fix sleep event decoding: Nanit encodes `updated_at`/`time` as numbers or
  quoted strings across events. The parser now accepts numeric strings and
  RFC3339 strings, degrades unparsable values to nil, and skips malformed
  array elements instead of failing the whole poll. Adds
  `TestSleepEventsTolerateStringTimestamps`. Config version 1.1.2.
- `/events/last` empty-object responses (HTTP 200 `{}`) are treated as
  "no last event" instead of transient decode failures. Adds regression
  coverage for the live Zara response.
- Sleep expansion: latest-report sensors (`longest_sleep`, `sleep_onset`,
  `total_present_time`, `time_in_bed`, `parent_interventions`,
  `soothing_events`, `times_out_of_crib`, `sleep_sessions`, `sleep_score`,
  `sleep_efficiency`, `bed_start_time`, `sleep_start_time`, `sleep_end_time`,
  `last_wake_up`, `sleep_report_status`, `sleep_timeline`, `last_fell_asleep`,
  `last_parent_visit`) plus live `is_asleep` / `in_bed` binary sensors.
  Reports are historical snapshots; live state requires fresh ongoing data.
  Startup/backfill/restart duplicates are suppressed; `sleep_event` is
  non-retained best-effort while report/timestamp/timeline snapshots are
  retained and republished. Bounded private `sleep-history` (30 days, 64 MiB
  aggregate); media URLs, viewer metadata, and identifiers are never published.
  See `examples/home-assistant-sleep-dashboard.yaml` and
  `examples/home-assistant-sleep-recorder.yaml`.
- Config version 1.1.2.

## Unreleased (merged)

- Local↔cloud stream failover with persistent broadcaster; unstable-connection
  backoff resets only after >=10s and >=5 packets.
- Deny-first RTMP IP ACL (`rtmp_allowed_presets` default
  `hassio,frigate,localhost`, explicit `rtmp_allowed_ips` for the camera).
- Conditional `stream_url` sensor, measured `is_stream_alive` (never optimistic),
  single message-only notification polling loop (no sleep/statistics).
- Bridge runs as nanit 1000:1000 via gosu; Frigate input documented
  (`rtmp://<host>:1935/local/<baby_uid>`).

## 1.0.0

- Initial release: packages the `home_assistant_nanit` Go bridge as a
  Home Assistant add-on.
- Auto-wires to the Mosquitto add-on (`services: mqtt:need`).
- Home Assistant MQTT discovery: temperature, humidity, motion, sound, night
  mode and stream sensors plus night-light and standby switches, created
  automatically under a device named after the baby.
- One-time 2FA handled out of band via `get-token.sh`.

# PandaTV-Sources

This repository publishes the small, measured source manifest used by Panda TV.
It does not store or proxy video files.

## Published URL

```
https://cdn.jsdelivr.net/gh/bEacon7773/PandaTV-Sources@main/play-sources.json
```

The app checks this file, falls back to its cached copy, and finally uses the
manifest bundled in the APK. A failed update never removes the last working
manifest.

## Daily pipeline

The GitHub Action in `.github/workflows/update.yml` checks every six hours. It
skips work when `report.json` is less than 19 hours old, so a healthy day still
produces one fresh manifest. Four scheduled opportunities make the pipeline
recover automatically when GitHub's cron scheduler delays or misses one slot.

The pipeline:

1. Read `tvbox-hub`'s curated configuration list and `juhe-subhub`'s merged
   configuration.
2. Extract only searchable direct `type 0/1` APIs.
3. Search for three sample titles against every candidate.
4. Open a real media playlist/segment from matching titles.
5. Admit a new source only after two consecutive verified runs.
6. Disable a source only after repeated catalogue failures. Media failures are
   tracked separately to avoid killing a working source after one bad probe.

`play-sources.json` is the only file the app consumes. `report.json` and
`source-pool-state.json` are operational evidence for the next run.

After each publish the workflow purges the jsDelivr branch cache so the app
does not keep downloading yesterday's manifest.

## Local fallback

GitHub cron is best-effort and can silently miss a new repository's schedule.
The macOS launch agent `com.beacon.pandatv-sources` runs
`scripts/fallback_trigger.sh` every six hours and on login. It checks the latest
successful workflow run and triggers `workflow_dispatch` only when the last
success is older than 19 hours. It does nothing while a run is already queued or
in progress, so it cannot duplicate the GitHub schedule.

Install or refresh it with:

```sh
chmod +x scripts/fallback_trigger.sh
launchctl bootout "gui/$(id -u)/com.beacon.pandatv-sources" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/com.beacon.pandatv-sources.plist"
```

The log is written to `~/Library/Logs/pandatv-source-cron.log`.

## Manual run

```sh
python3 scripts/source_pool.py \
  --baseline pandatv-family/resources/play-sources.json \
  --publish-dir . \
  --state-file source-pool-state.json \
  --report-file report.json \
  --discover-configs \
  --discover-limit 60 \
  --workers 8 \
  --timeout 8 \
  --max-enabled 14 \
  --max-auto-enabled 5 \
  --update-bundled
```

Never put cookies, private URLs, or account credentials in this repository.

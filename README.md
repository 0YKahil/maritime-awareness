# Maritime Awareness

A streaming pipeline that watches live ship traffic (AIS) in the Gulf of Finland and flags sanctioned vessels, shadow-fleet tankers, vessels that go dark, and identity changes. It builds a resolved vessel ontology as it goes.

Built with Java 21, Kafka 4 (KRaft) and Flink 2, running locally in Docker.

## What it found

From the first ~4 hours of live data:

- **325 vessels** resolved into vessel objects, 248 of them keyed by a check-digit-valid IMO number.
- **19 sanctioned tankers and 3 listed shadow-fleet tankers** sailing in the region, each matched by IMO or MMSI against OpenSanctions.
- **12 of the sanctioned tankers broadcast a different name** from the one on the sanctions list, for example RAUKHTOPAZ (listed as *Fu Hai Wan*), CAMEL (*Capella*) and TSIRKON (*Atmos*). Matching on IMO instead of name is what catches them.
- **1 confirmed AIS gap**: a vessel stopped transmitting at 25.6 kn near the Russian border while other ships kept being received in the same area.
- The speed filter rejected two "vessels" moving at over 200 kn on smooth, consistent tracks. These are almost certainly aircraft carrying AIS transponders.

## Architecture

```mermaid
flowchart LR
    MQTT[Digitraffic AIS<br/>MQTT feed] --> ING[ingestor]
    ING --> RAW[(ais.raw)]
    ING --> HB[(ais.ingest.heartbeat)]
    RAW --> CLEAN[CleaningJob]
    CLEAN --> POS[(ais.positions.clean)]
    CLEAN --> STAT[(ais.static.clean)]
    CLEAN --> Q[(ais.quarantine)]
    OS[OpenSanctions<br/>maritime list] --> REF[reference-loader]
    REF --> SANC[(ref.sanctions<br/>compacted)]
    POS --> VJ[VesselJob]
    STAT --> VJ
    SANC -. broadcast .-> VJ
    VJ --> ENR[(ais.positions.enriched)]
    VJ --> EV[(events)]
    VJ --> VES[(ontology.vessels<br/>compacted)]
    VJ --> ID[(ontology.identity)]
    VJ --> Q
```

| Module | What it does |
|---|---|
| `ingestor` | Subscribes to the Digitraffic MQTT feed, keeps messages inside the region and writes them to `ais.raw` keyed by MMSI. Sends a heartbeat every 10 s so downtime is visible. |
| `flink-jobs` / `CleaningJob` | Parses, normalizes and validates raw messages into positions and static info. Anything invalid goes to `ais.quarantine` with a reason instead of being dropped. |
| `flink-jobs` / `VesselJob` | Per-vessel state, gap detection, sanctions matching and identity resolution (details below). |
| `reference-loader` | Downloads the OpenSanctions maritime list and syncs sanctioned and shadow-fleet vessels to a compacted topic, sending tombstones for removed entries. |
| `common` | Shared records, config loading and pure logic (cleaning, geo, IMO validation, name normalization, sanctions matching, flags). |
| `api` | Spring Boot service (placeholder for a query API). |

## How the detectors work

**Per-vessel state.** Positions are keyed by MMSI and joined with the vessel's latest static report. Out-of-order, duplicate and physically impossible positions (implied speed over 50 kn) are quarantined. If two new positions agree with each other but not with the last good one, the last good one was the glitch and the vessel recovers.

**AIS gaps.** Every position from a vessel moving faster than 3 kn resets a 2-hour event-time timer. When it fires, the candidate is dropped if the vessel was last seen near the region edge, since it probably just left. Otherwise a second operator, keyed by grid cell, checks whether *other* vessels kept being received in that cell during the gap. That separates "this ship went quiet" from "nobody could hear anything here", which also covers outages of the feed itself. The decision waits for a slack timer so it doesn't depend on job timing.

**Sanctions matching.** The sanctions list is a broadcast stream, so every parallel instance holds the full list. Vessels are matched only when their identity changes or the list changes; list changes re-check only the affected vessels.

| Method | Rule | Confidence |
|---|---|---|
| IMO | Vessel IMO passes the check digit and equals the entry's IMO | 0.95 |
| MMSI | Vessel MMSI is one of the entry's MMSIs | 0.70 |
| Name | Normalized names within Jaro-Winkler 0.92 and 2 edits, similar length | 0.40 |

IMO and MMSI matches raise `SANCTIONED_VESSEL_SEEN` (or `SHADOW_FLEET_VESSEL_SEEN`), at most once per vessel per day. Name-only matches stay on the vessel object as leads and never raise an alert. Name comparison uses blocking: only names that share their first three letters are compared.

**Identity resolution.** Each MMSI's distinct names, call signs and IMOs are recorded with first and last seen times in `ontology.identity`. A change raises `IDENTITY_CHANGE`; a changed IMO is marked suspicious. Observations are re-keyed by IMO to detect one IMO broadcast by several MMSIs. Vessel objects are keyed `IMO:<imo>` when a valid IMO is known and `MMSI:<mmsi>` until then. When a provisional vessel reports a valid IMO, it is republished under the IMO with `mergedFrom`, and the old id gets a tombstone.

## Design choices

- **Event time throughout.** Watermarks come from the receive timestamp, with bounded out-of-orderness and idleness handling. Reference streams emit a maximum watermark so they never stall event-time timers.
- **Lineage.** Every clean record carries a `RawRef` (topic, partition, offset) back to the raw message, and events reference the records that triggered them.
- **Deterministic ids.** Event ids are built from the data (`AIS_GAP-<mmsi>-<lastSeenMs>`, `IMO:<imo>-SANCTIONED-<date>`), so reprocessing reproduces the same ids and an update replaces the earlier version of an event.
- **Quarantine, don't drop.** Rejected records keep their reason and raw reference, so data quality is measurable.
- **Compacted reference and ontology topics,** with tombstones for deletions, so a fresh consumer gets the current state.
- **Config in YAML** (`config/pipeline.yaml`, `config/regions/*.yaml`): thresholds, windows, state TTL and region boxes.

## Running it

Requires Docker and JDK 21. Commands are PowerShell.

```powershell
docker compose up -d                  # Kafka + Flink (UI on http://localhost:8081)
./scripts/create-topics.ps1
./gradlew :ingestor:run               # start recording live AIS (leave running)
./gradlew :reference-loader:run       # load the sanctions list
./scripts/submit-job.ps1 dev.maritime.flink.clean.CleaningJob
./scripts/submit-job.ps1 dev.maritime.flink.vessel.VesselJob
```

Run the tests with `./gradlew test`. There are about 100: unit tests for the pure logic, and Flink operator test harnesses for the stateful functions, covering timers, broadcast updates, and snapshot/restore.

## Limitations

- Coverage uses a fixed ~11 km lat/lon grid rather than H3 cells, so "other vessels nearby" can include ships on the far side of a cell.
- The sanctions list has no ship types, so name matches can't be filtered by type.
- AIS gaps need hours of history, and in a well-covered gulf they are rare: a handful per week is expected.

## Data

- AIS: [Digitraffic Marine](https://www.digitraffic.fi/en/marine-traffic/) by Fintraffic, CC BY 4.0.
- Sanctions: [OpenSanctions](https://www.opensanctions.org/) maritime dataset, CC BY-NC 4.0 (non-commercial use).
- Flag lookup: ITU Maritime Identification Digits.

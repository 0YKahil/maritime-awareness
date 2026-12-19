# Maritime Awareness
***Currently runs locally in Docker on live data from the Gulf of Finland, a hosted version is planned***

Maritime Awareness is a real-time streaming pipeline that tracks ships in the Gulf of Finland using live AIS data, and flags vessels that are **sanctioned**, part of the **shadow fleet**, **going dark** (turning off their transponder), or **changing their identity**. The program subscribes to Fintraffic's Digitraffic AIS feed over MQTT, writes every message into Kafka, then runs Apache Flink jobs that clean the data, keep state for every vessel, match each ship against the OpenSanctions maritime list and resolve all of a ship's reports into one vessel record keyed by its IMO number.

This project focuses on the Gulf of Finland because it is one of the main routes for Russian oil exports out of Primorsk and Ust-Luga, so **sanctioned tankers sail through it every day**. In the first 4 hours of recording the pipeline picked up **19 sanctioned tankers**, and **12 of them were broadcasting a different name** than the one on the sanctions list (for example RAUKHTOPAZ is listed as *Fu Hai Wan* and CAMEL is listed as *Capella*). Matching on name alone would have missed every one of them.

![Replay of the last two hours](images/replay.gif)
*Replaying the last 2 hours of real AIS traffic at 120x speed, sanctioned tankers in red and shadow fleet in amber*

![All vessels](images/Allvessels.png)
*Every vessel reporting in the last 30 minutes with the live event feed on the side*

![Listed only](images/listed.png)
*Listed only filter, just the sanctioned and shadow fleet vessels currently in the gulf*

![Sanctioned vessel broadcasting a different name](images/broadcastvslist.png)
*KEMEROVO is on the US OFAC list as NS COLUMBUS, it was matched by IMO even though the name is different*

![Shadow fleet vessel](images/shadowvessel.png)
*A shadow fleet tanker anchored in the gulf, with its listing, reported identity and events*

## Examples

A sanctioned tanker seen in the region:
```json
{
  "eventId": "IMO:9368235-SANCTIONED-2026-12-08",
  "type": "SANCTIONED_VESSEL_SEEN",
  "mmsi": "273129920",
  "confidence": 0.95,
  "explanation": "RAUKHTOPAZ (IMO:9368235) is sanctioned by IMO, listed as Fu Hai Wan; lists: ca_dfatd_sema_sanctions, eu_journal_sanctions, eu_sanctions_map, gb_fcdo_sanctions, ..."
}
```

A vessel that stopped transmitting while moving:
```json
{
  "eventId": "AIS_GAP-372972000-1796699823000",
  "type": "AIS_GAP",
  "confidence": 1.0,
  "explanation": "MSC BANU III (372972000) stopped transmitting while moving at 25.6 kn; other vessels were received in its cell in 23 of 23 windows"
}
```

## Features

- Streams live AIS positions and ship metadata from Digitraffic over MQTT and only keeps messages inside the configured region
- Sends a heartbeat every 10 seconds so any downtime in the recording can be seen later
- Cleans and validates every message, and anything invalid goes to a **quarantine topic with the reason** instead of being dropped
- Keeps per vessel state in Flink and rejects positions that are out of order, duplicated or **physically impossible** (implied speed calculated with the Haversine formula https://en.wikipedia.org/wiki/Haversine_formula)
- Detects **AIS gaps** with a coverage check ([see here](#Coverage-Check)) so ships that just sailed out of range aren't flagged
- Matches every vessel against **6,300+ sanctioned and shadow fleet vessels** from OpenSanctions using IMO, MMSI and fuzzy name matching (Jaro-Winkler)
- Resolves every ship's MMSI, IMO, name and call sign reports into **one vessel per IMO**, and flags name, call sign and IMO changes once the new value has held for an hour (corrupted radio messages flip names back and forth for a few minutes)
- Processes each vessel's positions and ship info in **event time order**, so reprocessing the recorded data gives exactly the same events as the first run
- Every clean record keeps a reference back to the exact raw Kafka message it came from

Fun fact: while testing the speed filter two "ships" kept getting rejected for moving at over 200 knots on perfectly smooth tracks. They turned out to be **aircraft with AIS transponders**.

Another one: near Primorsk a tanker reporting itself as **moored** kept showing up driving perfect 5km circles at a constant 102 knots. That's **GPS spoofing**, which is common in the eastern Gulf of Finland, and the speed filter rejects those positions instead of drawing the circles on the map.

# Coverage Check
### An AIS gap is when a moving ship stops transmitting for more than 2 hours. The problem is that a ship also goes quiet when it sails out of receiver range, or when the feed itself goes down.
### To only flag real gaps the program:
- **Ignores slow ships:** The ship has to be moving faster than 3 knots when it was last seen.
- **Ignores ships leaving:** If it was last seen within 5km of the edge of the region it probably just left.
- **Checks coverage:** The area is split into a grid of ~11km cells, and the gap is only confirmed if **other ships kept being received in the same cell** for at least 80% of the gap. If nobody could be heard there, it's a coverage problem and not a dark ship.
- **Waits before deciding:** The decision waits an extra 15 minutes so late data can still arrive, which means the same data always gives the same result.

### For example if the ingestor goes offline for 3 hours, every ship would look like it went dark, but since no other ships are received either the coverage check drops all of them.

# Sanctions Matching
| Method | Rule | Confidence |
|---|---|---|
| IMO | Vessel IMO passes the check digit and is the same as the listed IMO | 0.95 |
| MMSI | Vessel MMSI is one of the listed MMSIs | 0.70 |
| Name | Names are very similar (Jaro-Winkler 0.92+, at most 2 edits) | 0.40 |

Only IMO and MMSI matches create an alert. A lot of ships share names like ATLAS or MARIA, so **name matches are only saved as possible leads** on the vessel and never trigger an alert.

## Requirements

- Docker
- JDK 21 (Gradle wrapper is included)
- Node.js 20+ for the map
- Network access for the live AIS feed and the OpenSanctions download

## Usage
### **Running locally with Docker** (commands are in PowerShell)
1. Start Kafka and Flink:
   ```bash
   docker compose up -d
   ```
2. Create the Kafka topics:
   ```bash
   ./scripts/create-topics.ps1
   ```
3. Start recording live AIS data and **leave it running**:
   ```bash
   ./gradlew :ingestor:run
   ```
4. Load the sanctions list from another terminal (safe to rerun, it only writes what changed):
   ```bash
   ./gradlew :reference-loader:run
   ```
5. Submit the Flink jobs:
   ```bash
   ./scripts/submit-job.ps1 dev.maritime.flink.clean.CleaningJob
   ./scripts/submit-job.ps1 dev.maritime.flink.vessel.VesselJob
   ```
6. Open the Flink UI to see the jobs running:
   ```text
   http://localhost:8081
   ```
7. Start the API from another terminal:
   ```bash
   ./gradlew :api:bootRun
   ```
8. Start the map and open it in the browser:
   ```bash
   cd frontend
   npm install
   npm run dev
   ```
   ```text
   http://localhost:5173
   ```

The thresholds (gap length, speed limits, name score etc.) and the region can be changed in `config/pipeline.yaml` and `config/regions/`.

### **Reprocessing**
To rebuild everything from the recorded raw data (after changing a threshold or fixing a bug):
```bash
./scripts/reprocess.ps1
```
This cancels the jobs, clears their output and replays the cleaning job and then the vessel job. Running it twice on the same data gives the same events.

### **Unattended recording**
To keep the ingestor running for days without supervision:
```bash
./scripts/watchdog.ps1
```
It checks every minute, starts the Docker services if they stop, and restarts the ingestor if it crashes or goes 5 minutes without writing to Kafka. Output goes to `logs/`. Registering it as a scheduled task that runs at logon also brings it back after a reboot.

### **Tests**
```bash
./gradlew test
```
There are around 100 tests, including Flink test harnesses for the stateful parts (timers, broadcast updates and restoring from a checkpoint).

## Data
- AIS data from [Digitraffic](https://www.digitraffic.fi/en/marine-traffic/) by Fintraffic (CC BY 4.0)
- Sanctions data from [OpenSanctions](https://www.opensanctions.org/) (CC BY-NC 4.0, non-commercial)
- Flag countries from the ITU Maritime Identification Digits table

<br><br>

# Changelog
### v0.1.0 - 20 November 2026
- Live AIS ingestor with region filtering and heartbeats

### v0.2.0 - 23 November 2026
- Flink cleaning job with quarantine reasons
- **Per vessel state**: joins positions with ship metadata and filters impossible jumps

### v0.3.0 - 25 November 2026
- **AIS gap detection** with the coverage check

### v0.4.0 - 29 November 2026
- Sanctions list loader and **sanctions matching** using Flink broadcast state

### v0.5.0 - 01 December 2026
- **Vessel identity resolution**: one vessel per IMO, identity change events and flag countries

### v0.6.0 - 07 December 2026
- Live API that streams vessels, events and feed status to the browser (Spring Boot, SSE)
- **Live map** with sanctioned and shadow fleet vessels, AIS gaps, vessel details and the event feed
- **Replay** of the last 2 hours of traffic with trails

### v0.7.1 - 11 December 2026
- `watchdog.ps1` keeps the ingestor and Docker services running unattended

### v0.7.0 - 10 December 2026
- Identity changes only count once the new value has held for an hour
- **Event time ordering** for positions and ship info, so replays match exactly
- `reprocess.ps1` to rebuild every derived topic from the raw recording
- Flink checkpoints stored on disk instead of in memory

### v0.8.0 - 18 December 2026
- **Event filters** by type in the sidebar
- Keyboard shortcuts: Escape closes the vessel panel, space and 1–3 control the replay
- Vessel panel shows heading, compass direction and a MarineTraffic link

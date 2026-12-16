<div align="center">
   <img width="200" height="200" src="logo-remux-plus.png" alt="Remux Plus Logo">
</div>

<div align="center">
  <h1><b>Remux Plus</b></h1>
  <p><i>Enhanced self-hosted media server with a Jellyfin-compatible API, Watch Together, Chapters, and Viewing Stats</i></p>
</div>

---

**Remux Plus** is a personal fork of [lostb1t/remux](https://github.com/lostb1t/remux) paired with [remux-plus-client](https://github.com/legendary-cookie/remux-plus-client). It brings Stremio add-ons, local files, WebDAV sources, and torrents together behind a Jellyfin-compatible API written in Rust.

## What's New in Remux Plus

- **Watch History, Viewing Stats & Personalized Recommendations**
  - `GET /remux/users/{id}/history` — chronological per-user watch history with series/season/episode metadata, progress %, play count, pagination, and kind filters.
  - `GET /remux/users/{id}/stats` — real SQLite watch time, movies/episodes/tracks/plays, current & longest streaks, top genres, most-watched shows, and 14-day daily activity breakdown.
  - `GET /remux/users/{id}/recommendations` — personalized unwatched movie/series scoring based on watched + favorited genre affinity with audience-rating tie-breaker (excluding watched, favorited, and ignored items).
  - Strictly scoped to `self` or `admin` (403 Forbidden on cross-user access).
- **Native Watch Together / SyncPlay Rooms**
  Full Jellyfin-compatible `/SyncPlay/{List,New,Join,Leave,SetNewQueue,Ready,Unpause,Pause,Seek,Stop}` REST + WebSocket room engine with per-device `user_id:device_id` session keying and live elapsed-time projection.
- **Chapters API (`BaseItemDto.chapters`)**
  Populates `ChapterInfo` entries from media probe data on single-item and batched list endpoints whenever `Fields=Chapters` is requested.
- **SSRF-Hardened Remote Subtitle Persistence**
  Persists downloaded remote subtitles in SQLite (`POST /Items/{id}/RemoteSearch/Subtitles/{id}`) with public-destination DNS + redirect SSRF validation, 5 MiB size cap, item/user ownership checks, and automatic `PlaybackInfo` injection.

## Remux vs Remux Plus (Server)

| Capability | Upstream `remux` | `remux-plus` |
| --- | --- | --- |
| **Watch History API** | Not included | **`GET /remux/users/{id}/history`** — chronological history with series/season/episode metadata, progress %, play count, pagination, and kind filters |
| **Viewing Stats API** | Not included | **`GET /remux/users/{id}/stats`** — real SQLite watch time, movies/episodes/tracks/plays, current & longest streaks, top genres, most-watched shows, 14-day activity strip, timeframe filter |
| **Personalized Recommendations API** | Not included | **V2 SwiftRecs-inspired engine** (`GET /remux/users/{id}/recommendations[?mood=...]` & `/recommendations/shelves` + wired into standard Jellyfin **`/Movies/Recommendations`**): signed multi-signal taste profile (`-1..+1` incl. rewatches, series depth, favorites, early abandonment, ignores) + recency decay, cast/director/genre IDF similarity, Bayesian rating shrinkage, `ReadyToPlay` stream boost, diversity reranking, 8 Mood filters, and multi-row *"Because you liked…"* & *"Hidden Gems"* shelves |
| **Moonfin / Streamyfin / Wholphin Companion Compat** | Requires external C# Jellyfin plugins (incompatible with Rust server) | **Native built-in HTTP compatibility** for **Moonfin** (`/Moonfin/Ping`, `/Settings`, `/Settings/Resolved/{profile}`, `/Genres`, `/MediaBar`), **Streamyfin** (`/streamyfin/v1/config`, `/users/{id}/settings`, V2-powered `/streamyfin/v1/for-you`), and **Wholphin** (`/wholphin/public`, `/config`, `/homesettings`) with SQLite persistence, 128 KiB payload cap, and `self \|\| admin` auth |
| **Watch Together / SyncPlay** | Not included | **Full `/SyncPlay/*` REST + WebSocket room engine** (`List`, `New`, `Join`, `Leave`, `SetNewQueue`, `Ready`, `Pause`, `Unpause`, `Seek`, `Stop`) with per-device `user_id:device_id` session keying |
| **Chapters API** | `BaseItemDto.chapters` commented out (`None`) | **Populated `BaseItemDto.chapters` + `ChapterInfo`** from media probe data on single-item and batched list endpoints (`Fields=Chapters`) |
| **Remote Subtitle Download** | `POST /Items/{id}/RemoteSearch/Subtitles/{id}` was a `204` no-op | **SSRF-hardened SQLite persistence** (public DNS + 5-hop redirect checks, 5 MiB cap, ownership checks), injected into `PlaybackInfo` and servable via `/Subtitles/{idx}/0/Stream.{vtt,ass}` |
| **Per-User Access Control** | Standard Jellyfin auth | Enforces strict `self || admin` (`403 Forbidden` on cross-user access) on all Remux Plus user endpoints |

---

## Features

- **Works with your Jellyfin clients**  
  Infuse, Swiftfin, Jellyfin for Android, and any other Jellyfin-compatible client works without changes.

- **Companion client and bundled web UI**  
  Designed for [remux-plus-client](https://github.com/legendary-cookie/remux-plus-client) (and compatible with upstream [remux-client](https://github.com/lostb1t/remux-client)). Also bundles the web UI directly.

- **Multiple content sources**  
  Stream from Stremio add-ons, local files, WebDAV servers, or torrents. Mix and match across a single library.

- **Built-in torrent streaming**  
  Stream directly from torrents without a separate client. No downloads required.

- **Independent music pipeline**  
  Music is not tied to Stremio and streams from its own sources, including remote ones.

- **Probe data for streams**  
  Audio and subtitle track selection works out of the box for streamed content. Track metadata is sourced from [RemuxDB](https://remuxdb.1632022.xyz) so clients see the same experience as local files.

- **Powerful library filtering**  
  Build libraries dynamically: filter by tags, catalogs, popularity, release year, and more. Exclude content per-user or scope libraries to specific audiences without duplicating sources.

- **Playback tracking**  
  Progress syncs across clients with continue watching support.

- **User management**  
  Import users and data from an existing Jellyfin server to get started quickly.

- **Desktop app**  
  Single install, no Docker or terminal required. The server runs in the background as a tray app.

- **Custom dashboard**  
  A built-in admin interface designed for this workflow.

- **IPTV Support**


## Quick Start

### Desktop

Download the latest release for your platform:

- [macOS (Apple Silicon)](https://github.com/lostb1t/remux/releases/latest/download/remux-desktop-macos-aarch64.dmg)
- [Linux (x86_64)](https://github.com/lostb1t/remux/releases/latest/download/remux-desktop-linux-x86_64.deb)
- [Windows (x86_64)](https://github.com/lostb1t/remux/releases/latest/download/remux-desktop-windows-x86_64.zip)

### Docker

```yml
version: "3"
services:
  remux:
    image: ghcr.io/lostb1t/remux:latest # or nightly
    ports:
      - "3000:3000"
    volumes:
      - /remux/data:/data
```

### Server logs

File logging is enabled by default and writes daily rolling logs under `<data_dir>/logs`. It retains at most five log files and removes files older than five days. **There is no per-file byte-size cap:** a single high-volume daily log can grow until the configured retention policy removes it or the underlying volume runs out of space; `log_file_max_files` limits file count, not size. Configure `log_file_enabled` (`LOG_FILE_ENABLED=false` to use stdout only), `log_dir` (`LOG_DIR` to move the files), `log_file_max_files` (`LOG_FILE_MAX_FILES`; `0` disables the count cap), and `log_file_retention_days` (`LOG_FILE_RETENTION_DAYS`; `0` disables age cleanup) through the normal Remux config system. If the directory is unavailable, Remux warns and continues with stdout logging.

The dashboard log endpoint requires an administrator session and redacts common credential-shaped values, but arbitrary log content can still contain sensitive information. Treat logs as sensitive and do not rely on redaction as a complete secret scanner.

### Anonymous analytics

At startup and then once a day, Remux sends anonymous analytics: a hash of the server's random id, the Remux version, the OS and CPU architecture, how many movies, series, audio tracks and live TV channels the library has, and whether RemuxDB is enabled. Nothing about users, titles or playback is sent. Set `ANALYTICS_ENABLED=false` to turn it off.

### Development

Install cargo make

```
cargo install --force cargo-make
```

Install the dioxus cli

```
cargo install dioxus-cli
```

Copy env example

```
cp .env.example .env
```

Build jellyfin web

```
cargo make jellyfin-web
```

run

```
cargo make dev
```

### ❤️ Upstream Credit & Support

Remux Plus is a personal fork of [lostb1t/remux](https://github.com/lostb1t/remux). Please support the upstream project:
- ⭐ **[Star upstream Remux](https://github.com/lostb1t/remux)** on GitHub.
- ☕ **Donate to upstream:** **[Ko-fi](https://ko-fi.com/lostb1t)**

### AI policy

> [!IMPORTANT]
> Use AI as much as you want, but understand every line, verify it works, communicate as a human, and disclose significant AI-generated contributions.

We welcome contributions created with the help of AI tools such as GitHub Copilot, Claude, ChatGPT, Cursor, and similar assistants. AI is a tool; contributors remain responsible for everything they submit.  

#### AI-assisted code is allowed

You may use AI to:

* Generate code
* Draft tests
* Research the codebase
* Suggest fixes and improvements
* Help write documentation

All contributions must still meet the project’s quality standards and pass review.  

#### You are responsible for your contributions

Before submitting a pull request, you must:

* Understand the code you are submitting
* Be able to explain why it works
* Test your changes
* Review and edit any AI-generated content

Do not submit code you do not understand.  

#### Communication must be human

When interacting with maintainers and reviewers:

* Write your own PR descriptions
* Write your own review responses
* Be prepared to discuss your changes

AI may help you draft a response, but maintainers expect to communicate with the contributor, not an AI assistant.  

#### Disclose when AI was used

If AI was used to generate a significant portion of an issue, PR, or the code it contains, please say so in the submission. A short note in the PR description is enough — for example, "The initial implementation was drafted with Claude and then reviewed and edited by me."

Issues and pull requests that appear to be AI-generated but do not disclose it may be closed without review. Contributors who repeatedly submit undisclosed AI content, or who ignore this policy, may be blocked from contributing.

### Keep It Human

We're grateful for all genuine contributions, whether AI-assisted or not. The key is human oversight and understanding. Thank you for helping keep Actual focused on what matter

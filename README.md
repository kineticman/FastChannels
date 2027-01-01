# FastChannels

One live-TV lineup from everything you can watch: free streaming services, the cable networks your TV provider includes, the subscriptions you already pay for, and your own tuner or playlists. FastChannels gathers the channels and their guide data and serves them as M3U playlists and XMLTV guides for Channels DVR, Jellyfin, Emby, TiviMate or any other IPTV player.

It started as a FAST (free ad-supported TV) aggregator, which is where the name comes from, and grew from there.

FastChannels is a free personal project and isn't affiliated with any of the services it works with. See the [Disclaimer](#disclaimer).

## Sources

Sources are grouped the same way as on the **Sources** page. A handful of free sources are on out of the box; the rest are one switch away. See [Source Notes](#source-notes) for sign-in and playback details on each.

| Group | Sources |
|-------|---------|
| **Free** | The Roku Channel, Samsung TV Plus, Plex, Xumo Play, LG Channels, Vizio WatchFree+, TCL TV+, Whale TV+, STIRR, FreeLiveSports, Pluto TV, Sling Freestream, Local Now, Vidaa Free TV, ViX, Zeam |
| **Direct from Networks** (free) | **Free Networks** (over 60 networks that stream on their own sites: DW, NHK, Al Jazeera, Bloomberg, CBS News, NewsNation, WGN+, KTLA+, PIX11+, CGTN, Yahoo, The CW's FAST lineup, OG Network, Cineverse, Heartland+, Shout! TV, Red Bull TV, sports.tv, the Olympic Channel, TrillerTV, TNA, HSN, QVC, Adult Swim, Bally Sports Live, Hallmark, Fuse+ and more), **Free Events** (PWHL, World Surf League, World Athletics, NASA, Red Bull TV, Hudl conferences and more), Gray Local News, NCAA, Northeast Sports Network, PBS, C-SPAN |
| **Free with an account** | Tubi, Amazon Prime Free Channels, FreeCast |
| **Subscription** | DirecTV Stream, Spectrum, Hulu + Live TV, YouTube TV, Peacock, Fubo, Philo, Frndly TV, ESPN, NFL, CBS, MLB, FOX One, Paramount+, HBO Max, Amazon Sports, B1G+ |
| **TV provider** (TV Everywhere) | Sign in with your cable or streaming provider: A+E Networks, AMC Networks, SundanceTV, CNN, C-SPAN, DAZN (YES, MSG), Discovery, Disney (ABC, FX, Nat Geo, Disney Channel), FOX, NBCUniversal, Versant (USA, E!, Syfy, CNBC, MS NOW, Golf), Warner Bros. Discovery (TBS, TNT, truTV, TCM), Univision, Tennis Channel, Newsmax, NESN, SportsNet Pittsburgh, Monumental Sports, Altitude, MyOutdoorTV, REELZ, beIN SPORTS (NESN, SportsNet Pittsburgh, Monumental, Altitude, Tennis Channel and beIN SPORTS also take a direct subscription instead of a provider) |
| **Local** | Your HDHomeRun tuner |
| **Custom** | Any HLS stream by URL, or your own M3U playlists with their XMLTV guides, plus up to 3 extra guides per playlist |

## What it does

- **Feeds**: named, filtered slices of your channels (by source, category, language, Gracenote coverage or hand-picked), each with stable M3U and EPG URLs and one-click **Add to Channels DVR**.
- **Fresh streams**: playlist entries point at FastChannels, which resolves a live stream URL each time a channel is tuned, so nothing goes stale.
- **DRM playback**: Widevine-protected channels play through a real DRM bridge (your choice of [Built-in Capture](#built-in-capture-beta), FastChannels' own Fire TV / Android TV player app, browser-based [PrismCast](https://github.com/hjdhjd/prismcast), or [Charon](docs/charon.md) on a Windows PC; [docs/bridge-methods.md](docs/bridge-methods.md) helps you pick) instead of being dropped.
- **Guide data**: each source's own guide, plus Gracenote station IDs (native or from a community map) for Channels DVR's guide.
- **Event channels**: ESPN+, NFL, CBS, Paramount+, Amazon Prime Video, HBO Max, MLB.TV, B1G+, NCAA championship and Northeast Sports Network games show up as temporary channels, titled with full team names, and leave when they're over.
- **Lineup cleanup**: Stream Audit flags dead and DRM channels, and the duplicate resolver picks one copy of a channel carried by several sources.

## One-click install (easiest)

If you use Channels DVR, [Project One-Click](https://community.getchannels.com/t/project-one-click-all-in-one-installations-of-docker-extensions-and-cdvr-custom-channels/39669)
in [OliveTin-for-Channels](https://community.getchannels.com/t/olivetin-for-channels-an-interface-for-misc-channels-dvr-scripts-tricks/37609),
a community project by bnhf, can install FastChannels for you. There's no
compose file to write or edit: pick your settings in the FastChannels action,
including GPU acceleration for [Built-in Capture](docs/builtin-capture.md), and
it creates the stack in Portainer. A new install can keep the defaults.

See [bnhf's FastChannels instructions](https://community.getchannels.com/t/fastchannels-fast-channels-aggregator-manager/45986/4253)
for the action and what each setting does. If you're already running
FastChannels, read the storage settings there first, so your existing data
volumes are reused.

Prefer to set it up yourself? Use one of the methods below.

## Deploy with Portainer

In Portainer, create a new stack and paste this:

```yaml
services:
  fastchannels:
    image: ghcr.io/kineticman/fastchannels:latest
    container_name: fastchannels
    ports:
      - 5523:5523
    volumes:
      - db_data:/data
      - adb_keys:/root/.android
    logging:
      driver: json-file
      options:
        max-size: "10m"
        max-file: "3"
    restart: unless-stopped

volumes:
  db_data:
  adb_keys:
```

- Deploy the stack.
- Open `http://<your-server>:5523/admin/`.
- To change a setting later (for example adding a GPU for
  [Built-in Capture](docs/builtin-capture.md#use-your-gpu)), open the stack,
  click **Editor**, make the change and click **Update the stack**. Your data
  stays in its volumes.
- On first boot, sources seed automatically and channels begin populating within a few minutes.
- If you want a specific published version, replace `:latest` with a version tag from the [Releases page](https://github.com/kineticman/FastChannels/releases).
- Keep the `/data` volume mount so the SQLite database survives container recreation.
- Keep the `/root/.android` volume mount too: it holds the ADB key the FastChannels Player bridge pairs with your Fire TV / Android TV device. Without it, every container recreate forces you to re-approve the authorization prompt on the TV. Harmless to leave in place even if you never use the bridge.
- The `logging:` lines cap Docker's log for this container at about 30 MB. Without them Docker keeps every log line until the container is recreated. If you set FastChannels up before this was added, add the lines to your compose file or stack and recreate the container (`docker compose up -d`, or **Update the stack** in Portainer). With `docker run`, add `--log-opt max-size=10m --log-opt max-file=3`.

## Deploy with Docker

We recommend Docker Compose with the published image. Optional settings, such
as a GPU for Built-in Capture, are a line or two in a file instead of flags you
have to remember. Make a folder, download the compose file into it and start it:

```bash
mkdir fastchannels && cd fastchannels
curl -o docker-compose.yml https://raw.githubusercontent.com/kineticman/FastChannels/main/docker-compose.ghcr.yml
docker compose up -d
```

Or use a single `docker run` command:

```bash
docker run -d \
  --name fastchannels \
  -p 5523:5523 \
  -v fastchannels_data:/data \
  -v fastchannels_adb:/root/.android \
  --log-opt max-size=10m --log-opt max-file=3 \
  --restart unless-stopped \
  ghcr.io/kineticman/fastchannels:latest
```

Either way, then open `http://localhost:5523/admin/`.

### Moving from `docker run` to Docker Compose

A compose file is your `docker run` command written down in a file. Switching
keeps all your channels, settings and sign-ins, as long as Compose uses the same
volumes.

1. Make a folder (for example `~/fastchannels`) and create `docker-compose.yml`
   in it. If you used the `docker run` command above, paste this:

   ```yaml
   services:
     fastchannels:
       image: ghcr.io/kineticman/fastchannels:latest
       container_name: fastchannels
       ports:
         - 5523:5523
       volumes:
         - fastchannels_data:/data
         - fastchannels_adb:/root/.android
       logging:
         driver: json-file
         options:
           max-size: "10m"
           max-file: "3"
       restart: unless-stopped

   volumes:
     fastchannels_data:
       external: true
     fastchannels_adb:
       external: true
   ```

   `external: true` tells Compose to use the volumes `docker run` already
   created. Without it, Compose makes new, empty ones and FastChannels starts
   from scratch. If your `-v` lines used different volume names, use yours. If
   they pointed at a folder on the host (`-v /some/path:/data`), put that path
   in the `volumes:` list under the service (`- /some/path:/data`) and leave out
   the `volumes:` section at the bottom. Copy any other `-p`, `-e` or `--device`
   flags you added the same way.
2. Remove the old container (your data is in the volumes, not the container),
   then start it with Compose from that folder:

   ```bash
   docker stop fastchannels && docker rm fastchannels
   docker compose up -d
   ```

3. From then on, update with `docker compose pull && docker compose up -d`
   from the same folder.

On Windows 11 without Docker Desktop, see [FastChannels on Windows 11](docs/FastChannels-Windows-11.md) (WSL Containers).

## Getting Started

After deploying, follow these steps to get a clean, working lineup:

**1. Let the scrapers run.**
On first boot all enabled sources scrape automatically. Give it a few minutes — channel counts on the dashboard will climb as each source finishes.

**2. Configure Settings.**
Go to **Admin → Settings** and set two things:
- **FastChannels Server URL** — the LAN address other devices use to reach this server (e.g. `http://192.168.1.50:5523`). Stream URLs in your M3U will use this address.
- **Channels DVR Server URL** — if you use Channels DVR, set this now so the one-click "Add to Channels DVR" button on the Feeds page works.

**3. Configure Sources.**
Go to **Admin → Sources**. Enable or disable sources to taste, and expand any source card to enter credentials. Changes take effect on the next scrape.

Only free sources that need nothing from you start enabled: The Roku Channel, Samsung TV Plus, Plex, Xumo Play, LG Channels, Vizio WatchFree+, TCL TV+, Whale TV+, STIRR and FreeLiveSports. Everything else ships **disabled** because it needs an account, a TV provider, a local device or a DRM bridge. Enable the ones you want and expand the card to sign in. Many sign-ins are a code or link you approve on your phone, so no password is stored. TV-provider sources share one sign-in from **Settings → TV Everywhere**. Note that **Tubi needs a free account** now. See [Source Notes](#source-notes) for per-source details.

**Lite and Advanced mode.** New installs start in **Lite** mode, which shows only the free sources. Subscription, TV Everywhere and DRM sources, the **Bridge** page and **Settings → TV Everywhere** are hidden until you switch to **Advanced** with the **Lite mode / Advanced mode** menu at the top right of every admin page (or **Settings → Interface**). The mode only changes what the admin UI shows: no source, channel, feed or playlist changes, and anything you already use stays visible in Lite. Existing installs start in Advanced mode when they update.

**4. Run Stream Audits.**
Once channels are populated, run a Stream Audit on each source that has an **Audit** button (see [Stream Audit](#stream-audit) below). This identifies dead and DRM-protected channels and disables them automatically — highly recommended before building your feeds.

**5. Clean up duplicates.**
If you have multiple sources enabled, you'll likely have the same channel appearing more than once. Go to **Admin → Channels**, filter by **Duplicates**, and click **⚡ Resolve Duplicates** to sort them out in bulk.

**6. Create your feeds.**
Go to **Admin → Feeds** and build filtered channel lists for your players (see [Feeds](#feeds) below).

## Admin UI

| URL | Description |
|-----|-------------|
| `/admin/` | Dashboard — source status, channel counts, feed links |
| `/admin/sources` | Enable/disable sources, run scrapes, configure credentials, add your own playlists |
| `/admin/channels` | Browse, enable/disable, inspect, and resolve duplicate channels |
| `/admin/feeds` | Create and manage named output feeds |
| `/admin/guide` | Preview the EPG grid as your players will see it |
| `/admin/settings` | Server URLs, Gracenote options, TV Everywhere sign-in, and system stats |
| `/admin/bridge` | DRM bridge setup (Advanced mode) — a **Which method?** picker, Built-in Capture, ah4c Capture, Single-port HDMI Capture, ADBTuner, external tuners, Charon, PrismCast, post-install healthcheck, tuner authorization checks |
| `/admin/logs` | Live log tail |
| `/admin/reports/channel-changes` | Inferred New / Now Inactive / At Risk channels (BETA) |
| `/admin/reports/station-availability` | Which sources carry each station, with status and resolution (BETA) |
| `/admin/help` | In-app help and source gotchas |

## Channels Page

The Channels page is where you fine-tune your lineup after scraping.

**Filtering** — ways to slice the list:
- Free-text search by channel name
- Filter by source, category, or language (with Free Networks selected, a Network dropdown narrows it to one network; "all matching" bulk actions stay inside it)
- Show only Enabled, Disabled, or All
- Filter by stream health (DRM only, Dead only, or clean only)
- Filter by Gracenote coverage (has it / missing it)
- Duplicates only — channels whose name appears in more than one source
- Events only, or everything but events (see [Event channels](#event-channels))

**Per-channel actions:**
- **Enable/Disable toggle** — removes a channel from M3U/EPG output without deleting it
- **Gracenote ID** — click any Gracenote field to edit it inline; auto-saves on tab-out. Useful if a channel is missing guide data and you know its station ID.
- **Preview (eye icon)** — shows current/next program info and an in-browser stream preview
- **Inspect (magnifying glass)** — does a live check of that one channel's stream: confirms it's Live, or tells you it's DRM, Dead, VOD, or not sending data. Useful for spot-checking without running a full audit.

**Bulk actions:** Check any rows (or use "select all") and a bulk action bar appears at the bottom — enable or disable everything selected at once.

**Duplicate resolution:** The Duplicates filter shows channels whose name appears in more than one source. Hit **⚡ Resolve Duplicates** to sort them out in bulk — it lets you drag-to-reorder sources by priority (recommending the one with the best Gracenote coverage), then keeps one copy of each channel and disables the rest (see [Duplicate resolution](#duplicate-resolution) for how it picks).

## Feeds

Feeds are the primary way to get output out of FastChannels. Each feed is a named, filtered slice of your channels with its own stable M3U and EPG URLs.

A built-in **Default** feed is created automatically and includes all enabled channels. Create additional feeds to build filtered outputs for specific players or purposes — by source, category, language, or a manually picked channel list.

```
/feeds/default/m3u
/feeds/default/epg.xml
/feeds/sports/m3u
/feeds/sports/epg.xml
/feeds/sports/m3u/gracenote    # Gracenote half of an older split feed (being retired)
/feeds/sports/m3u/mixed        # Channels DVR: Gracenote and XMLTV channels in one playlist
/feeds/sports/native/m3u       # every channel on the scraped guide, no Gracenote
/feeds/sports/native/epg.xml
```

**Which playlist to use:** a feed's plain `/m3u` (and the main `/m3u`) leaves out every channel that has a Gracenote ID. In Channels DVR, use `/m3u/mixed`. In Jellyfin, Emby, TiviMate and other players, use the feed's `/native/m3u` with `/native/epg.xml` to get every channel.

Native M3U playlists name their guide in the `#EXTM3U` header (`url-tvg` / `x-tvg-url`), so TiviMate and similar players load the EPG without a separate URL.

Feed outputs are cached and served from disk — fast for players polling on a schedule.

**Feed filter options:**
- **Sources** — only include channels from specific sources (e.g. Roku, Pluto, Plex). Click a source twice to leave it out instead, so channels it adds later stay out too
- **Categories** — filter by genre (News, Sports, Movies, etc.); click twice to leave one out
- **Languages** — filter by language code (e.g. `en`, `es`)
- **Gracenote** — only channels that have a matched Gracenote ID; great for a clean-EPG feed
- **Events** — only event channels, or none of them (see [Event channels](#event-channels)). **Sports** narrows the events to the sports you pick, while the other filters still choose the 24/7 channels; pinned channels always join
- **Channel type** — all channels, only bridge (DRM) channels, or only standard ones. A bridge-only feed picks up new DRM channels from any source on its own
- **Manual selection** — pick specific channels by hand for full control

As you set filters, the feed modal shows a live count of matching channels.

**Example feeds to get you started:**
- *Sports Only* — filter categories: Sports
- *English Only* — filter languages: en
- *Guide-Ready* — filter Gracenote: has (all channels have matched EPG data)
- *Pluto Everything* — filter sources: Pluto TV
- *Movies* — filter categories: Movies
- *Anime* — filter categories: Anime

**Other feed options:**
- **Starting number** — where this feed's channel numbers start. Each feed numbers its channels on its own, and a channel keeps its number in that feed. The built-in Default feed and the main `/m3u` playlists share one set of numbers (the ones on the Channels page), starting at 5000 on fresh installs. A locked number (🔒, set on the Channels page) sets the main numbers only: the Default feed and the `/m3u` playlists. Other feeds number that channel like any other. To set a channel's number in one feed, click its number in the feed's channel order and type one (e.g. ESPN 420 in a Sports feed): it's a **feed lock**, kept in that feed through renumbering, reordering, a new starting number and a provider number, and held for the channel while it's out of the feed, until you unlock it (✕). A feed can also list sources to number first (**Source order**): those sources get its lowest numbers, then the rest by source name, channels alphabetical within each. **Sort by category** numbers channels by category instead (A–Z, uncategorized last), then by name. Numbers stay put, so a new order applies to every channel when you renumber the feed.
- **Program posters** — the guide includes a poster for each program. If your player downloads and stores every one (Jellyfin can), turn off **Include program posters in the guide** under Settings → Feeds & Guide.
- **Add to Channels DVR** — registers the feed as a custom M3U source in Channels DVR with one click. Configure the DVR server URL in **Settings** first. Re-adding keeps settings you made in the DVR, such as a stream limit.
- **One mixed playlist**: each feed is a single playlist, added to Channels DVR as one source (needs Channels DVR 2026.08.25 or newer). Feeds still on separate standard and Gracenote playlists keep working and can be switched on the Feeds page; separate playlists are being retired, see [docs/gracenote-mixed-guide.md](docs/gracenote-mixed-guide.md).
- **Add Native to Channels DVR** — adds the feed's native output as its own source: every channel in the feed, all using FastChannels' scraped guide instead of Gracenote.
- **Add whole feed as one source** (Beta, mixed feeds with [ah4c](#fastchannels-player) or [Built-in Capture](#built-in-capture-beta)) — one Channels DVR source carrying the feed's regular channels and its bridged DRM channels. Each channel is routed when it's tuned, so it keeps its URL if it starts or stops needing the bridge.
- **Max Channels** — Channels DVR works best with 750 or fewer channels per source. The feed modal warns you if you're over.

### Using with Plex (unsupported)

Jellyfin, Emby, and Channels DVR accept a feed's M3U + EPG URLs directly — paste and go. Use the native pair for Jellyfin and Emby, and the mixed playlist for Channels DVR (see [Feeds](#feeds)). **Plex**
is the exception: its Live TV & DVR only ingests from HDHomeRun-style tuners, so it needs a bridge
(Channels DVR's Plex-tuner mode, or Threadfin) in front of FastChannels. It works but we **don't
officially support it** — if you have the choice, use one of the apps above instead. For power users
who want to make Plex work anyway, **[docs/plex.md](docs/plex.md)** covers both bridge paths.

### FastChannels Player

DRM channels that need real Widevine playback (Sling, PBS, Amazon Prime Free, Amazon Sports, Vidaa,
Philo, Roku, Fubo, DirecTV Stream, Spectrum, Hulu + Live TV, ESPN, Paramount+, HBO Max, ViX, and the NBCUniversal,
Versant, Disney, CNN, Tennis Channel, DAZN, NESN, SportsNet Pittsburgh, Monumental and
Altitude TV Everywhere sources) can be routed through a real Fire TV /
Android TV device running FastChannels' own player app, captured back off its HDMI
output and re-published as a normal channel — no browser/PrismCast bridge needed for
these sources. [ah4c](https://github.com/sullrich/ah4c) (recommended, several tuners at once) and
[ADBTuner](https://adbtuner.github.io/) (set up from the Bridge page) can manage the devices and encoders; when every ah4c tuner is busy, a tune can fall over to Built-in Capture. Not every
DRM source can ride this bridge. Hardware-and-software
setup, not a toggle: **[docs/fc-player-setup.md](docs/fc-player-setup.md)** is the
full walkthrough. Tuners that control their own devices without ADB (such as APITuner)
can use the Player through the **[external tuner API](docs/external-tuner-api.md)**.

The Bridge page's **audio** setting controls Dolby audio: *Auto* passes it through when the
HDMI device accepts it, *Decode to PCM* decodes it on the stick, and *Stereo* uses the channel's
stereo AAC track where there is one (DIRECTV, ESPN, CNN). Try PCM or Stereo if a capture card
clicks or drops out on Dolby channels.

A single capture device plays one channel at a time. To stop a second viewer or a
recording from retuning it — and to fall back to PrismCast when it's busy — set a stream
limit on the source in Channels DVR; see
[Stream limits and PrismCast fallback](docs/fc-player-setup.md#stream-limits-and-prismcast-fallback).

### Built-in Capture (beta)

No Android device or capture hardware? **Built-in Capture** plays DRM channels in a copy
of Google Chrome inside the FastChannels container and records them into a normal HLS
channel. Turn it on from the **Bridge** page; FastChannels downloads Chrome from Google
the first time. It needs a 64-bit Intel/AMD Linux server and uses roughly one to two CPU
cores per channel playing (less with an Intel or AMD GPU passed in). Amazon, CNN and HBO Max
play in SD. Full guide:
**[docs/builtin-capture.md](docs/builtin-capture.md)**.

Built-in Capture also plays [YouTube TV](#subscription) and can record an ordinary web page (a status board, a weather screen) as a [custom channel](#custom-channels).

Not sure which bridge to use? **[docs/bridge-methods.md](docs/bridge-methods.md)** compares them. On a Windows PC, **[Charon](docs/charon.md)** can do the encoding with Chrome's own hardware encoder.

On a Mac or an ARM machine, Built-in Capture is
[experimental and CPU-only](docs/builtin-capture.md#arm-and-mac). To use a Mac's
hardware encoder, see **[PrismCast on a Mac](docs/prismcast-mac.md)**.

## Configuration

Source credentials and options are configured on the **Sources** page — click into any source card to expand its settings. Changes take effect on the next scrape.

A few global defaults can optionally be set with environment variables (not required for a normal install):

```yaml
environment:
  PUBLIC_BASE_URL: "http://192.168.1.50:5523"         # LAN address other devices use to reach FastChannels
  CHANNELS_DVR_SERVER_URL: "http://192.168.1.60:8089" # Channels DVR server
```

Values saved in **Settings** override environment variables. If a DB value is cleared, FastChannels falls back to the environment variable.

### Admin login

An optional password for the admin UI and its API, under **Settings → Admin Access**. It's off until a password is saved. Playlists, guides, `/play`, `/watch`, images and the player heartbeat stay open so DVRs, IPTV players and the bridges keep working. If you forget the password, set `FC_AUTH_DISABLED=1` in the container's environment, restart, and set a new one.

## Architecture

### Proxy-based stream resolution

M3U entries point to a proxy endpoint rather than direct CDN URLs:

```
http://host:5523/play/{source}/{channel_id}.m3u8
```

At playback time the proxy resolves the stream by:
- Substituting URL macros (cache busters, device IDs, etc.) with fresh values
- Resolving HLS master playlists to the best-bandwidth variant
- Handling JWT auth (Pluto TV stitcher tokens, Sling bearer tokens, etc.)
- Issuing a `302` redirect to the final CDN URL

Streams never go stale — every play request gets a fresh URL.

### Output caching

M3U and EPG XML outputs are cached to disk and served as fast file reads. The cache is invalidated automatically after each scrape. Cold builds of the full EPG can take a few seconds; subsequent requests are near-instant.

Validate a saved XMLTV artifact against the upstream XMLTV DTD with `scripts/validate_xmltv.sh /path/to/epg.xml`. The Docker image includes `xmllint` via `libxml2-utils` for this check. Strict validation is expected to fail, because the output intentionally includes two elements that aren't in the DTD: `<series-id>`, which Channels DVR requires for stable series/recording-pass identity, and `<live/>` on event-channel programmes, which Channels DVR shows as a Live badge (widely used, though undocumented by Channels).

### Stream Audit

Most sources have an **Audit** button on the Sources page that runs a Stream Audit: it health-checks each channel's stream URL and automatically marks dead or DRM-protected channels inactive. Event channels are skipped unless you include them in the audit window. Some sources have no audit, including Custom Playlists. [Custom Channels](#custom-channels) has its own, more limited one.

Running a Stream Audit after your initial scrape is strongly recommended. It shows a live progress bar and a running count of DRM and dead channels found as it works through the list. Depending on channel count it may take several minutes.

Which sources tend to have the most DRM? Generally the ones carrying premium or cable content — Pluto TV, Sling Freestream, and Roku are the most common. Tubi, Samsung TV Plus, and Plex tend to be cleaner. Results vary by region, so running the audit on each source is the only way to know for sure.

After the audit completes, disabled channels are hidden from your feeds automatically.

### Channel Inspect

The **Inspect** button on the Channels page tests a single channel's full resolve/playback path. Useful for diagnosing dead manifests, VOD-only streams, DRM-protected streams, and resolver failures. Also shows stream variant stats (resolution, bitrate, codecs).

### Duplicate resolution

The **Resolve Duplicates** helper on the Channels page works on enabled channels with matching names across sources. It:

- prefers healthy channels over channels flagged `DRM`, `Dead`, or inactive
- between healthy matches, prefers one with a Gracenote ID, then fuller guide data, then your source priority
- disables the whole group if every duplicate is unhealthy

### Custom Channels

A built-in **Custom Channels** source lets you add any HLS/M3U8 stream by URL — a webcam, a personal re-stream, or anything else not covered by a scraper. Add channels from the Channels page; FastChannels auto-detects special stream types and handles polling and header quirks automatically. Custom channels are never auto-scraped. The source's own **Audit** checks direct stream links the way playback does; channels added from a page (YouTube, Twitch, a web player) are skipped, since they're detected afresh on every play, and it stays out of Audit All Sources. The **Channel Catalog** (Browse Catalog) lists ready-made channels to add, including community access channels.

With [Built-in Capture](#built-in-capture-beta) on, a custom channel can also be an ordinary **web page** (a status board, dashboard or info screen) recorded as a TV channel. It can press on-page buttons once loaded (for example a Start button) and, if the page needs it, run with WebGL. Loopback and this container's own addresses are refused; LAN addresses are allowed. See [Web pages as channels](docs/builtin-capture.md#web-pages-as-channels).

### Custom Playlists

Add your own M3U playlist, with its XMLTV guide if it has one, from **Sources → Custom Sources → + Add Playlist**. Each playlist becomes its own source: its channels and guide come out of your normal feeds, with channel numbers, categories, review and enable switches working as they do for built-in sources. Channels the guide doesn't cover get placeholder guide blocks, which you can turn off per playlist.

Each group in the playlist can have a rule for channels that drop out of it: **Linear** groups disable a missing channel after a set number of missed imports, and **Event** groups treat their channels as [event channels](#event-channels), hiding one as soon as it's missing and deleting it after a set number of misses.

FastChannels never connects to a playlist's streams itself, so it adds nothing to a provider's stream limit. That also means playlists have no Stream Audit, and streams that need special request headers may not play yet. Full guide: **[docs/custom-playlists.md](docs/custom-playlists.md)**.

### Event channels

Some sources carry one-off events rather than 24/7 channels. FastChannels adds each event as a temporary channel with its own guide entry and removes it automatically when it's over. Sources that produce them include:

- **ESPN** — opt-in ESPN+, ACC Extra, SEC Plus, ESPN Unlimited, ESPN on ABC, CW Sports and @ESPN events in the next 48 hours, filtered by sport and league on the ESPN source card. An event channel retires two hours after its scheduled end (leaving room for overtime) and is deleted a day later. Events dropped from ESPN's schedule, or excluded by your filter, leave the output right away.
- **NFL** — opt-in live games in the next 48 hours that your sign-in can play (in-market games through your TV provider or NFL+). Games carried on NFL Network stay on that channel. Same retire/delete timing as ESPN.
- **CBS** — opt-in CBS games in the next 48 hours from your local CBS station, through your TV provider. CBS Sports Network games stay on that channel. Same retire/delete timing as ESPN.
- **Paramount+** — live sports matches (UEFA, Serie A, EFL, UFC and more), each as its own channel, your local CBS station (24/7 with Premium, its NFL games with Essential), plus the 24/7 Paramount+ Channels (South Park, SpongeBob, CSI and more, and Showtime East/West with a Showtime plan) through a DRM bridge.
- **Amazon Sports** — live and upcoming Prime Video sports events your account can play, with Amazon's own start and end times.
- **HBO Max** — live sports events on HBO Max that your plan includes, in the next 48 hours, through a DRM bridge.
- **MLB** — live MLB.TV games your account can play, plus Mexican Pacific League games, named by matchup.
- **B1G+** — Big Ten Plus live events in the next two days, filtered by sport and school on the B1G+ source card.
- **NCAA** — NCAA championship games (mostly DII and DIII) live now or starting within 48 hours, filtered by sport and division on the NCAA source card.
- **Northeast Sports Network** — free New England college and high-school games (NESCAC, NEWMAC, CNE, NEPSAC and more) live now or starting within 48 hours, filtered by sport and school on the source card.
- **Free Events** — free live events from PWHL, NASA, World Surf League, World Athletics, Red Bull TV, Hudl TV conferences and more, picked by network on the source card.
- **Custom playlists** — any group set to **Event** (see [Custom Playlists](#custom-playlists)).

Each event channel carries a sport and league, which feeds and the Channels page can filter on. Game titles use full team names ("NBA: Boston Celtics at New York Knicks") so DVR passes can match a team; ESPN supplies its own, and CBS, Paramount+ and Amazon games are matched against ESPN's public scoreboard. Event channels are marked with a calendar icon on the Channels and Guide pages. Channels, Guide and feed filters can show events only or leave them out. A channel you disable yourself stays disabled; FastChannels only brings back events it hid automatically. New event channels skip the new-channel review queue, even on sources set to review, so a game isn't over before it's approved; turn off **Event channels skip review** in Settings → Feeds & Guide to review them like other channels.

### HDHomeRun

If you run an HDHomeRun network tuner, enable the **HDHomeRun** source and point it at the device's LAN address (its `discover.json` BaseURL). For more than one tuner, add each under **Device addresses**: the first keeps its channel IDs and each other device's channels get their own IDs, guide and tag, so an IP change only needs the address updated. FastChannels pulls the lineup and the device's Gracenote-sourced XMLTV guide, and proxies the tuner streams alongside your FAST channels. Note that tuner streams are MPEG-2/AC-3 — fine for Channels DVR, but browser and mobile playback need transcoding; HDHomeRun EXTEND models can transcode in hardware via the **Transcode profile** option.

### Gracenote

Gracenote station IDs link channels to Channels DVR's guide database for rich EPG matching. Each channel has one of three modes:

- **Auto** — a scraper or the community CSV assigns the ID automatically when available (e.g. Pluto's native station IDs)
- **Manual** — you set the ID yourself; a scrape never overwrites it
- **Off** — the channel is excluded from Gracenote routing entirely

A feed's `/m3u/mixed` playlist carries these Gracenote IDs to Channels DVR (2026.08.25 or newer); the separate `/m3u/gracenote` playlists are [being retired](docs/gracenote-mixed-guide.md). A curated community CSV fills in IDs for sources that don't expose native ones; configure or browse it from **Settings**.

### Channel flags

- **`is_active`** — set by the scraper; means the channel still exists upstream. Updated automatically on re-scrape.
- **`is_enabled`** — set by you; means include this channel in M3U/EPG output. Survives re-scrapes.

Disabling a source deletes all its channels from the DB. Re-enabling and running a scrape restores them.

## Source Notes

"Default off" sources are seeded disabled. Enable them on the Sources page.

### Free

| Source | Auth | Notes |
|--------|------|-------|
| The Roku Channel | None | Session cookie auth, HLS variant selection; Cloudflare-sensitive, so avoid hammering if you get 403s |
| Samsung TV Plus | None | Channel data and EPG via [Matt Huisman's public mirror](https://github.com/matthuisman/samsung-tvplus-for-channels). Region configurable (default: `us`) |
| Plex | None | Session cookie auth |
| Xumo Play | None | Public API |
| LG Channels | None | Country configurable (default: `US`) |
| Vizio WatchFree+ | None | Public API; clear HLS |
| TCL TV+ | None | Country configurable (default: `US`) |
| Whale TV+ | None | Public API |
| STIRR | None | Public API |
| FreeLiveSports | None | Public API |
| Pluto TV | None (login optional) | **Default off.** Works anonymously out of the box; signing in with a Pluto account is optional; per-country feeds; configurable session pool (default 10); JWT stitcher auth. **Route playlists through FastChannels** (off by default) fetches the playlists with the channel's region so viewers outside that region get real ads instead of Pluto's error slate |
| Sling Freestream | Optional (paid) | **Default off.** Two modes: Freestream-only (free, anonymous) or a paid Sling account for premium channels; streams are DRM-only for generic IPTV clients |
| Local Now | None | **Default off.** Public API |
| Vidaa Free TV | None | **Default off.** Free, unauthenticated; most channels are clear HLS but some are Widevine DRM, played through the DRM bridge |
| PBS | None (ZIP code optional) | **Default off.** Auto-locates your local station plus a curated set of national/secondary feeds (World, Create, NHK, FNX); add more ZIP codes for additional clear feeds. Stations that require DRM are served through an opt-in bridge feed |
| C-SPAN | None | **Default off.** Free congressional/public-affairs event streams (floor sessions, hearings, Washington Journal). The 24/7 C-SPAN 1/2/3 networks are a separate [TV provider](#tv-provider-tv-everywhere) source |
| ViX | None | **Default off.** About 80 free Spanish-language channels (N+ Univision news, telenovelas, movies, comedy, sports). Nearly all are Widevine DRM, so they play through the DRM bridge |
| Zeam | None | **Default off.** Syncbak's free local-news and FAST service (formerly VUit): about 400 channels across every market. Clear HLS |
| Free Networks | None | **Default off.** Over 90 networks that stream free on their own websites: news (DW, Al Jazeera, TRT, NHK, Arirang, Bloomberg, CBS News, CGTN in six languages, Yahoo Finance, Scripps, Newsmax, NewsNation, WGN+, KTLA+, PIX11+, Sky News, KSL and more), faith (EWTN, TBN, CBN, 3ABN), shopping (HSN, QVC), Sinclair's diginets, The CW's FAST lineup, A+E's FAST channels, OG Network (and its partner apps TrueTVplus and Flou TV), Cineverse (with RetroCrush and JoySauce), BeOND TV, Mansa TV, FreeTV (12 Spanish channels), i24NEWS, NWSL+ 24/7, Tastemade, Outside TV, Heartland+ (about 40 channels, including Stingray's), Shout! TV (MST3K, Johnny Carson, Carol Burnett and more), TrillerTV, Bowling TV, Watch AEW, sports.tv (33 sports channels and 32 local news stations), Amasian (41 channels), Red Bull TV's nine channels, the Olympic Channel, TNA Wrestling 24/7 and TNA en Español, Cowboy+ Sports, Yahoo Sports, Fuse+ (8 channels), Free Movies Plus (53), KidsFlix, GoTraveler, Glewed TV (10), Toon Goggles (17 kids' channels, including ducktv, ZooMoo and Baby Einstein), Kartoon Channel!, Revry (2), Animation+, Creator TV, The Daily Wire TV, Real America's Voice, Salem News Channel, The Young Turks, NHL's free channel, Fubo Sports Network, SLVR, Field & Stream TV, PowerNation, At Home with Family Handyman, CraftsyTV, Porchlight, The Pet Collective, FEVA TV, NASA's ISS streams and NASASpaceflight's pad cameras, VSiN, SHIFT TV and BEATMAG, JTV, CBS's free Judge Judy, Hot Bench and Car Chase channels, Adult Swim's 24/7 marathon streams, Bally Sports Live and Hallmark's Non-Stop channels. Adult Swim, Bally Sports Live and Hallmark used to be separate sources; upgrading moves their channels into Free Networks with the same channel ids, numbers, settings, play URLs and feed selections. Channels already carried by another network are mostly skipped (BeOND lists all of its own), and each network can be switched off on the source card. Networks added in an update start out off and are marked **New** in that list, so tick the ones you want. Each network is fetched separately, so one outage doesn't affect the others |
| Free Events | None | **Default off.** Free live events as [event channels](#event-channels), with a tick box per network: PWHL, NASA+, NASA, NASASpaceflight, World Surf League, World Athletics, Bassmaster, SWAC TV, Major League Table Tennis, Red Bull TV, and 35 college, high-school and summer conferences on Hudl TV (these start unticked; pay-per-view games are left out) |
| Gray Local News | None | **Default off.** Gray Media's local TV station streams: pick stations from 112 markets on the source card, and each adds its newscast, 24/7 weather and breaking-news channels. InvestigateTV and Local News Live are always included. Clear HLS |
| NCAA | None | **Default off.** NCAA.com's 16 always-on 24/7 sport channels, plus championship games as [event channels](#event-channels), filtered by sport and division. Clear HLS |
| Northeast Sports Network | None | **Default off.** Free live New England college and high-school games from nsnsports.net as [event channels](#event-channels), filtered by sport and school. Pay-per-view games are left out. Clear HLS |

### Free with an account

| Source | Auth | Notes |
|--------|------|-------|
| Tubi TV | Email/password required | **Default off.** Tubi no longer exposes its channel list to signed-out requests; a free Tubi account is required for channel discovery |
| Amazon Prime Free | Optional cookie header | **Default off.** Streams are DRM-only and play through the DRM bridge |
| FreeCast | Email/password required | **Default off.** Free account at watch.freecast.com required for playback |

### Subscription

| Source | Auth | Notes |
|--------|------|-------|
| DirecTV Stream | Sign-in code or email/password | **Default off.** **Sign in with a code** (approve a link in your own browser, no password stored) or with email/password. Streams are DRM-only, with browser playback via Widevine and M3U playback via the DRM bridge |
| Hulu + Live TV (Beta) | Hulu code | **Default off.** The full Hulu + Live TV lineup, including your local stations (set your ZIP on the card, or leave it blank to use this server's location), with a 3-day guide. Sign in with a code entered at hulu.com/activate; the one Hulu link is shared with TV Everywhere and CBS. Every channel is DRM and plays only through a DRM bridge. Part-time channels (Adult Swim) show as Off Air outside their hours |
| Spectrum | Browser sign-in | **Default off.** Spectrum TV subscription. Click **Sign in to Spectrum** on the source card: a real browser session opens in an admin-UI modal. Streams are DRM-only and play through the DRM bridge |
| Fubo TV | Email/password required | **Default off.** Mostly clear FAST channels; a paid account unlocks ~835 subscription channels, some of which are Widevine DRM and play through the DRM bridge |
| Philo | Email (passwordless code) | **Default off.** Sign-in sends a one-time code by email/text, no password. Streams are DRM-only and play through the DRM bridge |
| Frndly TV | Email/password required | **Default off.** Paid subscription required |
| ESPN | ESPN account and/or TV provider | **Default off.** ESPN, ESPN2, ESPNU, ESPNews, ESPN Deportes, SEC Network and ACC Network through your TV provider or an ESPN Unlimited plan; NFL Network and MLB Network need an ESPN plan. Plain ESPN+ adds events only. Optional ESPN+, ACC Extra, SEC Plus, ESPN Unlimited, ESPN on ABC, CW Sports and @ESPN [event channels](#event-channels). Playback uses the DRM bridge |
| NFL | None for NFL Channel; TV provider and/or NFL account for the rest | **Default off.** NFL Channel plays without signing in. A TV-provider or NFL+ sign-in (a code entered at nfl.com/activate) adds NFL Network, RedZone where your package or NFL+ Premium includes it, and optional live-game [event channels](#event-channels). Clear HLS, no DRM bridge |
| CBS | None for HQ/Golazo/Champions League/NFL Channel; TV provider for the rest | **Default off.** CBS Sports HQ, Golazo, the Champions League channel and NFL Channel play without signing in. A TV-provider sign-in (a code entered at cbssports.com/androidtv/activate, lasts about 90 days; if your provider is Hulu, pick it on the source card and use a hulu.com/activate code instead) adds your local CBS station, CBS Sports Network and optional CBS game [event channels](#event-channels), if your package includes them. Clear HLS, no DRM bridge |
| MLB | MLB account | **Default off.** Sign in with a code entered at ids.mlb.com/activate. Adds MLB Network when your account has it (MLB.TV, MLB+, or a TV provider linked at mlb.com), with about two weeks of guide, and live MLB.TV games as [event channels](#event-channels). Clear HLS up to 1080p60, no DRM bridge |
| FOX One | FOX One subscription or TV provider (optional) | **Default off.** FOX Sports direct-subscription streaming; free content works anonymously. Paid FOX Sports channels need either your own FOX One subscription (sign in with a code entered at go.fox.com) or a linked TV provider |
| Peacock | Peacock account | **Default off.** Peacock's live channels and live sports events, as [event channels](#event-channels), with a sport/league filter. Sign in with a one-time code emailed to you, no password. DRM bridge |
| YouTube TV | Signed in on a capture tuner | **Default off.** Your own YouTube TV lineup and guide, played only through [Built-in Capture](#built-in-capture-beta). Sign in on the source card; FastChannels stores no YouTube TV password or token, and one sign-in is shared by every capture tuner. **Channels at once** on the card (default 3, YouTube TV's base plan) caps simultaneous streams. Event feeds such as ESPN and NBCSN extras reuse a small pool of channels |
| Paramount+ | Paramount+ account | **Default off.** Live sports matches (UEFA, Serie A, EFL, UFC and more) as [event channels](#event-channels), clear HLS that plays anywhere. Adds your local CBS station (picked from the server's location): 24/7 with Premium, or each NFL game as an event channel with Essential. Also adds the 24/7 Paramount+ Channels (South Park, SpongeBob, Paw Patrol, CSI, Star Trek and more; Showtime East/West when your plan includes Showtime), which are Widevine and play only through a DRM bridge. Each group has its own toggle on the source card. Sign in with a code entered at paramountplus.com/activate/androidtv. If you get Paramount+ through your TV provider, connect the provider to your Paramount+ account first (Account → TV Provider on paramountplus.com) |
| HBO Max (Beta) | HBO Max account | **Default off.** Live sports events your plan includes, as [event channels](#event-channels). Save your HBO Max email and password on the source card and sign in: FastChannels runs the browser sign-in for you (or paste the `st` cookie from a signed-in browser). The session lasts a long time, so sign-in is rare. DRM bridge |
| Amazon Sports (Beta) | Amazon Prime Free's sign-in | **Default off.** Live and upcoming Prime Video sports events your account can play, as [event channels](#event-channels). No sign-in of its own: it uses the Amazon Prime Free source's (that source doesn't need to be on). DRM bridge |
| B1G+ | B1G+ account | **Default off.** Big Ten Plus live events as [event channels](#event-channels), with sport and school filters. Sign in with a code entered at bigtenplus.com/code. Clear HLS, no DRM bridge |

- **Roku**: Cloudflare rate-limiting can cause occasional 403 errors during scraping or playback. If this happens, wait a few minutes before retrying; repeated attempts make it worse. Some channels also expose sparse future guide data, so short EPG windows are expected on those channels.
- **Amazon Prime Free**: without a valid cookie header, channel discovery pagination is limited.
- **Sling Freestream**: streams are DRM-only for generic IPTV clients. Toggle on "Paid Sling account (premium channels)" to add premium channels. Off = Freestream-only (free, anonymous; no sign-in, no browser).
  - To sign in, save your email/password in the source config, then click **Sign in to Sling**. Sling's sign-in page opens in an admin-UI modal with your saved credentials filled in; if Sling shows a captcha, solve it there. FastChannels saves the session once you're signed in, with no token pasting needed.
- **Samsung TV Plus**: EPG covers approximately the current day. All credit for the data to [Matt Huisman](https://github.com/matthuisman/samsung-tvplus-for-channels).
- **DirecTV Stream / Sling**: both source cards have an **Exclude FAST channels** toggle to leave out free, ad-supported channels. Saving a change to this toggle on an enabled source queues a full scrape. That scrape marks excluded channels inactive without waiting for the normal miss-threshold grace period, while retaining their saved settings.
- **DirecTV Stream**: resolves Gracenote IDs from its own API first (the `externalListingId` DirecTV attaches to each channel), with community-map fallback; an HD channel with no ID of its own falls back to its SD twin's. Filters out non-streamable satellite-only lineup entries.
- **DirecTV Stream — Use DirecTV channel numbers**: off by default. On, DirecTV channels are numbered in M3U output exactly as DirecTV numbers them (ESPN 206, CNN 202, ...) instead of getting an app-assigned number, so a DVR guide matches the DirecTV guide. Feeds that share one DirecTV number get subchannel suffixes: the main feed keeps the bare number, "... Alternate" feeds get sequential `.1`, `.2`, and feeds named with their own index ("WNBA on ION 2", "Big Ten Network Overflow 3") get that index (`305.2`, `610.3`). On satellite lineups the SD copy of an HD channel is left out so the pair does not claim the same number. Other sources are automatically numbered around the DirecTV numbers; a channel you have locked (🔒) keeps its number, and any clash shows up as a channel-number overlap warning. Changing the toggle queues a channel refresh.

### TV provider (TV Everywhere)

These sources sign in through your cable or streaming provider (MVPD) rather than a per-source login, and are listed only in Advanced mode (new installs start in Lite; switch with the **Lite mode / Advanced mode** menu at the top right). Go to **Settings → TV Everywhere**, pick your provider, and sign in, either in a real browser session that opens in an admin-UI modal or by opening a link on your phone. **Sign in to all** repeats that for every TV-provider network in one pass, with a short pause between each to avoid tripping your provider's rate limiting.

If one source should sign in with a different TV provider than the rest, choose **A different sign-in, just for this source** on that source's card. It then signs in each of its networks by a link you open on your phone, independently of the shared login.

| Source | Channels | Notes |
|--------|----------|-------|
| A+E Networks TVE | A&E, Lifetime, History, FYI and sister networks | **Default off.** No DRM bridge needed |
| AMC Networks TVE | AMC, BBC America, IFC, WE tv | **Default off.** No DRM bridge needed |
| SundanceTV | SundanceTV (24/7) | **Default off.** Needs a Sundance account as well as your provider. Clear HLS, no DRM bridge |
| beIN SPORTS CONNECT | beIN SPORTS and beIN SPORTS XTRA, each in English and Spanish, plus live match events (next 48 hours) | **Default off.** Signed in with a phone link, or a direct beIN SPORTS CONNECT subscription instead of a provider. Clear HLS, no DRM bridge |
| CNN TVE | CNN, CNN International, HLN | **Default off.** One sign-in covers all three. DRM bridge |
| C-SPAN TVE | C-SPAN, C-SPAN2, C-SPAN3 (24/7) | **Default off.** Clear HLS, no DRM bridge |
| DAZN | DAZN 1, Rally TV, Red Bull TV, Unbeaten, Fubo Sports; YES and MSG | **Default off.** The free channels need a free DAZN account (signed in with a phone link); YES and MSG need a provider that carries them. DRM bridge |
| Discovery TVE | Discovery, HGTV, Food Network, TLC and sister networks | **Default off.** No DRM bridge needed |
| Disney TVE | Your local ABC station, Freeform, FX, FXX, FXM, Nat Geo, Nat Geo Wild, Disney Channel, Disney Junior, Disney XD; free ABC News Live | **Default off.** Two provider sign-ins (ABC/FX/Nat Geo and the Disney channels). DRM bridge |
| FOX TVE | FOX broadcast plus FS1/FS2 | **Default off.** No DRM bridge needed |
| NBCUniversal TVE | Local NBC/Telemundo affiliate (auto-detected by IP, overridable), Bravo, NBC News NOW, NBC Sports Now, Telemundo and Universo channels; NBC Sports Bay Area, Boston, California and Philadelphia in their markets | **Default off.** DRM bridge |
| Versant TVE | USA, E!, Syfy, Oxygen (East and West), CNBC, MS NOW, Golf Channel | **Default off.** One sign-in covers all 11. MS NOW can also use an MS NOW Membership (email and password on the source card) while the other channels keep the TV provider. DRM bridge |
| Warner Bros. Discovery TVE | TBS, TNT, truTV, TCM East/West | **Default off.** Clear HLS, no DRM bridge |
| Univision TVE | Univision, UniMás, Galavisión (East and West), TUDN; free N+ Univision 24/7, Zona TUDN, Canal ViX | **Default off.** Clear HLS, no DRM bridge |
| Tennis Channel TVE | Tennis Channel; free Tennis Channel 2 and Pickleball TV | **Default off.** Tennis Channel needs your provider, or a direct Tennis Channel subscription instead (Beta: email and password on the source card). DRM bridge; the free channels need no sign-in |
| Newsmax TVE | Newsmax | **Default off.** Signed in with a phone link. Clear HLS, no DRM bridge |
| NESN TVE (Beta) | NESN, NESN Plus | **Default off.** New England providers only. Needs a NESN account (signed in with an emailed code) as well as your provider, or a direct NESN 360 subscription instead of a provider. DRM bridge |
| SportsNet Pittsburgh TVE | SportsNet Pittsburgh, SNP+ | **Default off.** Needs an SNP account as well as your provider, or a direct SNP subscription instead of a provider. DRM bridge |
| Monumental Sports TVE | Monumental Sports Network, MNMT2 | **Default off.** In-market providers only. Needs a free Monumental account as well as your provider, or a direct Monumental subscription instead of a provider. DRM bridge |
| Altitude TVE | Altitude Sports | **Default off.** Rocky Mountain providers only. Needs a free Altitude account as well as your provider, or a direct Altitude+ subscription instead of a provider. DRM bridge |
| MyOutdoorTV TVE | WhitetailStream, Seasons, HuntStream, The Bass Channel | **Default off.** Needs a free MyOutdoorTV account as well as your provider. Clear HLS, no DRM bridge |
| REELZ | REELZ | **Default off.** Its own sign-in, not the shared one: click Set up on the source card, open the link (or scan the QR code), enter the code and sign in with your TV provider. REELZ+ subscribers can use email and password instead. Clear HLS |

"DRM bridge" means PrismCast, [Built-in Capture](#built-in-capture-beta) or [FastChannels Player](#fastchannels-player). The sign-in has been verified with **Cox**, **Spectrum**, **Sling TV**, **Xfinity/Comcast** and **Hulu + Live TV** (one Hulu code at hulu.com/activate signs in every network, and Discovery renews it on its own). Adobe Pass lists many more providers, but not every provider carries every network, and some may fail to sign in.

### Local and Custom

| Source | Auth | Notes |
|--------|------|-------|
| HDHomeRun | Device address | **Default off.** Your own LAN tuner; optional hardware transcode (EXTEND models). See [HDHomeRun](#hdhomerun) |
| Custom Channels | None | User-added HLS/M3U8 streams; never auto-scraped. See [Custom Channels](#custom-channels) |
| Custom Playlists | None | Your own M3U + XMLTV, one source per playlist. See [Custom Playlists](#custom-playlists) |

## Advanced

These settings are only needed in unusual setups and should be left at their defaults for most installs.

### EPG scrape timeout (`SCRAPE_EPG_TIMEOUT`)

FastChannels limits how long the EPG fetch phase can run per source. The default is **900 seconds**, which covers all known sources including per-channel-per-day scrapers like Plex and TCL with multiple days of guide data.

If you're routing traffic through a VPN or have high-latency network conditions and a source's EPG scrape is timing out (you'll see `epg phase timed out` in the logs), you can raise this ceiling:

```yaml
# docker-compose.yml
services:
  fastchannels:
    environment:
      SCRAPE_EPG_TIMEOUT: "1800"
```

The value is in seconds and applies to all sources. It can raise a source's limit but never lower it: a source with a longer built-in limit (Vidaa, custom playlists) keeps it.

## Disclaimer

- FastChannels is a free hobby project for personal, non-commercial use at home. It isn't sold, and it doesn't take donations or sponsorships.
- It isn't affiliated with, endorsed by or sponsored by any of the streaming services, networks, TV providers or apps named here. Their names and logos belong to their owners and are only used to say what FastChannels works with.
- FastChannels doesn't host, sell or provide any channels or subscriptions. Streams come from the services themselves, and sources that need an account or a TV provider only work with your own.
- You're responsible for how you use it, including following the law where you live and the terms of the services you sign in to. Please don't use it to share accounts, resell streams or show them publicly.
- It's provided as is, with no warranty. Services change often, and any source can stop working at any time.

## License

FastChannels' source is available under the [PolyForm Noncommercial License 1.0.0](LICENSE). You can use, change and share it for noncommercial purposes. Commercial use, including bundling it with a paid product, needs permission first.

Some parts were written by other contributors, who keep the rights to their own code. Code from other projects keeps its own license, listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

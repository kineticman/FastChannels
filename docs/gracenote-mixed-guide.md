# One playlist per feed

Since **FastChannels 6.6.0**, each feed has one playlist and one guide, and
they hold every channel. The separate Gracenote playlists and the native
outputs are gone.

| Use | For |
| --- | --- |
| `/feeds/<name>/m3u` + `/feeds/<name>/epg.xml` | every app: Channels DVR, Jellyfin, Emby, TiviMate, Plex bridges |
| `/m3u` + `/epg.xml` | the same for all your enabled channels |
| `/feeds/<name>/m3u/capture`, `/m3u/prismcast`, `/m3u/charon`, `/m3u/fc-player/...` | DRM channels through a [bridge](bridge-methods.md), added alongside the regular playlist |

Tracking issue: [#122](https://github.com/kineticman/FastChannels/issues/122).

## How does the guide work now?

- `epg.xml` has programmes for every channel.
- A channel with a Gracenote ID also carries that ID in the playlist.
- **Channels DVR** (2026.08.25 or newer) uses Gracenote for the channels that
  have an ID and `epg.xml` for the rest, all in one source. This is the
  **Use Gracenote IDs from M3U** setting on the source. The **Add to Channels
  DVR** button turns it on.
- **Every other app** uses `epg.xml` and ignores the IDs.

## What happens when I update?

FastChannels switches every feed to one playlist by itself. Channel numbers
stay the same. Old URLs keep working:

| Old URL | Now |
| --- | --- |
| `.../m3u/mixed` | the same playlist as `.../m3u` |
| `.../m3u/gracenote` | empty once the same app has read the playlist without `/gracenote`; see below |
| `/feeds/<name>/native/epg.xml` | the feed's `epg.xml` |
| `/feeds/<name>/native/m3u` | the feed's playlist without Gracenote IDs and channel descriptions |

The first request for each playlist and guide after the update can take up to
a minute, because FastChannels builds it fresh.

## I already used one mixed playlist. Do I need to do anything?

No.

## I had separate standard and Gracenote sources in Channels DVR

What happens if you do nothing:

1. Channels DVR re-reads its sources about once a day. The standard source
   then gets every channel of the feed, the Gracenote ones included.
2. After that, the old Gracenote source reads as empty, so its channels aren't
   listed twice.

What to do:

1. Update Channels DVR to 2026.08.25 or newer if it's older.
2. On the **Feeds** page, click **Add to Channels DVR** in each section you
   use. This turns on **Use Gracenote IDs from M3U** for the source. Without
   it, the Gracenote channels use the `epg.xml` guide.
3. FastChannels offers to remove the old "... Gracenote" source. Say yes.

If you added the playlists by hand, turn on **Use Gracenote IDs from M3U** in
the standard source's settings and delete the Gracenote source in Channels DVR.

The dashboard shows a notice while a client still reads an old `/gracenote`
playlist. **Settings → Gracenote** lists the ones fetched in the last 30 days.

Channels DVR may treat channels that moved to another source as new. Check any
recording passes tied to specific channels.

### I only added the /gracenote playlist

If an app reads a `/gracenote` URL and not the regular playlist, FastChannels
serves it the full playlist, so you don't lose channels. For the first three
days after the update it gets an error instead ("503"), because FastChannels
can't yet tell whether the other playlist is in use. Channels DVR keeps the
channels it has during that time. Changing the URL to the one without
`/gracenote` skips the wait.

### ADBTuner

There's no Add button for ADBTuner. In Channels DVR, keep the source for
`/feeds/<name>/m3u/fc-player/adbtuner`, turn on **Use Gracenote IDs from
M3U**, and delete the one ending in `/gracenote`. Nothing changes in ADBTuner.

## I used the native playlist

It keeps working. New setups should use the regular pair, which now has every
channel.

If you used **Add Native to Channels DVR** because you prefer FastChannels'
guide over Gracenote, that source keeps working too. You can do the same with
the regular source: turn off **Use Gracenote IDs from M3U** in its Channels DVR
settings. Adding the feed again later keeps your choice.

## I use /m3u in another app. What changes?

It used to leave out every channel with a Gracenote ID. Those channels now
appear, with their guide in `/epg.xml`. The guide file is bigger for the same
reason.

## My source has more than 750 channels now

Channels DVR loads up to 750 channels per source and drops the rest. A standard and
Gracenote pair could each be under that and go over it as one. If so, split
the channels over two feeds, or set the feed's filters to fewer sources.

## My Channels DVR is older than 2026.08.25

It ignores the Gracenote IDs, so channels that have one use `epg.xml` like the
rest. FastChannels warns you when you add a feed to a version that's too old.
Update Channels DVR to get Gracenote guide data back.

## Why was this changed?

Before version 2026.08.25, Channels DVR could only guide a custom source from
one place: all of its channels from XMLTV or all from Gracenote. FastChannels
had to split every feed into two playlists, and later kept two more forms next
to them (mixed and native). One playlist now does all four jobs.

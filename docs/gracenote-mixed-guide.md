# Separate Gracenote playlists are going away

FastChannels used to give Channels DVR two playlists per feed: a standard one
guided by FastChannels' XMLTV, and a separate Gracenote one. That pair is
being retired. **FastChannels 6.6.0 removes it**: from then on every feed
uses **one mixed playlist**, which carries both kinds of channel in a single
Channels DVR source.

Existing setups keep working, but new feeds are always mixed and a mixed feed
can't be switched to separate playlists. If a feed still uses **Separate
standard + Gracenote playlists**, it keeps working as before. The dashboard and that
feed's card on the Feeds page show a notice. The dashboard also shows one if
Channels DVR has fetched `/m3u/gracenote` or another main `/gracenote`
playlist in the last week, and **Settings → Gracenote** lists every
`/gracenote` playlist a client fetched in the last 30 days. Switching now
means nothing breaks when 6.6.0 removes the old option.

Tracking issue: [#122](https://github.com/kineticman/FastChannels/issues/122).

## Why is this changing?

Before version 2026.08.25, Channels DVR could only guide a Custom Source from
one place: all of its channels from XMLTV, or all of them from Gracenote. So
FastChannels had to split every feed into two playlists, and you had to add
two sources to Channels DVR.

Channels DVR 2026.08.25 and newer can mix the two in one source. Each
channel uses Gracenote when it has a Gracenote ID and XMLTV when it doesn't.
FastChannels has supported this since October 2026, and new feeds have used
it by default since then.

Keeping both ways doubles the playlists every feed and every bridge method
(PrismCast, FastChannels Player, ah4c, ADBTuner, Built-in Capture, Charon)
has to build and serve. Dropping the old way makes FastChannels simpler and
its rebuilds lighter.

## Am I affected?

Only if you use FastChannels with **Channels DVR** and one of these is true:

- A feed on the **Feeds** page still uses separate standard + Gracenote
  playlists. That feed shows a notice.
- You added any URL ending in `/gracenote` to Channels DVR by hand, for
  example `/m3u/gracenote`, `/feeds/<name>/m3u/gracenote`, or a bridge
  playlist such as `/m3u/fc-player/ah4c/gracenote`.

You are **not** affected if:

- no feed on the **Feeds** page shows that notice and you haven't added a
  `/gracenote` URL by hand, or
- you use Plex, Jellyfin, Emby, an IPTV player, or the native playlists.
  Those don't use the Gracenote playlists.

## What should I do?

1. **Update Channels DVR** to 2026.08.25 or newer. You can see your version
   in the Channels DVR web UI under Settings. FastChannels checks the version
   when you push a mixed source and warns you if it is too old.
2. On the FastChannels **Feeds** page, click **Switch to one mixed playlist**
   on the feed. Channel numbers stay the same. The switch is one-way, and
   the feed's old `/gracenote` playlists stop working right away, so do
   steps 3 and 4 straight after. The feed's card then lists the sections
   to push again.
3. Click **Add to Channels DVR** on that feed again. FastChannels replaces the
   feed's source with the mixed one. It then offers to remove the old
   "... Gracenote" source from Channels DVR. Say yes, or those channels will
   appear twice.
4. If the feed has a bridge playlist (Android Bridge, Built-in Capture,
   Charon, PrismCast), push that one again too, the same way.

If you added playlists to Channels DVR by hand instead of using the button:

| You have now | Replace with |
| --- | --- |
| `/m3u` and `/m3u/gracenote` | `/m3u/mixed` |
| `/feeds/<name>/m3u` and `/feeds/<name>/m3u/gracenote` | `/feeds/<name>/m3u/mixed` |
| the same pair with filters, e.g. `/m3u?source=pluto` and `/m3u/gracenote?source=pluto` | `/m3u/mixed` with the same filters, e.g. `/m3u/mixed?source=pluto` |
| a feed bridge playlist and its `/gracenote` partner, e.g. `/feeds/<name>/m3u/fc-player/ah4c` | the same path ending in `/mixed`, e.g. `/feeds/<name>/m3u/fc-player/ah4c/mixed` |
| a main bridge playlist and its `/gracenote` partner, e.g. `/m3u/fc-player/ah4c` | the Default feed's version, e.g. `/feeds/default/m3u/fc-player/ah4c/mixed` |
| a main bridge pair with filters, e.g. `/m3u/capture?source=pbs` | a feed with those channels, and that feed's `/mixed` bridge playlist |

Keep the same XMLTV guide URL (`/epg.xml` or `/feeds/<name>/epg.xml`). In the
Channels DVR source settings, turn on **Use Gracenote IDs from M3U**. The
FastChannels button sets this for you.

## Will my channel numbers or recordings change?

No. Channel numbers are the same in the mixed playlist as in the old pair.
Channels DVR may treat the moved channels as new channels in a new source.
Check any recording passes tied to specific channels after you switch.

## My Channels DVR is too old and I can't update it

The separate playlists keep working until FastChannels 6.6.0, which removes
them. If you're stuck on
an older Channels DVR, please comment on
[#122](https://github.com/kineticman/FastChannels/issues/122) so the timing
can take it into account.

## What happens if I do nothing?

In FastChannels 6.6.0, split feeds will be switched to mixed automatically, and the old `/gracenote` URLs will stop working.
Channels DVR doesn't remove a source when that happens. The old Gracenote
source can stay behind with an out-of-date channel list, or its channels can
show up twice, until you push the feed again and remove that source (step 3
above).

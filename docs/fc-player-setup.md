# Android TV capture setup (FastChannels Player)

FastChannels Player is a small Android app that plays DRM channels on a Fire TV
or Android TV device. When your DVR tunes a bridge-only channel, FastChannels
starts the Player on the device over ADB, an HDMI encoder captures the device's
picture, and the DVR gets that capture as a normal channel.

Playback uses the device's own Widevine DRM. Nothing is removed or bypassed:
license and entitlement checks still go through the provider, and only the
device's HDMI output is captured.

> **No spare device or encoder?** [Built-in Capture](builtin-capture.md) plays
> DRM channels inside FastChannels with no extra hardware. Try it first if you
> just want to get started.

> **Lite mode:** new installs start in Lite mode, which hides the **Bridge**
> page. Switch to **Advanced** with the mode menu at the top right of the admin
> UI (or **Settings → Interface**) before following this guide.

## Pick a capture method

FastChannels only starts playback. Something else has to capture the device's
HDMI output. The **Bridge** page lists each method under *With an Android TV
device*:

| Method | Streams at once | Best for |
| --- | --- | --- |
| **[ah4c Capture](#ah4c-capture-multi-tuner)** (recommended) | One per device + encoder | Most setups. Works with almost any encoder (LinkPi and other network encoders, Magewell, Hauppauge, DeckLink). FastChannels can configure ah4c for you. |
| **[Single-port HDMI Capture](#1-set-up-and-test-single-port-hdmi-capture)** (quick start) | One | Trying it out with one device and a USB capture dongle that Channels DVR already reads. Nothing else to run. |
| **[ADBTuner](#adbtuner)** (advanced) | One per device + encoder | You already run ADBTuner, for example with channels from other apps. FastChannels sets it up for you. |
| **External tuners** (advanced) | Up to the tuner | Tuners such as APITuner that start the Player themselves. See the [external tuner API](external-tuner-api.md) instead of this guide. |

Not sure you need a device at all? See [Choosing a bridge method](bridge-methods.md).

Use one method per channel lineup. They all carry the same channels, so adding
two of them to your DVR lists every channel twice.

All methods except External tuners follow the same order:

1. [Get the device ready](#1-get-the-device-ready) (ADB debugging).
2. [Install FastChannels Player](#2-install-fastchannels-player).
3. Set up your capture method.
4. [Add the bridge playlist to Channels DVR](#4-add-the-bridge-playlist-to-channels-dvr).

## Before you begin

You will need:

- A Fire TV or Android TV device for each stream you want at once
- An HDMI encoder or capture device for each of those devices
- ADB access to the devices from the FastChannels server
- Your DRM sources turned on in **Sources**

Which sources the Player can play is shown on the Bridge page, under each
method's **Works with**. Only channels FastChannels has marked as bridge-only go
through the Player. Clear channels from the same source stay in the regular
playlist and play directly.

> **Don't buy a Vega OS Fire TV Stick.** Some newer Fire TV Sticks run **Vega
> OS**, which can't install Android apps, so FastChannels Player won't run on
> them. Known Vega OS models include the **Fire TV Stick HD** and **Fire TV
> Stick 4K Select**. The **Fire TV Stick 4K Max**, **4K Plus**, most older
> sticks and Fire TV Cubes still run Fire OS and work. Check the exact model
> before buying; see
> [aftvnews.com's list](https://www.aftvnews.com/these-are-the-fire-tvs-that-dont-support-sideloading-or-downloader-due-to-vega-os-replacing-fire-os/).

Day-to-day testing uses Fire TV Sticks. Android TV devices (including onn.)
use the same app, but menu names and wireless ADB vary by vendor; see
[Troubleshooting](#troubleshooting) and please report results from new models.

## 1. Get the device ready

FastChannels controls the Player over ADB, so enable network ADB on each device.

1. Open **Settings → My Fire TV → About** (Android TV/onn.: **Settings → System
   → About**) and select the device or build name seven times, until developer
   mode turns on.
2. Open **Developer Options** and turn on network ADB:
   - **Fire TV:** **ADB Debugging**.
   - **Android TV / onn.:** **Network Debugging** (ADB on port `5555`). Avoid
     pairing-code **Wireless Debugging** if there's a choice; see
     [Troubleshooting](#android-tv-wireless-debugging).
3. Turn off sleep so the picture doesn't go to "no signal" mid-show. Fire TV:
   **Settings → Display & Sounds → Display → Sleep → Never**. Android TV: the
   screensaver and sleep timeouts under **Device Preferences**. (**Device
   controls → Apply headless preset** on the Bridge page can do this for you.)
4. Note the device's IP address from its network settings. A DHCP reservation
   keeps it from changing.

**Approve FastChannels on the TV.** The first time FastChannels connects, the TV
shows **Allow USB debugging?**. Select **Always allow from this computer**, then
**Allow**. You have to be looking at the TV when it happens. Approving your own
computer's `adb` doesn't count: FastChannels connects from its container with
its own key, and so do ah4c and ADBTuner, so each needs approving once.

## 2. Install FastChannels Player

On the **Bridge** page, open **Your devices**. Devices you saved under a method
and the tuners ah4c reports appear there; add any other with **Add device**.

Click **Install player** on the device. FastChannels installs the copy bundled
with this version over ADB, and approving the prompt on the TV (step 1) is all
the device needs. The app has no on-device setup.

Later versions show **Update to …** on each device, or **Update all**.

If the install button says no Player is bundled, or ADB install won't work, see
[Installing the Player by hand](#installing-the-player-by-hand).

## 3. Set up your capture method

<a id="ah4c-capture-multi-tuner"></a>

### ah4c Capture (recommended)

[ah4c](https://github.com/sullrich/ah4c) is a separate project that manages
several devices and encoders and gives each tune a free one. FastChannels
doesn't install it. It works with network encoders such as LinkPi (its HTTP
MPEG-TS output) and with local capture cards through a command (Magewell,
Hauppauge, DeckLink).

1. **Run ah4c** following [its documentation](https://github.com/sullrich/ah4c),
   with one tuner per device: `TUNERn_IP` for the device and `ENCODERn_URL` (or
   `CMDn`) for its encoder. Mount persistent folders at `/opt/config`,
   `/opt/captions` and `/opt/preroll`: newer ah4c versions need them before
   anything can change their settings.
2. **Bridge → ah4c Capture:** turn it on, then click **Set up ah4c for me**.
   Enter ah4c's address (for example `http://192.168.1.30:7654`) and this
   FastChannels server's address as ah4c reaches it, then **Check ah4c**. You
   see every change (the FastChannels scripts, the addresses, your tuners)
   before **Save to ah4c** writes them and restarts ah4c if needed.
3. **Check tuner authorization(s)** lists ah4c's tuners and, for each, whether
   FastChannels can reach it over ADB, whether it's approved, whether sleep is
   off, and the installed **FC Player** version. Fix any **Not authorized** by
   approving the prompt on that TV (step 1).

The **Tuners** list on the card shows which tuners are in use. When a viewer
leaves, ah4c stops the Player right away (it stays warm for a faster next tune).
A busy answer from ah4c means every tuner is in use.

Can't use **Set up ah4c for me**? Set these in ah4c yourself and restart it:
`STREAMER_APP=scripts/firetv/fastchannels`, `FASTCHANNELS_URL` (this server's
address, no trailing slash), `IPADDRESS` (ah4c's own address) and `CHANNELSIP`
(your Channels DVR, for example `192.168.1.20:8089`). The FastChannels scripts
ship with ah4c; for an older image without them, **Update ah4c scripts** has a
download.

**Keeping the scripts current:** each tune reports its script version, and the
tuner check's **Scripts** column says **Update recommended** when a newer set
exists. `UPDATE_SCRIPTS=true` in ah4c installs the bundled scripts each time it
starts, so updating ah4c updates them. Otherwise use **Update ah4c scripts**.

**When every tuner is busy:** with [Built-in Capture](builtin-capture.md) also
on, **Use Built-in Capture when all tuners are busy** (on by default) sends the
next tune there instead of failing. It applies to the **Add whole feed as one
source** playlist only; leave that source's stream limit unlimited in Channels
DVR. Remove unused tuners from ah4c (`NUMBER_TUNERS`): ah4c counts a tuner with
a dead encoder as free.

See also [ah4c encoder and latency tips](#ah4c-encoder-and-latency-tips).

<a id="1-set-up-and-test-single-port-hdmi-capture"></a>
<a id="1-set-up-and-test-hdmi-capture-single-stream"></a>

### Single-port HDMI Capture (quick start)

One device on one capture input that Channels DVR already reads (its
`capture://` source, for example a USB HDMI dongle). One channel at a time:
every tune retunes the device, so read
[Stream limits](#stream-limits-and-prismcast-fallback) before recording with it.
Channels DVR's [USB HDMI Capture](https://community.getchannels.com/t/usb-hdmi-capture/43085)
thread covers compatible dongles.

1. Make sure the capture channel plays in Channels DVR. No capture source yet?
   Under **Bridge → Single-port HDMI Capture → No camera source in Channels DVR
   yet?**, enter the device names from the Channels DVR computer and click **Add
   FastChannels Capture Card to Channels DVR**.
2. Set the **Channels DVR URL** in **Settings** if it isn't already.
3. **Bridge → Single-port HDMI Capture:** turn it on, enter the **Device IP**
   and **Save**.
4. Under **Capture stream**, click **Find from Channels DVR**, pick the capture
   channel, **Use selected stream**, then **Save**.
5. Click **Test connection**. The device, the Player and the capture stream
   should all check out.

Copying the URL by hand instead: in Channels DVR, **Manage → Export → Copy
M3U**, open it, and copy the line under the capture channel. It must contain
`/channels/<N>/stream.mpg`; the `channels.m3u` list URL gives **Tuner
Unreachable**.

**Check capture quality** samples the stream and reports its format, frame rate
and audio/video drift. **Stop playback when nobody's watching** stops the device
about five minutes after Channels DVR stops watching; leave it off if other apps
play the playlist directly.

<a id="adbtuner"></a>

### ADBTuner (advanced)

[ADBTuner](https://adbtuner.github.io/) is a separate project that, like ah4c,
manages several devices and encoders. Use it if you already run it.

1. In ADBTuner, add your tuners (device + encoder).
2. **Bridge → ADBTuner:** turn it on, enter the ADBTuner URL (for example
   `http://192.168.1.30:7968`) and **Save**. If ADBTuner's authentication is on,
   also enter its API key (from ADBTuner's settings).
3. Check **FastChannels address for ADBTuner**: ADBTuner and the devices both
   have to reach it, so use a LAN address, not `localhost`. Click **Set up
   ADBTuner**.

Set up adds a **FastChannels Player** configuration and a passthrough list,
**FastChannels Bridge**, to ADBTuner. ADBTuner keeps the list up to date on its
own, including event channels. The card then shows ADBTuner's tuners and the
list's channel count.

Run Set up again after changing the FastChannels address: it updates the same
configuration and list, so the URLs in your DVR don't change. A different
ADBTuner gets a new list, so add the playlist to your DVR again then.

ADBTuner confirms playback itself and relays its own encoder. FastChannels only
starts the Player on the device ADBTuner picked, so the devices need ADB access
from FastChannels (step 1) as well as from ADBTuner.

## 4. Add the bridge playlist to Channels DVR

1. Turn on **Bridge mode** at the top of the Bridge page.
2. Run the **Stream Audit** of your DRM sources in **Sources**. That marks their
   channels for the bridge.
3. On **Feeds**, find the feed's **Bridge-only (DRM)** section and pick your
   method's tab.
4. Click **📺 Add ah4c to Channels DVR** (or **📺 Add single-port to Channels
   DVR**). FastChannels registers the source with the right MPEG-TS format. For
   ADBTuner, or to add a source by hand, copy the playlist and EPG URLs into a
   Channels DVR custom source and set its stream format to **MPEG-TS**.

The bridge playlist holds only the bridge-only channels, so keep your regular
playlist too. With ah4c and a feed on one mixed playlist, **Add whole feed as one
source** replaces both with one source.

Before the first real tune, **Run check** at the top of the Bridge page tests
Bridge mode, your devices and the capture paths without tuning anything.
**Copy report** gives a short report to attach to a forum post.

For Single-port HDMI Capture, **Live bridge test** in that section tunes one
channel end to end (it interrupts whatever the device is playing; **Stop test
playback** ends it).

## Stream limits and PrismCast fallback

Each capture source in Channels DVR has a **stream limit**. When a source is at
its limit, Channels DVR tunes the same channel from the next source that carries
it, or reports the tuner as unavailable. Set limits so a new tune never takes
over a device that's already in use:

- **Single-port HDMI Capture:** set the `FastChannels <feed> Android Bridge`
  source's limit to `1`. Without it, a second viewer or a recording changes the
  channel for everyone, including a recording in progress.
- **ah4c and ADBTuner:** they turn a tune away when every tuner is busy. A limit
  equal to the number of tuners is still a good idea.

Re-pushing the feed from FastChannels later keeps the limits you set.

To roll over to another bridge when the devices are busy, also add
**PrismCast** (or **Built-in**) for the *same feed*, give it a limit your host
can handle, and order the sources so the Android TV one comes first. Both come
from one feed, so they share channel numbers and Channels DVR treats them as one
channel with two ways to tune it.

- **Use one feed** for every channel that shares a device. Limits are per
  source, so two feeds on one capture card will still fight over it.
- **Older split feeds: switch to one mixed playlist.** A feed still on separate
  standard and Gracenote playlists registers two sources (`… Android Bridge` and
  `… Android Bridge Gracenote`), each with its own limit, so a limit of `1` on
  both still allows two tunes. Switching it on the Feeds page (Channels DVR
  2026.08.25 or newer) makes it one source. Separate playlists are
  [being retired](gracenote-mixed-guide.md).
- Rollover only covers channels both bridges can play.

## Troubleshooting

### device unauthorized / `$ADB_VENDOR_KEYS is not set`

The TV hasn't approved that ADB client yet, usually FastChannels itself. Retry
the action (**Install player**, **Test connection** or **Refresh** under **Your
devices**) and watch the TV for the prompt. If none appears:

1. **Developer Options → Revoke USB debugging authorizations**.
2. Turn ADB / Network Debugging off and on again.
3. Retry and approve the new prompt, with **Always allow from this computer**
   selected.

Fire OS sometimes drops the approval after an update; the prompt comes back on
the next connection.

### ADB connection times out

- Check the device is on and its IP address hasn't changed.
- Check ADB debugging is still on, and look at the TV for a new prompt.
- On ah4c, also check FastChannels can reach the tuner: **Check tuner
  authorization(s)**.

<a id="android-tv-wireless-debugging"></a>

### Android TV: Wireless Debugging

On Android 11 and later, a setting named **Wireless Debugging** often uses a
pairing code and a temporary port. FastChannels connects on the usual port
`5555`, so use **Network Debugging** or another ADB-over-network option if the
device has one. If it only offers pairing-based Wireless Debugging, please
report the model, Android version and result.

### Tuner Unreachable

The Single-port capture URL has to be one channel's stream, containing
`/channels/<N>/stream.mpg`, not the device's `channels.m3u` list.

### Detected MPEG-TS instead of HLS playlist

The source was added by hand as HLS. In Channels DVR, set its stream format to
**MPEG-TS**. The **Add to Channels DVR** buttons set this for you.

### No signal partway through a show

The device went to sleep. Turn sleep off (step 1), or use **Device controls →
Apply headless preset**; **Restore previous settings** puts your values back.

<a id="ah4c-encoder-and-latency-notes"></a>

### ah4c encoder and latency tips

- For LinkPi and other network encoders, give ah4c the **HTTP MPEG-TS** URL
  (for example `http://<encoder-ip>:8090/stream0`), not RTSP. Check it plays in
  VLC first.
- Match `ENCODER_CODEC` to the encoder (`h264` for a LinkPi H.264 output).
  `NULL_FRAME_INSERTION=true` covers the moment the device has no picture while
  switching apps.
- ah4c is its own ADB client: approve its prompt too, and keep its
  `/root/.android` volume so the approval survives recreating the container.
- For faster tunes with a stable encoder, this profile has worked:
  `PLAYBACK_DETECTION=false`, `PLAYBACK_DELAY=0`, `NULL_FRAME_INSERTION=true`.
  If clients then get **No Signal** or a corrupt first picture, turn playback
  detection back on and try a short delay (for example 5 seconds).

<a id="manual-fallback-install-a-downloaded-apk"></a>

### Installing the Player by hand

Official images bundle the Player. If **Install player** says none is bundled,
check you're running a current release image. To install by hand from a
computer with `adb`, download `FastChannelsPlayer.apk` from the matching
[release](https://github.com/kineticman/FastChannels/releases), then:

```bash
adb -s <device-ip>:5555 install -r FastChannelsPlayer.apk
```

Or install it on the TV with the **Downloader** app: allow Downloader to
install unknown apps (in the device's security settings), then open:

```text
https://github.com/kineticman/FastChannels/releases/latest/download/FastChannelsPlayer.apk
```

Either way, FastChannels still needs ADB access afterwards to start the Player.

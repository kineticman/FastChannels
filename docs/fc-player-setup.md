# Single-port HDMI Capture and ah4c Capture setup

FastChannels Player is the Android playback companion used by FastChannels'
hardware capture paths. When
Channels DVR requests a bridge-only channel, FastChannels resolves the live
stream, launches the player on a Fire TV or Android TV device over ADB, and
returns the device's captured HDMI output as a normal channel.

> **Lite mode:** new installs start in Lite mode, which hides the **Bridge** page.
> Switch to **Advanced** with the **Lite mode / Advanced mode** menu at the top right of the admin UI
> (or **Settings → Interface**) before following this guide.

> **Device support note:** The development and day-to-day test device is a Fire
> TV Stick. Android TV devices, including onn. streaming boxes/sticks, use the
> same Player APK and ADB workflow, but their Settings labels and wireless ADB
> behavior vary by Android version and vendor. Treat the Android TV notes below
> as a troubleshooting guide and report results from new device models.

Playback uses Media3/ExoPlayer and the Android device's own Widevine CDM. It
does not remove or bypass DRM: license and entitlement checks still go through
the provider's license server, and only the device's HDMI output is captured.

This is a hardware-and-software setup with several parts. Choose
one capture method below, then follow the numbered steps in order.

## Two ways to capture the picture

FastChannels never captures the video itself — it only starts playback on the
Fire TV or Android TV device over ADB. Something else has to capture that
device's HDMI output and hand it back to Channels DVR. There are two ways to
do that:

- **Single-port HDMI Capture** (this guide's main path) — one device on one
  capture port, so one stream at a time, through one fixed encoder/capture
  stream URL, e.g. Channels DVR's own `capture://` source. Simplest option if
  you already have the specific capture setup this guide walks through.
- **ah4c Capture (Multi-Tuner)** via [ah4c](https://github.com/sullrich/ah4c) — a separate, independently
  maintained project that already knows how to drive a broad range of HDMI
  capture hardware (Hauppauge, Magewell, Blackmagic DeckLink, and any network
  encoder) and ADB-controlled devices. Use this if your capture hardware isn't
  the one this guide documents. See [ah4c Capture](#ah4c-capture-multi-tuner) below —
  it's a genuine alternative to Step 1, not an add-on to it.
- **ADBTuner** via [ADBTuner](https://adbtuner.github.io/) — another separate
  tuner manager that drives ADB devices and HDMI encoders. If you already run
  it, FastChannels can set it up for you. See [ADBTuner](#adbtuner) below.

If your devices are driven by a separate tuner that doesn't use ADB, such as
APITuner, that tuner launches the Player and captures the picture itself, and
FastChannels only supplies the channel list, playback details and guide. See the
[external tuner API](external-tuner-api.md) instead of this guide.

Steps 2 (ADB debugging) and 4 (installing the app) apply to both methods. Only
Step 1 and the *Single-port HDMI Capture* part of Step 3 are specific to the
single-encoder path.

## Before you begin

> **Device warning — don't buy a Vega OS Fire TV Stick:** Amazon has started
> shipping some Fire TV Stick models on **Vega OS**, a new non-Android
> operating system that does not support the Downloader app or APK
> sideloading at all. FastChannels Player cannot be installed on a Vega OS
> device, so it cannot be used for this setup. Known Vega OS models include
> the **Fire TV Stick HD** and **Fire TV Stick 4K Select** — avoid these.
> Devices that still run Android-based Fire OS (and work with this guide)
> include the **Fire TV Stick 4K Max**, **Fire TV Stick 4K Plus**, and most
> older/previous-generation Fire TV Sticks and Fire TV Cubes. If you're buying
> a new device for this setup, confirm the exact model still runs Fire OS
> before purchasing — when in doubt, an older-generation stick is the safer
> bet. See
> [aftvnews.com's rundown of which Fire TVs support sideloading](https://www.aftvnews.com/these-are-the-fire-tvs-that-dont-support-sideloading-or-downloader-due-to-vega-os-replacing-fire-os/)
> for the current list.

You will need:

- A dedicated Fire TV or Android TV device
- Either a compatible HDMI capture device (Single-port HDMI Capture) or a running
  [ah4c](https://github.com/sullrich/ah4c) instance (ah4c method)
- A working capture source in Channels DVR (Single-port HDMI Capture only — ah4c
  handles this itself)
- ADB access to the Fire TV or Android TV device
- FastChannels 5.1.0 or newer

FastChannels Player currently supports these sources:

- Sling
- PBS
- Amazon Prime Free
- Vidaa
- Philo
- Roku
- NBCUniversal TVE
- DirecTV Stream
- Fubo

Only channels FastChannels has identified as requiring the bridge appear in a
hardware-capture feed. Clear channels from the same sources remain in
the regular feed and play directly.

<a id="1-set-up-and-test-hdmi-capture-single-stream"></a>

## 1. Set up and test Single-port HDMI Capture

If you're using ah4c instead, skip this step and continue with Step 2. You will
configure ah4c after installing the player in Step 4.

Set up your HDMI capture device before configuring FastChannels Player. The
capture source must already be working in Channels DVR.

For a capture setup walkthrough, see Channels DVR's
[USB HDMI Capture](https://community.getchannels.com/t/usb-hdmi-capture/43085)
thread, which covers the `capture://` source and compatible dongles.

Once the capture source appears as a device in Channels DVR:

1. In FastChannels, configure the **Channels DVR URL** under **Settings**.
2. In the **Single-port HDMI Capture** card, select **Find from Channels DVR**.
3. Search for and select the channel backed by the HDMI capture device, then
   select **Use selected stream**. Capture/HDMI-like names are shown first.
4. Select **Save** in the Single-port HDMI Capture card.

FastChannels reads Channels DVR's MPEG-TS export itself, preserves any session
parameter it needs, and uses the DVR address configured in FastChannels rather
than a potentially unusable `localhost` address from the export.

If the picker cannot reach a remote or separately authenticated DVR, retrieve
the direct URL manually:

1. Find the capture source card in the Channels DVR admin interface.
2. Select **Manage → Export → Copy M3U** and open that URL.
3. Copy the non-comment stream URL immediately below the capture channel's
   `#EXTINF` line. It should look similar to:

   ```text
   http://<host>:8089/devices/<YourDevice>/channels/<N>/stream.mpg?format=ts&codec=copy
   ```

4. Test the URL by opening it in a browser or media player. It should begin
   returning video without redirecting to another playlist.

Save this URL. You will enter it as the **Capture/encoder stream URL** later.

> **Important:** Use the direct URL containing
> `/channels/<N>/stream.mpg`. Do not use the device's `channels.m3u` URL.
> That URL is only a channel list and can cause a **Tuner Unreachable** error.

## 2. Enable ADB debugging

FastChannels uses ADB to control playback on the Fire TV or Android TV device.

1. On the device, open **Settings → My Fire TV** (or **Device**) → **About**.
   On Android TV/onn. devices, this is usually **Settings → System → About**.
2. Select the device or build name seven times, until the developer message
   appears.
3. Go back and open **Developer Options**.
4. Enable the device's network ADB setting:
   - **Fire TV:** enable **ADB Debugging**.
   - **Android TV / onn.:** look for **Network Debugging** or **Wireless
     Debugging**. Prefer a Network Debugging option that exposes normal ADB on
     port `5555`.
5. Find the device's LAN IP address in its network settings.
6. From a computer on the same network, run:

   ```bash
   adb connect <device-ip>:5555
   ```

7. When the authorization prompt appears on the TV, select **Always allow from
   this computer**, then approve it.

If the prompt does not appear, run the connection command again. It sometimes
appears only after a second attempt.

### Android TV / onn. wireless-debugging caveat

On Android 11 and later, a setting specifically named **Wireless Debugging**
often uses Android's pairing-code flow and a temporary, device-selected port.
FastChannels currently connects to the device's LAN address on the conventional
ADB port `5555`; that pairing-only mode has not yet been validated as a
FastChannels connection method. If the device offers both options, use
**Network Debugging** / an ADB-over-network option first. If it offers only
pairing-based Wireless Debugging, please capture the device model, Android
version, and the connection result before relying on it for a tuner. See
[Android's wireless debugging documentation](https://developer.android.com/studio/run/device)
for the pairing workflow.

> **Fire TV note:** Fire OS may occasionally remove the ADB authorization,
> especially after an update. If the connection later stops working, check the
> TV screen for a new authorization prompt.

> **Gotcha — each adb client needs its own approval:** ADB authorization is
> per-key, not per-device-config. Approving the prompt from your own computer
> (step 6 above) does **not** approve FastChannels itself — the app makes its
> own adb connection from inside its Docker container, using a different key,
> and needs its own separate approval the first time it connects (and again any
> time Fire OS drops it). You'll see this as `adb: device unauthorized. This
> adb server's $ADB_VENDOR_KEYS is not set` in logs, or an install/test action
> in the admin UI just hanging or failing. Fix: watch the TV screen right after
> triggering the action from FastChannels (not from a manual `adb connect`) and
> approve the prompt that appears. If you're not physically at the TV (e.g.
> viewing it through a capture/bridge feed), you'll need someone there, or to
> wait until you can see the screen — there's no way to approve this remotely.

### If FastChannels says the device is unauthorized

Use these steps on either Fire TV or Android TV after the device IP is saved in
**Bridge → Single-port HDMI Capture**:

1. Retry **Test connection**, or click **Refresh** in the **FastChannels Player
   devices** card, and watch the
   TV for **Allow USB debugging?** (or an equivalent ADB authorization prompt).
2. Select **Always allow from this computer**, then choose **Allow**. This is
   the authorization for the FastChannels container, not just your laptop.
3. If no prompt appears, open **Developer Options → Revoke USB debugging
   authorizations**.
4. Turn the device's **ADB Debugging**, **Network Debugging**, or **Wireless
   Debugging** setting off and back on.
5. Retry the FastChannels connection or install action and watch for the new
   prompt.

### Manual APK fallback with Downloader

If ADB installation still cannot be used, install the Player APK directly on
an Android TV or onn. device. This gets the app onto the device, but ADB still
must be enabled and authorized afterward for FastChannels to launch it.

1. Install and open the **Downloader** app on the TV.
2. In the device's Settings, open **Security/Privacy → Install unknown apps**
   and allow Downloader to install apps. The exact menu name varies by vendor.
3. Enter this URL in Downloader:

   ```text
   https://github.com/kineticman/FastChannels/releases/latest/download/FastChannelsPlayer.apk
   ```

4. Download the APK and choose **Install** when prompted.
5. Return to Developer Options and enable **ADB Debugging**, **Network
   Debugging**, or the device's compatible wireless ADB option.
6. In **Bridge → Single-port HDMI Capture**, enter the device IP and retry the FastChannels
   connection. Approve the ADB authorization prompt on the TV, selecting
   **Always allow from this computer** first.

## 3. Configure FastChannels

In the FastChannels admin interface, go to **Bridge**. The **FastChannels
Player devices** card holds the settings shared by every device and lists each
device; **Single-port HDMI Capture** and **ah4c Capture** each have their own card and Save
button.

In the **FastChannels Player devices** card:

- **Enable hardware capture:** Turns on the FastChannels Player companion app
  — required before either hardware capture path works.
- **Show captions when available:** Optional. Renders an English subtitle/CC
  track when the stream advertises one.

In the **Single-port HDMI Capture** card, complete:

- **Enable Single-port HDMI Capture:** Turns on the single-stream HDMI path and its M3U.
  Installs that already had a capture stream URL saved before this toggle
  existed are switched on automatically when they upgrade.

- **Single-port HDMI Capture device IP:** Enter the IP address found in step 2.
  FastChannels adds ADB port `5555` automatically. This is the device the
  Single-port HDMI Capture path always triggers. ah4c Capture triggers whichever
  device ah4c allocated for each tune (see [ah4c Capture](#ah4c-capture-multi-tuner)),
  falling back to this one only when ah4c doesn't name a device — so with more
  than one ah4c tuner, set this to any one of the sticks.
- **Stop playback when nobody's watching:** Optional. When enabled, playback
  stops after about five minutes without a confirmed viewer.

Click **Save** in that section before continuing — the device shows up in the
**FastChannels Player devices** card once its IP is saved. (ah4c tuners show
up there from ah4c's tuner list; any other device can be added with **Add
device**.)

Before attempting a real bridge-only channel, use **Bridge → Post-install
Healthcheck → Run healthcheck**. It checks the configured hardware paths
without tuning a channel, samples the configured Single-port HDMI Capture stream from
inside the FastChannels container, and **Copy forum report** creates a concise,
credential-free report to attach to a support post. PrismCast has its own
specialized capture test in the PrismCast Capture card.

When the non-disruptive check passes, **Live bridge test** is the optional
end-to-end confirmation: choose one bridge-ready channel, confirm the warning,
and FastChannels tunes the Player device then samples the Single-port HDMI Capture stream.
It intentionally interrupts anything playing on that device. The result shows
the tested stream path, payload size, timing, and whether the Player reports
active playback. It also reports the MPEG-TS program's detected video/audio
types when they appear in the short sample. Select **Stop test playback** when
you are done to close the Player immediately.

The automatic stop option detects viewers using Channels DVR's activity status
or the FastChannels `/watch` page. It cannot detect a third-party player
connected directly to the M3U. Leave this option off if you watch that way.

**Device controls** on each device in the **FastChannels Player devices**
card is the quickest way to diagnose a headless device: it shows ADB reachability, whether the screen is
awake, the installed player version, and current display timeouts. **Apply
headless preset** keeps a powered device awake and prevents its screen/sleep
timeouts from interrupting the HDMI encoder; FastChannels saves the prior
values so **Restore previous settings** can put them back later.

If you're using Single-port HDMI Capture, scroll to the **Single-port HDMI Capture** section and enter:

- **Capture/encoder stream URL:** the direct stream URL saved in step 1.

Click **Save** in that section too. If you're using ah4c, skip this field and
complete the [ah4c Capture configuration](#ah4c-capture-multi-tuner) after installing the player.

## 4. Install FastChannels Player

The player app does not require any on-device setup after installation. It is
controlled remotely by FastChannels.

### Install from the admin UI (recommended)

Click **Install player** on the device in the **FastChannels Player devices**
card. FastChannels runs `adb install` using the release APK bundled into the
Docker image, so no download or manual sideload is needed. ADB debugging must
already be enabled on the device (step 2).

The same card is also the normal update path for future player versions:
each out-of-date device shows **Update to …**, and **Update all** does every
device at once. It
replaces the installed app while preserving its data, provided both versions
use the official release signature.

### Manual fallback: install a downloaded APK

If a custom or older image reports that no APK is bundled, download
`FastChannelsPlayer.apk` from the matching
[FastChannels release](https://github.com/kineticman/FastChannels/releases)
and install it directly:

```bash
adb -s <device-ip>:5555 install -r FastChannelsPlayer.apk
```

Building from source is also available in the [advanced
section](#advanced-build-the-app-from-source).

Once the app is installed, click **Test connection** in the **Single HDMI
Capture** section (Single-port HDMI Capture only — ah4c Capture has no equivalent test
button here, since it runs its own reachability checks). FastChannels will
check:

- Whether the device is reachable through ADB
- Whether FastChannels Player is installed
- Whether the capture stream URL is reachable

All checks should be green before continuing.

## ah4c Capture (Multi-Tuner)

[ah4c](https://github.com/sullrich/ah4c) is a separate, independently
maintained project — not part of FastChannels, and not something FastChannels
installs for you. Use it instead of Single-port HDMI Capture above if your
HDMI capture hardware isn't the one this guide documents; ah4c already knows
how to drive Hauppauge, Magewell, Blackmagic DeckLink, and any network
encoder, plus the same ADB-triggered app-launch mechanism as Step 2 above.

FastChannels never serves anything through ah4c's own M3U feature — instead,
FastChannels generates its own channel list with each entry pointing directly
at ah4c's `/play/tuner/<channel>`, and ah4c only ever sees individual tune
requests from Channels DVR, not a channel list request. There's no M3U file to
build or maintain on the ah4c side.

1. Set up and run your own ah4c instance, following [ah4c's own
   documentation](https://github.com/sullrich/ah4c) — `NUMBER_TUNERS`, a
   `TUNERn_IP` (the same Fire TV/Android TV device from Step 2 above, or a
   dedicated one) per tuner, and either `ENCODERn_URL` or `CMDn`/`CMDn_DEVICE`
   for your capture hardware. `IPADDRESS` should be set to wherever ah4c
   itself is reachable from — the same address you'll enter in FastChannels
   below. Also set `CHANNELSIP` to your Channels DVR server (e.g.
   `192.168.1.20:8089`); newer ah4c versions open a setup wizard instead of
   their home page until it's set. Those versions also want a persistent
   folder mounted at `/opt/config` for their settings, and warn in the log
   until one is added. Multiple tuners each with their own `TUNERn_IP` and encoder are
   supported: ah4c allocates a tuner per tune and the exported `bmitune.sh`
   passes that tuner's device to FastChannels, so concurrent tunes each trigger
   their own streaming stick.
2. In FastChannels, go to **Bridge → ah4c Capture** and:
   - Toggle **Enable ah4c support** on.
   - Enter ah4c's **server URL** (e.g. `http://192.168.1.30:7654`) — the same
     address as `IPADDRESS` above. Click **Save**.
   - Only if your ah4c image doesn't include `scripts/firetv/fastchannels`
     yet (see step 3), click **Update ah4c scripts** and use **Other ways to
     install → download the scripts**. The modal asks for this
     FastChannels server's own address, as reachable from the machine running
     ah4c (it's pre-filled from your browser's address, but confirm it — the
     two machines aren't always the same one). Downloading produces
     `prebmitune.sh`, `bmitune.sh`, `stopbmitune.sh`, and `reboot.sh` (the same
     scripts ah4c ships), with that address as the default. A non-empty
     `FASTCHANNELS_URL` in ah4c's environment overrides it.
   - Click **Check tuner authorization(s)** (any time after the server URL is
     saved). FastChannels reads ah4c's configured `TUNERx_IP` list from ah4c's
     own `/api/status` and, for each one, reports whether *this* FastChannels
     container can reach it over ADB and has been authorized on the device.
     Because ah4c and FastChannels are separate ADB clients with separate keys,
     a tuner ah4c already drives can still show **Not authorized** here — fix it
     the same way as any other unapproved key (trigger an action, approve the
     prompt on that TV). For authorized tuners the table also shows the device
     OS (flagging Fire OS), whether auto-sleep is turned off, and the installed
     **FC Player** version — a version number there confirms FastChannels Player
     is installed for the active Android user on that stick. **Not installed**
     means the player is absent for that user, even if it exists for another
     user (install it with the button on the Single-port HDMI Capture card, or the manual
     APK fallback). **Unknown** means the device did not report enough information
     to confirm installation for the active user. A stick whose
     display sleep timer is still armed will drop to "no signal" partway through
     a session. Disable sleep on the device (Fire TV: **Settings → Display &
     Sounds → Display → Sleep → Never**; Android TV: the screensaver / sleep
     timeout under **Device Preferences**).
3. In ah4c's own settings (env file or its config page), set
   `STREAMER_APP=scripts/firetv/fastchannels` and `FASTCHANNELS_URL` to this
   FastChannels server's address as reachable from ah4c, without a trailing
   slash (e.g. `http://192.168.1.20:5523`). The FastChannels scripts are
   maintained in ah4c and ship in its image, so ah4c copies them into that
   directory itself. With an older ah4c image that doesn't have them, extract
   the exported scripts into `${HOST_DIR}/ah4c/scripts/firetv/fastchannels/`
   instead. Restart the ah4c container to pick up the change.

   Each tune reports its script version, and the tuner check's **Scripts**
   column shows **Up to date** or **Update recommended** after a tuner's next
   tune. Older scripts still work but lack later fixes. The simplest way to
   stay current is `UPDATE_SCRIPTS=true` in ah4c (with `FASTCHANNELS_URL`
   set): each time ah4c starts, it installs the scripts that ship with it, so
   updating ah4c updates them. Otherwise, click **Update ah4c scripts** and run
   the one-line command it shows on the ah4c host (no restart needed). Either
   way replaces any edits you made to the scripts. The column only changes
   after the next tune.
4. Confirm that you installed FastChannels Player in Step 4. The same app is
   used by both capture methods; ah4c changes only how tuning and HDMI capture
   are orchestrated.

### ah4c encoder and latency notes

- For a network encoder such as LinkPi, give ah4c its **HTTP MPEG-TS** output
  URL (for example, `http://<encoder-ip>:8090/stream0`), not its RTSP preview
  URL. ah4c's network-encoder input is HTTP; verify the exact URL in VLC
  before adding it as `ENCODERn_URL`.
- Match `ENCODER_CODEC` to the encoder. A LinkPi H.264 output needs
  `ENCODER_CODEC=h264`. `NULL_FRAME_INSERTION=true` is a useful companion for
  a capture device that briefly has no picture while the Fire TV changes apps.
- The ah4c container is its own ADB client. Its persistent `/root/.android`
  volume has a different key from FastChannels' container and from a desktop
  `adb` install, so authorize the prompt generated by ah4c as well. Keep that
  volume when recreating the container or the prompt will return.
- ah4c can delay output while it waits for a moving keyframe. That is a
  conservative default for finicky encoders, but it adds tune time. With a
  stable H.264 LinkPi stream, this tested low-latency profile worked:

  ```text
  PLAYBACK_DETECTION=false
  PLAYBACK_DELAY=0
  NULL_FRAME_INSERTION=true
  ```

  Start there only after confirming the raw encoder URL in VLC. If a client
  gets an initial **No Signal** or a corrupt first picture, restore playback
  detection and try a small delay (for example, 5 seconds); that gives ah4c
  time to hand off on a clean moving keyframe.

When a viewer leaves an ah4c channel, ah4c runs the exported
`stopbmitune.sh` immediately. It warm-stops FastChannels Player: the old stream
ends and the task moves to the background, but the app and ExoPlayer stay alive
for a faster next tune. The stop includes the channel key, so a delayed stop
from an old tune cannot interrupt a newer one. FastChannels' optional idle-stop
watchdog still tracks the tune, but is a slower fallback intended for direct
bridge playback.

A busy-tuner response from ah4c (all tuners in use) is normal contention, not
a failure — it just means try again once a tuner frees up.

### Using Built-in Capture when every tuner is busy

With [Built-in Capture](builtin-capture.md) also turned on, the next tune can
go there instead of failing. This applies to the **Add whole feed as one
source** playlist, where FastChannels decides where each tune goes. The
ah4c-only (bridge outputs) playlists point straight at ah4c and don't fall over.

- It is on by default: **Bridge → ah4c Capture → Use Built-in Capture when all
  tuners are busy**.
- Leave that source's stream limit unlimited. Channels DVR would count regular
  channels against a limit too, and stop tuning before the fallover happens.
- The tune stays with ah4c if Built-in Capture can't play the channel or
  FastChannels can't read ah4c's tuner status. If Built-in Capture is full as
  well, the tune fails.
- ah4c counts a tuner as free even if its encoder is down or unconfigured, so
  remove unused tuners from ah4c (`NUMBER_TUNERS`), or tunes will keep going to
  them instead of falling over.

## ADBTuner

[ADBTuner](https://adbtuner.github.io/) is a separate project, not part of
FastChannels. Like ah4c, it manages several Android TV / Fire TV devices and
HDMI encoders, picks a free one for each tune and relays that encoder's stream.
Use this if you already run ADBTuner, for example alongside channels from other
apps.

FastChannels sets ADBTuner up through ADBTuner's API:

- a **FastChannels Player** configuration. On a tune it asks FastChannels to
  start the Player on the device ADBTuner picked, waits for the Player to come to
  the front, and afterwards stops the Player and goes to the home screen;
- a passthrough list, **FastChannels Bridge**, that polls FastChannels'
  `/m3u/fc-player/adbtuner-source` playlist. ADBTuner keeps it up to date, so new
  and removed channels (event channels included) need nothing from you.

Then you add a feed's ADBTuner playlist to Channels DVR. Each of its channels
points at ADBTuner's `/stream/passthrough/<list>/<channel>`.

1. Set up ADBTuner itself and add your tuners (device + encoder) there.
   Install FastChannels Player on those devices (Step 4) and make sure the
   FastChannels server can reach them over ADB (Step 2): FastChannels starts the
   Player, so it needs the same ADB access ah4c setups do.
2. On the **Bridge** page, open **ADBTuner** and turn it on. Enter the ADBTuner
   URL (for example `http://192.168.1.30:7968`) and **Save**. If ADBTuner's
   authentication is on, also enter its API key (ADBTuner **Settings**).
3. Check **FastChannels address for ADBTuner**. ADBTuner and the devices must
   both reach it, so use a LAN address, not `localhost`. Click
   **Set up ADBTuner**. The card then lists ADBTuner's tuners and how many
   channels the list has.
4. Turn on **Bridge mode** if it isn't, and run the Stream Audit of your DRM
   sources so their channels are marked for the bridge.
5. On **Feeds**, pick the **ADBTuner** tab of a feed and add its playlist to
   Channels DVR as an **MPEG-TS** custom source, with the feed's EPG.

Run **Set up** again after changing the FastChannels address. It updates the
same configuration and list, so the channel URLs in your DVR stay the same.
Pointing FastChannels at a different ADBTuner makes a new list there, so re-add
the playlist in that case.

ADBTuner checks playback itself (the Player in front, then an active video
decoder), so FastChannels doesn't need its device list for these tunes, and
ADBTuner tuners don't appear as ah4c tuners on the Bridge page.

## 5. Add the feed to Channels DVR

Open `/admin/feeds` in FastChannels. Under **Bridge outputs**, each feed
includes up to two hardware-capture sections, depending on which capture
method(s) you've set up:

- **Single-port HDMI Capture** — the Single-port HDMI Capture path, with ready-to-use M3U and EPG
  URLs.
- **ah4c Capture** — the same channels, routed through ah4c instead, only
  shown once ah4c support is configured.

Both are bridge-only — just the channels that actually need the device
trigger, not your entire channel catalog or even the whole source. They're
meant to be imported alongside your regular feed M3U (which already excludes
these), not instead of it. Use whichever one matches your capture method —
importing both into Channels DVR at once would register the same channels
twice.

Click **📺 Add Single-port HDMI Capture to Channels DVR** (or **📺 Add ah4c Capture to
Channels DVR**) in the section you're using to register the source(s)
automatically — Channels DVR is set to the correct MPEG-TS stream format for
you. If you'd rather add it by hand (or Channels DVR isn't reachable from
FastChannels), copy the M3U/EPG URLs shown and add them as a custom M3U and
XMLTV source yourself; see the MPEG-TS note below if you do.

## Stream limits and PrismCast fallback

Single-port HDMI Capture is one device and one encoder, so it can only show one channel at
a time. FastChannels doesn't arbitrate that: every tune simply retunes the
device. Out of the box, a second viewer — or a recording starting — changes
the channel for everyone already on the capture card, including a recording
in progress.

Channels DVR already has the tools to prevent this. Each custom source has a
**stream limit**, and when a source is at its limit Channels DVR tunes the
same channel from the next source that carries it. Setting that up takes two
things in Channels DVR, not in FastChannels:

1. **Set the stream limit on the capture source.** In Channels DVR, edit the
   `FastChannels <feed> Android Bridge` source and set its stream limit to
   `1`. For ah4c Capture, set it to the number of tuners ah4c has. Re-pushing
   the feed from FastChannels later keeps the limit you set.
2. **Optionally add PrismCast as the fallback.** If PrismCast is also
   configured, click **📺 Add PrismCast to Channels DVR** on the *same feed*,
   give that source a stream limit matching what your PrismCast host can
   actually encode at once (a low-power box may only manage one), and order
   the sources in Channels DVR so the capture source has priority over the
   PrismCast one.

Because both outputs come from the same feed, they share channel numbers and
channel IDs. Channels DVR treats them as one channel with two ways to tune
it, so the guide shows no duplicates and viewers don't choose a bridge. The
first tune takes the capture card; the next one rolls over to PrismCast
within about a second. Once every source is at its limit, further tunes get
Channels DVR's "tuner unavailable" error rather than stealing a stream.

Things to get right:

- **Use one feed for everything that shares the capture card.** Stream limits
  are per Channels DVR source. If Sling lives in one feed and Amazon in
  another, each feed's capture source gets its own limit and they will still
  retune the same device out from under each other. Put every Single-port HDMI Capture
  channel in a single feed.
- **Prefer Guide Mode "One mixed playlist".** With the default *Separate
  standard + Gracenote playlists*, each bridge output registers as two
  Channels DVR sources (`… Android Bridge` and `… Android Bridge Gracenote`),
  each with its own limit — so a limit of `1` on both still allows two
  simultaneous tunes on one capture card. Mixed mode (Channels DVR 2026.08.25
  or newer) collapses them into one source, and one limit covers everything.
- **Fallback only covers channels both bridges carry.** A channel that only
  Single-port HDMI Capture can play has nowhere to roll over to and gets "tuner
  unavailable" while the card is busy.

No PrismCast? [Built-in Capture](builtin-capture.md) is the other hardware-free
option, running inside FastChannels itself.

## Troubleshooting

### Tuner Unreachable

Confirm that the capture URL points directly to a specific channel and contains:

```text
/channels/<N>/stream.mpg
```

Do not use the device's `channels.m3u` playlist URL.

### Detected MPEG-TS instead of HLS playlist

Only applies if you added the source to Channels DVR by hand — the **Add to
Channels DVR** button already sets this correctly. Open the capture source's
settings in Channels DVR and set its stream format to **MPEG-TS/TS**, not HLS.
The capture pass-through uses MPEG-TS.

### ADB connection times out

- Make sure the Fire TV or Android TV device is online and its IP address has
  not changed.
- Confirm that ADB debugging is still enabled.
- Check the TV screen for a new authorization prompt.
- Run `adb connect <device-ip>:5555` again.

### device unauthorized / `$ADB_VENDOR_KEYS is not set`

This means the TV has not approved *this particular* adb client yet — usually
FastChannels itself, connecting from inside its own container with its own
key, separate from any adb key on your PC. Trigger the install/test action
again and watch the TV screen for the authorization prompt, then approve it.
You must be able to see the screen when this happens; it cannot be approved
after the fact or from a capture/bridge feed.

### No FastChannels Player release is bundled

Official release images include the player APK. If the install button reports
that no release is bundled, confirm that the running container is the current
release rather than an older or locally built image. You can still use the
[manual APK fallback](#manual-fallback-install-a-downloaded-apk).

# Choosing a bridge method

Some channels use DRM, so Channels DVR and other IPTV players can't play them
directly. The **Bridge** plays those channels somewhere that can (Chrome, or a
Fire TV / Android TV device), records the picture, and hands your DVR a normal
stream.

There are several ways to do that. **Most people only need one**, and for most
people it's the first one below.

The Bridge doesn't remove or get around DRM. Each method plays the channel with
a real Widevine player after the provider's license server approves it, so you
still need your own subscriptions and sign-ins.

## The short answer

| If you have… | Use | Why |
|---|---|---|
| Just your FastChannels server | **[Built-in Capture](builtin-capture.md)** | Nothing to buy or run. Turn it on from the Bridge page. |
| A Fire TV / Android TV device **and an HDMI encoder** | **[ah4c Capture](fc-player-setup.md#ah4c-capture-multi-tuner)** | Best picture: the device's hardware DRM gets full HD, and nothing is re-encoded in software. |

Start with Built-in Capture. If you later add a device and an encoder, move the
channels that look better that way to ah4c.

## Other options

These work, but they suit particular setups. Pick one only if it matches yours.

| Method | Use it if… |
|---|---|
| **[Single-port HDMI Capture](fc-player-setup.md#1-set-up-and-test-single-port-hdmi-capture)** | You want to try one device with a USB capture dongle that Channels DVR already reads. One stream at a time. |
| **[ADBTuner](fc-player-setup.md#adbtuner)** | You already run ADBTuner, for example for channels from other apps. |
| **[External tuners](external-tuner-api.md)** | You run APITuner or another tuner that controls its own devices. |
| **[Charon](charon.md)** | You have a Windows PC that stays on and want its GPU to do the work instead of your server. |
| **[PrismCast](prismcast-mac.md)** | You already run PrismCast, or want to use a Mac's hardware. |

## How they compare

| | Built-in Capture | ah4c Capture | Charon / PrismCast | Single-port / ADBTuner / External |
|---|---|---|---|---|
| Extra hardware | None | Android TV device + HDMI encoder per tuner | A Windows PC (Charon) or Mac/PC (PrismCast) | Android TV device + encoder |
| Picture | Up to 1080p; some providers SD in Chrome | Full HD, device hardware DRM | Up to 1080p; Chrome rules apply | Full HD, device hardware DRM |
| Streams at once | Your server's tuners (CPU/GPU bound) | One per device + encoder | That machine's tuners | One per device (Single-port: one) |
| Load on your server | Yes (Chrome + encoding) | Almost none | None | Almost none |
| Sources | Every DRM source in FastChannels* | The sources verified on FastChannels Player | Every DRM source except sign-in sites such as YouTube TV | The sources verified on FastChannels Player |

\* A few providers refuse Chrome on Linux; the Bridge page's **Works with** list
shows which sources each method covers on your server.

## Good habits

- **One method per channel.** Every method carries the same DRM channels, so
  adding two of them to Channels DVR lists each channel twice. The exception is
  a deliberate fallback (next point).
- **Fallback, if you want it.** ah4c can hand a tune to Built-in Capture when
  all of its devices are busy (**Use Built-in Capture when all tuners are
  busy** on the ah4c panel, with the whole-feed source). For other pairs, add
  both from the *same feed* and order the sources in Channels DVR so the
  preferred one comes first.
- **Bridge mode on, then audit.** A method does nothing until **Bridge mode**
  is on (top of the Bridge page) and a **Stream Audit** has found the DRM
  channels (Sources page).
- **Use one source per feed.** On a feed with one mixed playlist, the **Add whole feed as
  one source** button on Feeds puts standard and DRM channels in one Channels
  DVR source. Built-in Capture, ah4c and Charon turn a tune away themselves
  when they're full, so that source needs no stream limit.
- **Set stream limits for Single-port.** It has one device, so give its
  Channels DVR source a limit of `1`, or a second tune changes the channel
  under a recording.
- **Check your Server URL.** Methods that run on another machine (ah4c,
  Charon, PrismCast, the devices themselves) reach FastChannels at
  **Settings > FastChannels Server URL**, so it must be the LAN address, not
  `localhost`.

## Still not sure?

Turn on Built-in Capture, add one DRM source, run its Stream Audit and play a
channel. If the picture and your server's load are fine, you're done.

## One bridge choice per source

The Bridge page has a **Which bridge each source uses** section under the method
cards. Each DRM-capable source is **Auto** by default: every enabled method that
serves it carries its DRM channels. Pick one method, such as **Charon** or
**External tuners (APITuner)**, to keep that source's DRM channels on that method
only. The other methods' playlists and direct play routes leave them out (the
three Player methods share one callback route, so it accepts any Player method). If
the chosen method is switched off or not configured, those channels stay out
of the outputs until it is set up; Auto is the setting that lets another
enabled method carry them. The Bridge page only offers methods that can serve
that source, and the source update API rejects other methods.

FastChannels also serves one combined bridge playlist at `/channels.m3u8` (also
`/m3u/bridge`) that follows these choices. Charon entries point at FC's Charon play
route, External tuner entries use the URLs from the playlist URL saved on the
External tuners card, and the other methods use their own play routes. Without that
playlist URL, a source assigned to External tuner is left out of `/channels.m3u8`
(the External tuner API still works). An Auto
channel gets one URL: the first ready method in this order — External tuner (when
its playlist has the channel), ah4c, ADBTuner, HDMI Capture, Built-in Capture,
PrismCast, then Charon. Tune-time event matches use the same order without the
External tuner. Add that one URL to Channels DVR or another player instead of
adding a playlist per bridge.

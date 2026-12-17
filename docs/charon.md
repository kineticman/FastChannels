# Charon (beta)

[Charon](https://github.com/nuken/Charon) is a Windows app that plays web video
in real Google Chrome tuners and records them with Chrome's own encoder, which
uses the PC's GPU. With the Charon bridge method, FastChannels sends its DRM
channels to Charon: Charon's Chrome opens the channel's FastChannels player page,
plays it, and hands Channels DVR an MPEG-TS stream.

FastChannels still does everything else: the lineup, guide, channel numbers,
feeds and Gracenote. Charon is only the encoder.

It doesn't remove or get around DRM. Chrome decrypts the channel with its own
Widevine module after the provider's license server approves it, exactly as it
would on a desktop. Charon only records the picture and sound.

## Quick start

1. Install **Charon 1.1.6 or newer** on a Windows PC and start it.
2. In FastChannels, check **Settings > FastChannels Server URL** is this
   server's LAN address (for example `http://192.168.1.20:5523`), not
   `localhost`. Charon's Chrome loads channels from that address.
3. Open **Bridge** (Advanced mode), pick **Charon**, enter the Charon address
   (for example `http://192.168.1.50:48590`) and click **Save**.
4. Copy the address shown under **Add this to Charon's Trusted Origins** and
   add it in Charon (dashboard at `http://<charon-pc>:48590`, or the Charon
   window). Save it there.
5. Click **Test setup**. Charon plays a Widevine test video; every line should
   get a check mark.
6. Turn on the **Charon** switch, and **Bridge mode** at the top of the page.
7. Run a **Stream Audit** on your DRM sources (Sources page).
8. On **Feeds**, open the feed's **Charon** tab and click
   **Add Charon to Channels DVR**, or **Add whole feed as one source**.

## Why Trusted Origins

Chrome only allows DRM (Widevine) on HTTPS pages or on `localhost`. Charon runs
on another computer, so it loads FastChannels over plain `http://` on your LAN,
where Chrome would refuse. An address in Charon's Trusted Origins is treated as
secure, so DRM plays. The list is also an allowlist: Charon only plays pages from
addresses on it.

The address has to match exactly: same `http`/`https`, host and port as your
FastChannels Server URL.

## Add it to Channels DVR

Charon sends MPEG-TS, so its Channels DVR sources are **MPEG-TS** sources. The
**Add** buttons on Feeds set this up for you.

- **Charon** tab: the feed's DRM channels only. Add it *as well as* the
  standard playlist.
- **Add whole feed as one source** (feeds with one mixed playlist): standard and
  DRM channels in one source. Standard channels play straight from their
  streams; DRM channels go through Charon when tuned.

No stream limit is needed. When all of Charon's tuners are busy, Charon turns
the new tune away and the other channels keep playing. Set Charon's
**Max Tuners** to what your PC can handle.

## What works

Every DRM source PrismCast can play, including the ones Built-in Capture's Linux
Chrome can't (Windows Chrome is accepted by more license servers). Sites that
need a sign-in inside the browser, such as YouTube TV, stay on Built-in Capture.
Charon has its own providers for those.

## Troubleshooting

Run **Test setup** first. It tells you which step fails and what to change.

- **"No answer from Charon"**: Charon isn't running, the address or port is
  wrong, or Windows Firewall is blocking it. Allow Charon on private networks.
- **"not in Charon's Trusted Origins"**: add the exact address the test shows,
  save in Charon, and test again.
- **"the test page never loaded"**: Charon's PC can't reach FastChannels. Open
  the FastChannels Server URL in a browser on that PC.
- **"Chrome offered no Widevine"**: the Trusted Origin doesn't match the
  Server URL exactly. Fix it and restart Charon.
- **Black or frozen picture on one source**: try the same channel with the
  **Preview** button in FastChannels on the Charon PC's Chrome. If it fails
  there too, the source is the problem, not Charon.

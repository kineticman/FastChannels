# PrismCast on a Mac

[PrismCast](https://github.com/hjdhjd/prismcast) plays DRM channels in the Mac's
own Chrome and captures them, with the Mac's hardware doing the video encoding.
FastChannels keeps running in Docker; PrismCast runs on macOS itself.

This is the way to use a Mac's hardware for DRM channels: Docker on a Mac can't
reach its GPU, so [Built-in Capture](builtin-capture.md#arm-and-mac) there
encodes on the CPU.

> **Not yet tried on a Mac.** The FastChannels settings here were tested with
> PrismCast installed outside Docker on an ARM Linux server, where a DRM channel
> played. The Mac install steps come from PrismCast's documentation. Please
> report anything that doesn't match.

## Before you start

- FastChannels running in Docker **on the same Mac**, with port 5523 published
  (`-p 5523:5523`, as in the standard compose file). DRM only plays from
  `http://127.0.0.1` or HTTPS, so a PrismCast on the same Mac is the simple case.
- Google Chrome installed on the Mac.
- A logged-in desktop session. PrismCast drives a real Chrome window.
- The Mac set not to sleep while you expect it to record.
- The Mac's network address (for example `192.168.1.50`). Give it a fixed or
  reserved address so it doesn't change.

## 1. Install PrismCast on the Mac

With [Homebrew](https://brew.sh):

```bash
brew install hjdhjd/prismcast/prismcast
prismcast service install
```

The second command runs PrismCast in the background and starts it when you log
in. Its web page is at `http://localhost:5589`. Use version 1.14.0 or newer.

In **System Settings → Privacy & Security → App Management**, allow Node.js, as
PrismCast's own help asks. If macOS asks whether to accept incoming network
connections, allow it.

For other install methods and updates, see
[PrismCast's README](https://github.com/hjdhjd/prismcast#readme).

## 2. Connect FastChannels to it

In FastChannels, switch to **Advanced** mode (top right), open **Bridge** and
pick **PrismCast**.

| Setting | Enter | Who uses it |
|---|---|---|
| **PrismCast server URL** | `http://<your Mac's address>:5589` | FastChannels and your DVR, to reach PrismCast |
| **Address PrismCast uses to reach FastChannels** | `http://127.0.0.1:5523` | PrismCast's Chrome, to load the player page |

The two are different on purpose. Don't use `127.0.0.1` for the server URL:
inside Docker it means the container, not the Mac. Don't use the Mac's network
address for the second one: DRM won't play over plain HTTP from it.

Click **Save**, turn on PrismCast's switch, and turn on **Bridge mode** at the
top of the page.

## 3. Find your DRM channels and test

1. On **Sources**, run a **Stream Audit** on your DRM sources. This is what finds
   their DRM channels.
2. Back on the PrismCast panel, click **Test setup**. The last check, **End-to-end
   capture**, should say the full chain works.

   A **URL consistency** warning is expected with this setup: it is there for
   PrismCast running in its own container, and doesn't apply to PrismCast
   installed on the Mac. Ignore its `network_mode: host` advice too.

## 4. Add the channels to your DVR

On **Feeds**, open the feed's **PrismCast** tab and click
**Add PrismCast to Channels DVR**.

Provider sign-ins stay in FastChannels; set them up there as usual.

## If something doesn't work

- **Test setup fails:** check that `http://<your Mac's address>:5589` opens from
  another device, and that PrismCast is running (`prismcast service status`).
- **A channel loads but shows a DRM or license error:** check the second address
  is exactly `http://127.0.0.1:5523`.
- **The picture is boxed in with black borders:** update PrismCast to 1.14.0 or
  newer.
- **Nothing plays after a restart:** log in to the Mac; PrismCast starts at login.

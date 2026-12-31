# Built-in Capture (beta)

Built-in Capture plays DRM channels in a copy of Google Chrome that runs inside
the FastChannels container, records what it shows, and hands Channels DVR a
normal HLS stream. There's no second container, Android device or HDMI encoder
to set up: you turn it on from the Bridge page.

It doesn't remove or get around DRM. Chrome decrypts the channel with its own
Widevine module after the provider's license server approves it, exactly as it
would on a desktop, and FastChannels only records the picture and sound.

## Quick start

1. Check you have a 64-bit Intel or AMD server
   ([Before you start](#before-you-start)). On an Apple Silicon Mac or another
   ARM machine, read [ARM and Mac](#arm-and-mac) first (experimental).
2. In the admin UI, switch to **Advanced** mode (top right) and open **Bridge**.
3. Pick **Built-in Capture**, turn on its switch, and click **Install**.
4. Turn on **Bridge mode** at the top of the Bridge page.
5. Run a **Stream Audit** on your DRM sources (Sources page).
6. On **Feeds**, open the feed's **Built-in** tab and click
   **Add Built-in to Channels DVR**.

Optional: [pass in your GPU](#use-your-gpu) to cut CPU use roughly in half
(not on a Mac or ARM machine, which encode on the CPU).

**On this page:** [Before you start](#before-you-start) ·
[Recommended hardware](#recommended-hardware) ·
[Turn it on](#turn-it-on) · [Add it to Channels DVR](#add-it-to-channels-dvr) ·
[Use your GPU](#use-your-gpu) · [Windows](#windows) · [ARM and Mac](#arm-and-mac) ·
[What works](#what-works) · [Which method to use](#which-method-to-use) ·
[Updating and removing](#updating-and-removing) ·
[Troubleshooting](#troubleshooting)

## Before you start

- **A 64-bit Intel or AMD server running Linux** (or Windows; see
  [Windows](#windows)). ARM machines, Apple Silicon Macs included, are
  experimental; see [ARM and Mac](#arm-and-mac).
- **About 250 MB of disk** on your FastChannels data volume. Chrome comes
  straight from Google when you turn the feature on, plus a few helpers
  (PulseAudio and FFmpeg) from Debian. FastChannels doesn't ship Chrome itself.
- **CPU for each channel playing at once.** Recording and re-encoding video is
  real work. Rough numbers at the default 720p 60 fps:

  | Server | CPU encoding | With the GPU ([below](#use-your-gpu)) |
  |---|---|---|
  | Intel N95 mini PC (4 cores) | about 2.5 cores per channel | about 1.2 cores |
  | AMD Ryzen 7 7735HS (8 cores / 16 threads) | about 1.2 cores | about 0.7 cores |

  Each tuner also uses memory: about 0.8 GB while playing at 720p, and about
  0.6 GB while waiting for a channel (see *Between channels* below to free
  that). **Settings → System** shows what Built-in Capture is using right now.
  Capture runs at a lower priority than the rest of FastChannels, so scrapes
  and the admin pages stay responsive while it works.

## Recommended hardware

If you're buying a mini PC for this, **run Linux on it**: capture works best
there, and Ubuntu is a good choice. Windows works through Docker, with more
setup and memory needs (see [Windows](#windows)).

| | 1–2 tuners | 3–4 or more, or 1080p |
|---|---|---|
| Processor | Intel N95, N100 or N150 class | AMD Ryzen 7 with Radeon 680M (6800H, 7735HS) or faster |
| Memory | 8 GB, 16 GB for headroom | 16 GB or more |
| Storage | 256 GB SSD | 256 GB SSD or larger |
| Network | wired Ethernet | wired Ethernet |

These are starting points, not guarantees. We have measured the N95 and the
Ryzen 7 7735HS (table above); the N100 and N150 are similar to the N95 but not
tested. On a 4-core mini PC, keep 1080p to one tuner. Many mini PCs have
soldered memory, so buy what you need up front. Recordings are stored by your
DVR, so size its disk separately.

## Turn it on

1. Open **Bridge** and pick **Built-in Capture** in the list on the left. New
   installs start in Lite mode, which hides the **Bridge** page: switch to
   **Advanced** with the **Lite mode / Advanced mode** menu at the top right of
   the admin UI (or **Settings → Interface**) first.
2. Turn on its switch. The first time, the panel asks before downloading and
   says whether it found a GPU to encode with. If it didn't, it shows the
   change to make ([Use your GPU](#use-your-gpu)); you can do that before or
   after installing. Click **Install** and the panel shows each step (download,
   install, start the tuners), then refreshes itself when it's ready, usually
   within a minute or two. You can leave the page while it runs.
3. Turn on **Bridge mode** at the top of the page if it isn't on already.
   Without it, DRM channels stay disabled no matter which methods are on.
4. Make sure your DRM sources have had a **Stream Audit** (Sources page). The
   audit is what finds each source's DRM channels; the **Works with** list at
   the bottom of the panel shows how many are ready per source.

Then choose:

- **Tuners:** how many channels can play at once, 2 by default and up to 8.
  Each one costs the CPU and memory above, so only go higher on a server with
  room: about 1.2 to 2.5 CPU cores per playing tuner at 720p 60 fps, or 0.7 to
  1.2 with a GPU. Your streaming accounts' own limits on simultaneous streams
  still apply.
- **Quality:** *720p 60 fps* is the default and the best fit for sports and
  news. *720p 30 fps* is lighter on a small server. The 1080p options need a
  fast CPU: Chrome decoding a 1080p channel takes about two cores on its own,
  even with GPU encoding. On a 4-core mini PC (Intel N95), keep 1080p to one
  tuner; three 1080p tuners overloaded it and slowed FastChannels itself.
- **Encoder:** leave it on *Auto*. It uses your GPU when FastChannels can see
  one, and the CPU otherwise.
- **Between channels:** *Keep Chrome ready* (the default) leaves each tuner's
  Chrome open, so a channel starts in about 10 seconds; each tuner keeps about
  0.6 GB of memory in use, even when nothing is playing. *Close Chrome when
  idle* frees that memory after 5 minutes with nothing playing, and the next
  channel takes about 8 seconds longer to start while Chrome opens.

- **Startup buffer:** *Standard* is the default. *Faster start* shows a picture
  about 3 seconds sooner, but holds less video in reserve, so it is more likely
  to pause on a weak network or a busy machine. Applies from the next channel
  that starts.

- **Smoother motion:** off by default, experimental. Turn it on if sports or
  scrolling text stutters for a few seconds, clears up, and stutters again.
  Normally the screen is grabbed on a timer that slowly drifts against Chrome's own
  drawing, and when the two meet a frame is repeated and the next one lost. This
  setting grabs each picture when Chrome draws it instead. It works with CPU and
  GPU encoding, uses about the same CPU, and needs a 60 fps quality. If it fails,
  the channel carries on with the normal grab. Applies from the next channel that
  starts.

- **Stream format:** *HLS* is the default. *MPEG-TS* is experimental: try it if
  Channels DVR times out when a channel starts (it waits only about 15 seconds
  for HLS, but longer for an MPEG-TS stream that has already answered). It
  changes the links in the Built-in Capture playlists, so add them to Channels
  DVR again afterwards, or set the source's stream format to MPEG-TS yourself.
  The single whole-feed playlist stays HLS.

Changes to tuners, quality or encoder wait until nothing is playing, so they
never cut off someone who's watching.

## Add it to Channels DVR

Your capture playlists are on **Feeds**. Each feed's *Bridge-only (DRM)*
section has a **Built-in** tab with two ways to add it:

- **Add Built-in to Channels DVR** registers just this feed's DRM channels as
  their own source, next to the feed's regular source. FastChannels sets the
  format (HLS) and the guide for you. It doesn't set a stream limit: when every
  tuner is busy, FastChannels turns the extra DRM channel away within about 10
  seconds. If you'd rather Channels DVR refuse it straight away, set the
  source's stream limit to your number of tuners in Channels DVR; adding the
  feed again keeps your value.
- **Add whole feed as one source** (feeds with one mixed playlist)
  replaces the feed's regular source with one that carries everything: free
  channels play directly and DRM channels go through Built-in Capture. There's
  no stream limit, because FastChannels turns a DRM channel away itself when all
  its tuners are busy, while free channels keep playing. Afterwards the Feeds
  page offers to remove the sources this one replaces.

Older feeds still on separate standard and Gracenote playlists, which are
[being retired](gracenote-mixed-guide.md), get two Built-in
playlists (standard and Gracenote), like their regular ones; the button adds
both. If you set stream limits on them, Channels DVR counts the two separately,
so between them they can still ask for more streams than you have tuners
(FastChannels turns the extras away). Switching the feed to one mixed playlist
avoids that with a single source.

**Adding it by hand:** copy the URLs from the Built-in tab and add them as a
custom channels source with stream format **HLS**, the feed's EPG URL as the
XMLTV guide (optionally, a stream limit equal to your number of tuners).
To cover every DRM channel, use the Default feed's
`/feeds/default/m3u/capture/mixed` with `/feeds/default/epg.xml`; for only some of them,
make a feed. The older `/m3u/capture` and `/m3u/capture/gracenote` pair still works
for now, but its Gracenote half is [being retired](gracenote-mixed-guide.md).

**What to expect:**

- The first tune of a channel takes about **10 seconds** while Chrome loads it.
- With one tuner, changing channel takes about **15 seconds**: the old channel
  is let go once Channels stops asking for it, then the new one starts.
- The picture runs about 6–10 seconds behind live.
- When the last viewer leaves, the tuner is freed within a minute.
- When every tuner is busy, a new DRM channel is refused within about 10
  seconds (Channels shows it as unavailable).

## Use your GPU

**On a Mac or an ARM machine, skip this section** and don't add any of these
lines: capture encodes on the CPU there, and the lines can stop the container
from starting. See [ARM and Mac](#arm-and-mac).

With an Intel (Quick Sync) or AMD GPU, the video encoding moves off the CPU. On
the Intel N95 above, that took the encoder from about 180% CPU to about 35% and
made 720p 60 fps smooth. Picture quality is about the same as CPU encoding.

Docker only lets a container use the GPU if you pass it in. Once you do,
FastChannels installs the GPU drivers itself and tests the GPU, and the panel's
**Encoder** line says *Using your GPU (Intel)*, *(AMD)* or *(NVIDIA)*. If the
test fails, it says *Using CPU (GPU didn't work)* and carries on with the CPU,
so it's safe to try.

On Windows, see [Windows](#windows) instead; the GPU is passed in differently
there.

### Intel or AMD

First check that your server has a GPU device: run `ls /dev/dri` on the host.
If the folder doesn't exist, don't add the lines below, because Docker refuses
to start a container whose device is missing. That's also why this isn't on in
the default compose file; it's there as a commented-out example.

**Docker Compose:** add this to the FastChannels service and recreate the
container (`docker compose up -d`):

```yaml
    devices:
      - /dev/dri:/dev/dri
```

**`docker run`:** remove the container and run your usual command again with
`--device /dev/dri:/dev/dri` added. Your data is in the `/data` volume, so
nothing is lost:

```bash
docker stop fastchannels && docker rm fastchannels
docker run -d \
  --name fastchannels \
  -p 5523:5523 \
  -v fastchannels_data:/data \
  -v fastchannels_adb:/root/.android \
  --device /dev/dri:/dev/dri \
  --restart unless-stopped \
  ghcr.io/kineticman/fastchannels:latest
```

Keep your own `-p` and `-v` values. Compose is easier to keep track of as
options pile up; see
[Moving from docker run to Docker Compose](../README.md#moving-from-docker-run-to-docker-compose).

**Portainer:**

- *Deployed as a stack* (Stacks in the left menu): open the stack, click
  **Editor**, add the two `devices:` lines above under `fastchannels:` (line
  them up with `ports:` and `volumes:`), then click **Update the stack**.
- *Deployed as a single container* (Containers in the left menu): open the
  container, click **Duplicate/Edit**, go to **Runtime & Resources** under
  *Advanced container settings*, click **add device**, enter `/dev/dri` for
  both the host and the container path, then click **Deploy the container** and
  confirm replacing it. Your data stays in its volume.

Portainer on Windows (Docker Desktop) is different: don't use the `/dev/dri`
lines above. See [Windows](#windows).

Unraid, Proxmox, Synology and others: see
[Other platforms](#other-platforms).

**Intel's non-free driver.** FastChannels installs Intel's free video driver.
Some Intel chips, such as 7th-generation Core (Kaby Lake), can't encode with it.
When the test encode on an Intel GPU fails, FastChannels automatically installs
Intel's non-free driver from Debian's own repository and tests again. It keeps
that driver only if the GPU then encodes, and puts the free one back if not. The
Encoder line and **GPU diagnostics** say when it's in use.

**Intel HuC firmware.** Some older Intel chips, such as a 6th-generation Core
i5-6500, also need the host to load Intel's HuC firmware before they can encode.
If the Encoder line still says the GPU didn't work, run these on a Debian or
Ubuntu **host** (not inside the container), then reboot:

```bash
echo "options i915 enable_guc=2" | sudo tee /etc/modprobe.d/i915-guc.conf
sudo update-initramfs -u
```

After the reboot, `sudo dmesg | grep -i huc` should include a line saying HuC is
`authenticated`. Lines saying GuC submission is disabled are normal with this
setting. To undo it, delete that file, run `sudo update-initramfs -u` again and
reboot. NAS systems such as Synology usually don't let you change this.

### NVIDIA (experimental)

NVIDIA cards encode through NVENC. This has been confirmed on Windows with
Docker Desktop and an RTX 2070 Super (see [Windows](#windows)), and on Linux,
including Unraid with a Quadro P400. It has had less testing than Intel and AMD,
so please report how it goes.

These steps are for Linux. On Windows, see [Windows](#windows).

1. Install the NVIDIA driver and the
   [NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html)
   on the server (the same setup Plex or Jellyfin use for NVIDIA).
2. Add this to the FastChannels service in your compose file (in Portainer, the
   stack's **Editor**) and recreate the container:

   ```yaml
       runtime: nvidia
       environment:
         - NVIDIA_VISIBLE_DEVICES=all
         - NVIDIA_DRIVER_CAPABILITIES=compute,video,utility
   ```

   `video` is the part that matters: it's what makes the encoder available
   inside the container. With `docker run`, add these flags instead:

   ```bash
     --runtime=nvidia \
     -e NVIDIA_VISIBLE_DEVICES=all \
     -e NVIDIA_DRIVER_CAPABILITIES=compute,video,utility \
   ```

3. The **Encoder** line should then say *Using your GPU (NVIDIA)*. If it says
   the NVIDIA encode test failed, the Logs page has the reason (look for
   `[capture]` lines).

### More than one GPU

FastChannels uses one GPU. There is no setting to pick it: it uses what you pass
into the container. With both an Intel or AMD GPU and an NVIDIA card passed in,
the first one in `/dev/dri` is tried first. To choose, pass in only the one you
want, then recreate the container:

| To use | Pass in |
|---|---|
| NVIDIA instead of Intel or AMD | The [NVIDIA](#nvidia-experimental) settings, with the `/dev/dri` lines removed |
| Intel or AMD instead of NVIDIA | `/dev/dri`, with the NVIDIA settings removed. If `/dev/dri` also lists the NVIDIA card, pass only the other device |
| One of two Intel or AMD GPUs | Only that device, for example `- /dev/dri/renderD129:/dev/dri/renderD129` |

On Docker Desktop for Windows these lines don't choose an Intel or AMD GPU; see
[If the PC has more than one GPU](#windows) under Windows instead.

**GPU diagnostics** shows which chip each `renderD` number is, and when it finds
two GPUs, **Switching GPUs (optional)** gives you the lines to use. If the GPU in
use works, nothing needs changing. The numbers can change after a hardware
change or sometimes a reboot, so run it again if the wrong GPU is picked.

### Other platforms

Every setup comes down to the same thing: pass `/dev/dri` into the container
(Intel/AMD), or use the NVIDIA runtime (NVIDIA). Where to do that:

- **Unraid:** open the FastChannels container's **Edit** page, click
  **Add another Path, Port, Variable, Label or Device**, choose **Device**, and
  enter `/dev/dri`. Then click **Apply**. (Or switch to **Advanced View** and add
  `--device=/dev/dri` to **Extra Parameters**.) For NVIDIA, install the
  **Nvidia-Driver** plugin first, add `--runtime=nvidia` to **Extra Parameters**,
  and add two **Variables**: `NVIDIA_VISIBLE_DEVICES` = `all` and
  `NVIDIA_DRIVER_CAPABILITIES` = `compute,video,utility`.
- **Proxmox (Docker inside an LXC):** the GPU has to reach the LXC before Docker
  can pass it on, so there are two steps. First give the LXC the GPU: on Proxmox
  8.2 or newer, select the LXC, go to **Resources → Add → Device Passthrough**,
  and add `/dev/dri/renderD128` (and `/dev/dri/card0`). Restart the LXC and
  check that `ls /dev/dri` inside it lists them. Then add `/dev/dri` to the
  FastChannels container as in [Intel or AMD](#intel-or-amd). If the
  **Encoder** line says *Using CPU (GPU didn't work)*, the device usually
  reached the LXC without permission to use it; the Logs page has the reason
  (look for `[capture]` lines).
- **Synology:** in **Container Manager**, create a **Project** and paste the
  compose file from the README, with the `devices:` lines added. A container
  made through the plain Container Manager **Container** screen has no way to
  pass `/dev/dri`. If you'd rather use SSH, create it with `docker run` or
  `docker create` and include `--device /dev/dri:/dev/dri`; without that flag
  there is no hardware GPU. Only Synology
  models with an Intel CPU have `/dev/dri`. On models with an ARM CPU, leave the
  `devices:` lines out; Built-in Capture is experimental there and encodes on the
  CPU (see [ARM and Mac](#arm-and-mac)). Synology's website lists the CPU for
  each model.
- **TrueNAS SCALE, CasaOS / ZimaOS, Dockge, Komodo** and other tools that take
  a compose file: paste the compose file from the README into the tool's custom
  app or compose editor, with the `devices:` lines added.

### Checking whether the GPU works

On the Bridge page, click **GPU diagnostics** next to the Encoder line. It lists
what reached the container (GPU devices, drivers, memory, CPU), runs a short test
encode and shows FFmpeg's own output if it fails, tells you what to fix, and
times the CPU and GPU encoders at 720p60. If you ask for help, click
**Copy report** and paste it into your post.

## Windows

Built-in Capture works on Windows with Docker Desktop. It has been tested on a
Ryzen 5 laptop, where it played DRM channels with picture and sound. Docker on
Windows runs containers inside a small Linux system, and that's all Built-in
Capture needs.

- **Use Docker Desktop** rather than
  [WSL Containers](FastChannels-Windows-11.md). With Docker Desktop you can
  set how much memory containers get and try GPU encoding (below). With WSL
  Containers you can't.
- **NVIDIA GPU:** Docker Desktop can pass an NVIDIA card straight through
  (this needs a current NVIDIA driver on Windows; you don't need to install the
  NVIDIA Container Toolkit). Add this to the FastChannels service and recreate
  the container:

  ```yaml
      deploy:
        resources:
          reservations:
            devices:
              - driver: nvidia
                count: all
                capabilities: [gpu]
      environment:
        - NVIDIA_DRIVER_CAPABILITIES=compute,video,utility
  ```

  With `docker run`: `--gpus all -e NVIDIA_DRIVER_CAPABILITIES=compute,video,utility`.

  Don't add `/dev/dxg` or `/dev/dri` for NVIDIA. Docker's own guide to
  [GPU support in Docker Desktop for Windows](https://docs.docker.com/desktop/features/gpu/)
  lists the requirements (a current NVIDIA driver, the WSL2 backend and
  `wsl --update`) and has a "Validate GPU support" step you can run first. The **Encoder** line should
  say *Using your GPU (NVIDIA)*. This was confirmed on Windows 11 with an RTX
  2070 Super: Built-in Capture installed Chrome, started two warm tuners and
  detected the GPU right away.
- **Intel/AMD GPU (experimental, and not available on every PC).** Windows
  doesn't hand these GPUs to containers the way Linux does, so the Intel/AMD
  setup above doesn't apply. **First, update WSL**: open PowerShell, run
  `wsl --update`, then restart Docker Desktop. An old WSL is a known reason for
  the GPU not showing up. (If the update itself fails, see
  [`wsl --update` fails on Windows](#wsl---update-fails-on-windows).) Then check
  that Docker's VM has a GPU render node:

  ```powershell
  docker run --rm --privileged alpine ls /dev/dri
  ```

  If it lists `renderD128` (or similar), carry on below. If it says `No such
  file or directory`, your VM has no render node, so Intel/AMD GPU encoding
  isn't possible there yet. Check for a Docker Desktop update too. Otherwise
  skip this and use the CPU, which handles two tuners fine on most modern PCs.

  If the node is there, add this to the FastChannels service and recreate the
  container:

  ```yaml
      devices:
        - /dev/dxg:/dev/dxg
        - /dev/dri:/dev/dri
      volumes:
        - /usr/lib/wsl:/usr/lib/wsl:ro
  ```

  Keep your existing `/data` volume line; this adds to it. With `docker run`,
  add `--device /dev/dxg --device /dev/dri -v /usr/lib/wsl:/usr/lib/wsl:ro`
  instead.

  If Docker refuses to start the container with `error gathering device
  information while adding custom device "/dev/dri": no such file or directory`,
  your Docker VM has no render node. Remove the `/dev/dri` line and the
  container will start, but GPU encoding needs that node, so Built-in Capture
  uses the CPU (x264) instead. Everything else in FastChannels never uses the
  GPU, so nothing is lost there.

  FastChannels then installs a newer graphics driver (Mesa 26) and tests the
  GPU, and the **Encoder** line should say *Using your GPU*. This goes through Microsoft's
  D3D12 video bridge, which has worked with an AMD Ryzen laptop GPU and with
  Intel UHD Graphics 770 (Core i5-12500 and i7-12700K) on Windows 11. In one
  user's tests the UHD 770 topped out at about five 1080p60 encodes at once
  (encoding only, before Chrome's own load), so four tuners fit but use most of
  it. If the test fails, Built-in Capture
  carries on with the CPU. Budget about 2–2.5 CPU cores per channel at 720p
  60 fps without the GPU.

  **If the PC has more than one GPU** (for example Intel graphics plus an AMD
  or NVIDIA card), `/dev/dxg` gives the container all of them, and the encoder
  uses whichever one Windows lists first. Passing in only one device doesn't
  change this on Windows. To see which GPU it picked, open **GPU diagnostics**
  and look at the `vainfo` line: it ends with the GPU's name, for example
  `Mesa Gallium driver … for D3D12 (Intel(R) UHD Graphics 770)`. To pick
  another, add part of its name to the FastChannels service and recreate the
  container:

  ```yaml
      environment:
        - MESA_D3D12_DEFAULT_ADAPTER_NAME=Intel
  ```

  Use `AMD` for an AMD card. (To encode on an NVIDIA card, use the NVIDIA
  settings above instead.)

  **Portainer on Windows:** this is the same compose file, so paste it into
  your stack's **Editor** and click **Update the stack**. Don't also follow the
  Linux Portainer steps above, which add `/dev/dri` on its own. Combining the
  two is the usual cause of the error above. A working stack looks like this
  (keep your own ports and volumes):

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
        - /usr/lib/wsl:/usr/lib/wsl:ro
      devices:
        - /dev/dxg:/dev/dxg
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

  This leaves out `/dev/dri`, so it starts on any Docker VM. Add the
  `- /dev/dri:/dev/dri` line under `devices:` only if the VM has a render
  node. If it doesn't, you get CPU encoding.
- **If something doesn't work, run GPU diagnostics** (Bridge page, next to the
  Encoder line). It lists what reached the container and what to try, and
  **Copy report** gives you something to paste into a help post. Please also say
  how you run FastChannels (compose, Portainer or `docker run`), your Docker
  Desktop and Windows versions and your GPU model, since the report can't see those.
- **Memory matters most.** Docker Desktop gets half of the PC's memory unless
  you change it, and each tuner needs about 0.8 GB on top of FastChannels
  itself. The test PC had 4 GB, so Docker got under 2 GB. It ran out of memory
  and the picture turned choppy after a minute. Use a PC with at least 8 GB
  (one tuner) or 16 GB (two). If Docker is short of memory, give it more in
  `%USERPROFILE%\.wslconfig` and then run `wsl --shutdown`:

  ```ini
  [wsl2]
  memory=6GB
  ```

## ARM and Mac

**ARM support is experimental.** Built-in Capture has been tried on a 64-bit ARM
Linux server, where it installed and played a clear channel and a DRM channel
(The Roku Channel). It has also been reported working on an Apple Silicon Mac
(M2 Max, Docker Desktop, 8 CPUs): Philo and Roku DRM channels played, two at
once, and an overnight recording passed, at about one CPU core per channel
(720p60). That is one user's Mac, and it hasn't been tried on a Raspberry Pi or
an ARM NAS. If you try it, please report how it goes.

What to expect:

- **CPU only.** GPU encoding isn't supported on ARM, so don't add any of the
  [GPU lines](#use-your-gpu) to your compose file. On a Mac, adding `/dev/dri`
  can stop the container from starting.
- **A Mac's GPU can't be used, whatever you set.** Docker on a Mac runs
  containers in a Linux virtual machine, and Apple's graphics chip and hardware
  video encoder can't be passed into it
  ([Docker says so](https://www.docker.com/blog/docker-model-runner-vllm-metal-macos/)
  of the Metal GPU). This applies to Intel and Apple Silicon Macs. To have
  hardware do the work instead, use
  [PrismCast installed on the Mac itself](prismcast-mac.md) or
  [FastChannels Player with HDMI capture](fc-player-setup.md).
- **At least 4 CPU cores.** In our test, 2 cores couldn't keep up with one
  720p 60 fps channel; 4 cores played it without stalls. We haven't measured two
  channels at once.
- **Memory:** about 0.8 GB per tuner on top of FastChannels.

Turn it on as usual ([Turn it on](#turn-it-on)). Before downloading, the panel
says that Built-in Capture is experimental on your machine; clicking **Install**
goes ahead. On Docker Desktop, first check the CPU and memory limits in
**Settings → Resources**. If something doesn't work, open the GPU diagnostics on
the Built-in Capture panel, click **Copy report** and include it when you ask
for help.

**To use the Mac's hardware instead:** run
[PrismCast](https://github.com/hjdhjd/prismcast) natively on the Mac, outside
Docker. It drives the Mac's own Chrome and uses its hardware encoder. See
**[PrismCast on a Mac](prismcast-mac.md)** for the setup.

**Intel Macs:** Docker Desktop runs an Intel Linux system, so Built-in Capture
should work, but it hasn't been tested. macOS can't pass the GPU into
containers, so it encodes on the CPU only (about 2–2.5 cores per channel at
720p 60 fps). Give Docker Desktop enough memory in **Settings → Resources**:
about 0.8 GB per tuner on top of FastChannels. The install step says it's
experimental there too.

## What works

Built-in Capture works with the same DRM sources as PrismCast. Verified so far:
Paramount+, Sling, DirecTV Stream, Spectrum, ESPN, NBCUniversal TV Everywhere,
Disney TV Everywhere, PBS, SportsNet Pittsburgh, Amazon Sports, Amazon Prime
Free Channels, Philo, The Roku Channel, Versant (USA, E!, Syfy, CNBC and the
rest), ViX, Tennis Channel, Fubo, Vidaa, CNN TV Everywhere, HBO Max and DAZN.
Other DRM sources should work the same way but haven't been tried yet.

A few single channels only allow hardware players such as FastChannels Player,
even when the rest of their source works (on Fubo, for example, ABC News Live).
The first time one of them is tuned it fails with a message saying so, and
Built-in Capture leaves it out of its playlists from then on. It's checked again
after 30 days in case the provider changes its rules.

**Amazon**, **CNN TV Everywhere** and **HBO Max** channels play in SD (576p).
These providers give HD only to hardware players such as FastChannels Player,
not to Chrome on Linux.

## Which method to use

Built-in Capture is the easiest place to start. If you have a Fire TV or
Android TV device and an HDMI encoder, ah4c Capture gives a better picture. See
[Choosing a bridge method](bridge-methods.md) for every option and how they
compare.

## Web pages as channels

A Custom Channel can be an ordinary web page, such as a status board, a dashboard or an info screen. In **Sources → Custom Channels → Add**, enter the page's URL and tick **Show this URL as a web page**. Built-in Capture loads the page, waits the number of seconds you set (default 5), then records its picture and sound. The channel works in ordinary playlists and feeds, and in the browser preview.

Some pages need a button pressed before they show anything, or before they play sound. The channel catalog (**Browse Channel Catalog**) has page channels that press those buttons for you once the page has settled, the way a person would, so the page's sound also starts. **RetroCast Now** (weather.com/retro) is one: it presses **Start RetroCast**, then **Unmute audio** if sound is off. Page channels show their clock in the time zone from **Settings → Time zone**. Capture tuners normally run without WebGL (there is no GPU in the container), so pages that draw maps with it come up blank. For a page like that, tick **Turn on WebGL** under the web page option (RetroCast Now in the catalog has it on for its radar and regional maps). Its tuner's Chrome is then restarted with software WebGL for that session only, and goes back to normal when the session ends. That adds a few seconds to the tune and some CPU, so leave it off unless the page needs it.

Things to know:

- Built-in Capture must be installed and turned on. Otherwise the channel answers with an error saying so.
- Each viewer uses a capture tuner and the same CPU or GPU as any other capture. Quality is the global capture setting.
- Pages that need a click to start or unmute do not work yet. Sound is recorded only if the page plays it by itself.
- Only `http` and `https` pages are allowed. The capture browser runs inside the FastChannels container, so pages on this machine itself (loopback and this container's own addresses) are refused, and so is FastChannels' own address and port as you reach it (for example `http://192.168.1.10:5523`), including when a page redirects there. Other machines on your network are allowed, and so are other services on the same machine (a different port).
- Signed in to a provider such as YouTube TV, every tuner holds that sign-in (each gets a copy of it), so a page channel always runs in a signed-in browser: only add pages you trust.
- There is no video to watch, so the capture only reloads the page if the tab stops answering.
- Stream Audit skips these channels.

## Updating and removing

- **FastChannels updates:** the add-on lives on your data volume. After an
  image update, FastChannels reinstalls it from the files it kept, usually in
  under a minute, and the tuners come back on their own.
- **Update Chrome** in the panel downloads the current Chrome. Do this if a
  source suddenly stops playing after working before.
- **Uninstall** removes Chrome and the add-on's files from your data volume
  (the helper packages go at the next container update). Turning the switch
  off only stops the tuners and keeps it installed.

## Troubleshooting

### "All capture tuners are busy"

Every tuner is in use, and this message is how extra DRM tunes are turned
away. Raise **Tuners** if your server has room, or set the Built-in source's
stream limit in Channels DVR to your tuner count so it stops asking sooner.

### A channel won't start

The Logs page shows a line starting with `[capture]` saying why, for example
*Capture failed: page error: …*. That's usually the source itself (an expired
sign-in, a channel your account doesn't include, or a blackout), not the
capture. Check the channel plays in the Channels page preview, and look at the
**Works with** list for a source marked *not available*.

### Install failed

The panel shows the reason. The download needs your server to reach
`dl.google.com` and the Debian package mirrors. Fix the connection, then click
**Reinstall**.

### The Encoder line says "Using CPU"

Hover over the line to see the reason.

- *Using CPU*: FastChannels can't see a GPU (or **Encoder** is set to CPU).
  Check the container was recreated after adding the lines in
  [Use your GPU](#use-your-gpu) (restarting it isn't enough). For Intel or AMD
  on Linux, also check that `ls /dev/dri` works on the host; on Windows, see
  [Windows](#windows).
- *Using CPU (GPU didn't work)*: the GPU was passed in but the encode test
  failed. The Logs page has the details (look for `[capture]` lines).

### A very new Intel chip shows no H.264 encoder

**Panther Lake** (Core Ultra series 3) needs a newer Intel driver than the one
in FastChannels' Debian release. When the test encode fails on one of these
chips, the Bridge page shows **Try a newer Intel driver (experimental)** under
**Encoder**. It installs that driver and a few supporting libraries from Debian
testing, which is not a finished release, so it only happens if you click it.
One user has reported the GPU test passing this way on a Core Ultra 7 356H. The
driver is kept only if the GPU then encodes, and **Go back to the standard Intel
driver** on the same page undoes it. A future change in Debian testing could stop
it installing after an update, which would leave you on the CPU.

On other very new Intel chips, **GPU diagnostics** may say *the installed driver
offers no H.264 encoder for this GPU*. Built-in Capture uses the CPU; please post
the diagnostics report.

### The video is choppy

- On a small server, switch **Quality** to *720p 30 fps*, or pass in your GPU.
- Make sure **Tuners** isn't higher than your server can handle: two tuners at
  720p 60 fps on CPU alone needs about five cores.
- A short stutter right when a channel starts is normal while the player builds
  its buffer.

### The tuners don't start

The panel shows *Tuners couldn't start* with a reason, and the Logs page has
the details. FastChannels tries again on its own, after a minute at first and
then less often (up to every 10 minutes). A single tuner that fails retries
after about 30 seconds. Restarting the FastChannels container clears anything
left over from an unclean shutdown.

### `wsl --update` fails on Windows

An error such as `1921. Service 'WSL Service' (WSLService) could not be
stopped`, often ending in `1603`, means Windows couldn't stop WSL to replace it,
usually because Docker Desktop is using it.

1. Quit Docker Desktop (right-click the whale icon by the clock, then **Quit**),
   or reboot and don't open it.
2. Right-click Start and choose **Terminal (Admin)**.
3. Run `wsl --shutdown`, then `wsl --update`.

If it fails the same way, run `taskkill /F /IM wslservice.exe` in the same admin
window, then `wsl --update` again.

If you downloaded the installer file yourself, run it from that admin window,
with the full path to your file:

```powershell
msiexec /i "C:\path\to\wsl.msi"
```

Then start Docker Desktop again.

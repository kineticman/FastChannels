const settingsBootstrap = window.FC_SETTINGS_BOOTSTRAP || {};
const settingsNeedsConfigState = settingsBootstrap.settingsNeedsConfigState || {};

async function saveInterfaceMode(toggle) {
  const status = document.getElementById('interface-status');
  toggle.disabled = true;
  status.textContent = 'Saving…';
  try {
    await setLiteModePreference(!toggle.checked);
    window.location.reload();
  } catch (error) {
    toggle.checked = !toggle.checked;
    status.textContent = 'Save failed. Please try again.';
    toggle.disabled = false;
  }
}

function scrollToSettingCard(anchorId) {
  const el = document.getElementById(anchorId);
  if (!el) return;
  // Changing the hash reveals its section, including links into advanced help.
  if (window.location.hash !== `#${anchorId}`) window.location.hash = anchorId;
  else window.dispatchEvent(new Event('hashchange'));
  el.closest('.settings-section')?.querySelectorAll('details').forEach((details) => {
    if (details.contains(el)) details.open = true;
  });
  el.scrollIntoView({ behavior: 'smooth', block: 'start' });
}

function initSettingsSectionNav() {
  const nav = document.querySelector('.settings-section-nav');
  if (!nav) return; // settings.js is also used by the Bridge page.
  const links = Array.from(nav.querySelectorAll('a[href^="#settings-section-"]'));
  const sections = Array.from(document.querySelectorAll('.settings-section'));
  const picker = document.getElementById('settings-section-picker');
  const adminNav = document.querySelector('body > nav');
  const updateHeaderHeight = () => {
    document.documentElement.style.setProperty('--settings-header-height', `${adminNav?.offsetHeight || 0}px`);
  };
  updateHeaderHeight();
  if (adminNav && window.ResizeObserver) new ResizeObserver(updateHeaderHeight).observe(adminNav);
  const legacySections = {
    'settings-section-playback': 'settings-section-feeds',
    'settings-section-guide': 'settings-section-feeds',
    'settings-section-credentials': 'settings-section-tve',
    'settings-section-maintenance': 'settings-section-system',
    'settings-section-advanced': 'settings-section-system',
  };
  const showSection = (moveFocus = false) => {
    const hash = window.location.hash.slice(1);
    const target = document.getElementById(legacySections[hash] || hash);
    const section = target?.closest('.settings-section') || sections[0];
    sections.forEach((item) => { item.hidden = item !== section; });
    links.forEach((link) => {
      const active = link.hash === `#${section.id}`;
      link.classList.toggle('active', active);
      if (active) link.setAttribute('aria-current', 'location');
      else link.removeAttribute('aria-current');
    });
    if (picker) picker.value = section.id;
    // Reveal nested disclosures before the browser scrolls to a deep link.
    for (let parent = target?.parentElement; parent && parent !== section; parent = parent.parentElement) {
      if (parent.tagName === 'DETAILS') parent.open = true;
    }
    if (hash === 'settings-section-advanced') section.querySelector('.settings-advanced').open = true;
    if (moveFocus) {
      const heading = section.querySelector('h2');
      heading.focus({ preventScroll: true });
      if (staticPanels && (!target || target === section)) {
        // Bridge: swap panels in place. Only scroll if the reader is below the top
        // of the panels, and then just far enough to show the new panel's top.
        const layout = section.closest('.settings-layout');
        const offset = (adminNav?.offsetHeight || 0) + 16;
        const top = layout ? layout.getBoundingClientRect().top - offset : 0;
        if (top < 0) window.scrollBy({ top, behavior: 'auto' });
      } else {
        (target || section).scrollIntoView({ block: 'start' });
      }
    }
  };
  // Bridge keeps its header still while switching methods: no native jump to the
  // hash target (the section element), on clicks or on load.
  const staticPanels = document.body.classList.contains('bridge-page');
  const goTo = (hash) => {
    if (window.location.hash !== hash) history.pushState(null, '', hash);
    showSection(true);
  };
  links.forEach((link) => {
    link.addEventListener('click', (event) => {
      if (staticPanels) {
        event.preventDefault();
        goTo(link.hash);
      } else if (window.location.hash === link.hash) {
        showSection(true);
      }
    });
  });
  picker?.addEventListener('change', () => {
    if (staticPanels) goTo(`#${picker.value}`);
    else window.location.hash = picker.value;
  });
  document.querySelector('.settings-mobile-nav').hidden = false;
  document.body.classList.add('settings-navigation-ready');
  showSection();
  if (staticPanels) {
    const hashTarget = document.getElementById(window.location.hash.slice(1));
    if (!hashTarget || hashTarget.classList.contains('settings-section')) {
      if ('scrollRestoration' in history) history.scrollRestoration = 'manual';
      window.scrollTo(0, 0);
      // Chrome applies its own #fragment jump when the page finishes loading.
      window.addEventListener('load', () => {
        window.scrollTo(0, 0);
        setTimeout(() => window.scrollTo(0, 0), 60);
      }, { once: true });
    }
  }
  window.addEventListener('hashchange', () => showSection(true));
  window.addEventListener('popstate', () => showSection(true));
}

function refreshSetupStatuses() {
  document.querySelectorAll('[data-setup-status]').forEach((badge) => {
    const needsConfig = settingsNeedsConfigState[badge.dataset.setupStatus];
    badge.textContent = needsConfig ? 'Needs setup' : 'Configured';
    badge.classList.toggle('needs-attention', !!needsConfig);
    badge.classList.toggle('is-configured', !needsConfig);
  });
}

function refreshSettingsNeedsConfigBanner() {
  refreshSetupStatuses();
  const banner = document.getElementById('settings-needs-config-banner');
  const list = document.getElementById('settings-needs-config-list');
  if (!banner || !list) return;

  Object.entries(settingsNeedsConfigState).forEach(([key, needsConfig]) => {
    const item = document.getElementById(`settings-needs-config-item-${key}`);
    if (!item) return;
    if (needsConfig) {
      item.classList.remove('item-configured');
      const note = item.querySelector('.config-note');
      if (note) note.textContent = ' — click to configure';
    } else {
      item.classList.add('item-configured');
      const note = item.querySelector('.config-note');
      if (note) note.textContent = ' — configured';
    }
  });

  const remaining = Object.values(settingsNeedsConfigState).filter(Boolean).length;
  const strong = banner.querySelector('strong');
  if (remaining === 0) {
    if (strong) strong.textContent = '✓ All settings configured';
    banner.classList.add('all-configured');
    setTimeout(() => banner.remove(), 3000);
    return;
  }

  if (strong) {
    strong.textContent = `⚠ ${remaining} setting${remaining === 1 ? ' needs' : 's need'} your attention`;
  }
}

async function saveSettings(body, statusId) {
  const status = document.getElementById(statusId);
  status.className = 'save-status';
  status.textContent = 'Saving…';
  try {
    const r = await fetch('/api/settings', {
      method:  'POST',
      headers: {'Content-Type': 'application/json'},
      body:    JSON.stringify(body),
    });
    let payload = null;
    try { payload = await r.json(); } catch (_) {}
    if (!r.ok) throw new Error(payload?.error || `HTTP ${r.status}`);
    status.className = 'save-status ok';
    status.textContent = '✓ Saved';
    setTimeout(() => { if (status.textContent === '✓ Saved') status.textContent = ''; }, 2500);
    return true;
  } catch (e) {
    status.className = 'save-status error';
    status.textContent = '✕ ' + e.message;
    return false;
  }
}

function renderNativeOutputActivity() {
  const toggle = document.getElementById('native-output-enabled');
  if (!toggle) return;
  const last = document.getElementById('native-last-request');
  const lastAt = Number(last.dataset.timestamp);
  last.textContent = lastAt
    ? new Date(lastAt * 1000).toLocaleString()
    : 'None recorded since this setting was added';

  const countdown = document.getElementById('native-refresh-countdown');
  if (!toggle.checked) {
    countdown.textContent = 'Automatic native refresh is disabled by this switch.';
    return;
  }
  const until = Number(countdown.dataset.until);
  if (!until) {
    countdown.textContent = 'Native XML auto-refresh: the seven-day window starts when a guide is first built.';
    return;
  }
  const seconds = Math.ceil(until - Date.now() / 1000);
  if (seconds <= 0) {
    countdown.textContent = 'Native XML auto-refresh: all guides are idle. Their URLs remain available and requests rebuild them if needed.';
    return;
  }
  const days = Math.floor(seconds / 86400);
  const hours = Math.floor((seconds % 86400) / 3600);
  const minutes = Math.ceil((seconds % 3600) / 60);
  const remaining = days ? `${days}d ${hours}h` : hours ? `${hours}h ${minutes}m` : `${minutes}m`;
  countdown.textContent = `Native XML auto-refresh: all guides will be idle within ${remaining} unless requested again.`;
}

async function saveNativeOutput() {
  const toggle = document.getElementById('native-output-enabled');
  const enabled = toggle.checked;
  toggle.disabled = true;
  const saved = await saveSettings({native_output_enabled: enabled}, 'native-output-status');
  toggle.disabled = false;
  if (!saved) toggle.checked = !enabled;
  renderNativeOutputActivity();
  if (saved) setTimeout(() => location.reload(), 700);
}

renderNativeOutputActivity();
setInterval(renderNativeOutputActivity, 60_000);

function checkPublicBaseUrlPortWarning() {
  const val = document.getElementById('public-base-url').value.trim();
  const warning = document.getElementById('no-port-warning');
  if (!warning) return;
  if (!val) { warning.style.display = 'none'; return; }
  const s = val.includes('://') ? val : 'http://' + val;
  let hasPort = false;
  try { hasPort = !!new URL(s).port; } catch (_) { hasPort = true; }
  warning.style.display = hasPort ? 'none' : '';
}

function isPlaceholderPublicBaseUrl(value) {
  const raw = value.trim();
  if (!raw) return false;
  try {
    const parsed = new URL(raw.includes("://") ? raw : "http://" + raw);
    let host = parsed.hostname.toLowerCase();
    if (host.endsWith(".")) host = host.slice(0, -1);
    return ["example.com", "myserver.example.com", "your-server", "your-server-ip", "192.168.1.x"].includes(host)
      || host.endsWith(".example.com");
  } catch (_) {
    return false;
  }
}

function useDetectedPublicBaseUrl(url) {
  const input = document.getElementById('public-base-url');
  input.value = url;
  savePublicBaseUrlSettings();
}

async function savePublicBaseUrlSettings() {
  const input = document.getElementById('public-base-url');
  const publicBaseUrl = input.value.trim();
  // An empty box that was already empty is a no-op save that looks like
  // success (the grey example text reads as a value). Clearing a saved value
  // is still allowed so an env var can take over again.
  if (!publicBaseUrl && !(input.dataset.initial || '').trim()) {
    const status = document.getElementById('public-base-url-status');
    status.className = 'save-status error';
    status.textContent = '✕ Type the address first (the grey text is only an example)';
    input.focus();
    return;
  }
  const ok = await saveSettings({
    public_base_url: publicBaseUrl || null,
  }, 'public-base-url-status');
  if (ok) {
    input.dataset.initial = publicBaseUrl;
    const hint = document.getElementById('public-base-url-detected');
    if (hint) hint.style.display = publicBaseUrl ? 'none' : '';
    checkPublicBaseUrlPortWarning();
    settingsNeedsConfigState.public_base_url = !publicBaseUrl || isPlaceholderPublicBaseUrl(publicBaseUrl);
    refreshSettingsNeedsConfigBanner();
  }
}

async function savePrismcastSettings() {
  const url   = document.getElementById('prismcast-url').value.trim();
  const inner = document.getElementById('prismcast-inner-url').value.trim();
  const maxHeight = parseInt(document.getElementById('prismcast-max-height').value || '0', 10);
  await saveSettings({
    prismcast_url:       url || null,
    prismcast_inner_url: inner || null,
    prismcast_max_height: Number.isFinite(maxHeight) ? maxHeight : 0,
  }, 'prismcast-status');
}

async function saveFcPlayerToggles() {
  const enabled = document.getElementById('fc-player-enabled').checked;
  const ok = await saveSettings({fc_player_enabled: enabled}, 'fc-player-toggles-status');
  // "Enable" affects whether the feed-URL guidance block (server-rendered) shows.
  if (ok) setTimeout(() => location.reload(), 700);
}

async function saveFcPlayerDeviceSettings() {
  const ip = document.getElementById('fc-player-ip').value.trim();
  const ok = await saveSettings({fc_player_ip: ip || null}, 'fc-player-status');
  // Affects whether the "add to feeds" guidance block (server-rendered) shows.
  if (ok) setTimeout(() => location.reload(), 700);
}

async function saveFcPlayerEncoderSettings() {
  const encoderUrl = document.getElementById('fc-player-encoder-url').value.trim();
  const ok = await saveSettings({fc_player_encoder_url: encoderUrl || null}, 'fc-player-encoder-status');
  if (ok) setTimeout(() => location.reload(), 700);
}

let _fcPlayerCaptureStreams = [];

function renderFcPlayerCaptureStreamPicker(filter = '') {
  const picker = document.getElementById('fc-player-capture-stream-picker');
  if (!picker) return;
  const needle = filter.trim().toLowerCase();
  const matches = _fcPlayerCaptureStreams.filter((stream) =>
    !needle || stream.label.toLowerCase().includes(needle));
  const options = matches.map((stream, index) =>
    `<option value="${index}">${_escapeHtml(stream.label)}</option>`).join('');
  picker.innerHTML = `
    <div class="help" style="margin-top:0.7rem">Channels DVR returned ${_fcPlayerCaptureStreams.length} direct MPEG-TS stream${_fcPlayerCaptureStreams.length === 1 ? '' : 's'}. Choose the channel backed by your HDMI capture device. Likely capture/HDMI entries are shown first; this only fills the URL—select Save to keep it.</div>
    <input type="search" id="fc-player-capture-stream-filter" placeholder="Filter by channel or capture-device name" value="${_escapeHtml(filter)}" oninput="renderFcPlayerCaptureStreamPicker(this.value)">
    <select id="fc-player-capture-stream-select" size="6" ${matches.length ? '' : 'disabled'}>${options || '<option>No matching streams</option>'}</select>
    <div class="field-actions"><button class="btn btn-secondary" onclick="chooseFcPlayerCaptureStream()" ${matches.length ? '' : 'disabled'}>Use selected stream</button></div>`;
  picker._matches = matches;
}

async function findFcPlayerCaptureStream() {
  const button = document.getElementById('fc-player-find-capture-stream');
  const picker = document.getElementById('fc-player-capture-stream-picker');
  const status = document.getElementById('fc-player-encoder-status');
  const original = button.textContent;
  button.disabled = true;
  button.textContent = 'Reading Channels DVR…';
  status.textContent = '';
  try {
    const response = await fetch('/api/settings/fc-player/capture-streams');
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Could not read Channels DVR streams.');
    _fcPlayerCaptureStreams = data.streams || [];
    picker.hidden = false;
    renderFcPlayerCaptureStreamPicker();
  } catch (error) {
    status.textContent = error.message || 'Could not read Channels DVR streams.';
    status.className = 'save-status error';
  } finally {
    button.disabled = false;
    button.textContent = original;
  }
}

function chooseFcPlayerCaptureStream() {
  const picker = document.getElementById('fc-player-capture-stream-picker');
  const select = document.getElementById('fc-player-capture-stream-select');
  const stream = picker?._matches?.[Number(select?.value)];
  if (!stream) return;
  document.getElementById('fc-player-encoder-url').value = stream.stream_url;
  picker.hidden = true;
  const status = document.getElementById('fc-player-encoder-status');
  status.textContent = `Selected ${stream.label}. Save to use it.`;
  status.className = 'save-status ok';
}

const _fcPlayerCapturePlatformDefaults = {
  linux: {video: 'video0', audio: 'hw:1,0', example: 'capture://v4l2/video0/hw:1,0/?framerate=60'},
  macos: {video: '', audio: '', example: 'capture://avfoundation/USB Video/USB Digital Audio/?framerate=60'},
  windows: {video: '', audio: '', example: 'capture://dshow/<video device>/<audio device>/?framerate=60'},
};

function updateFcPlayerCaptureSourceFields() {
  const platform = document.getElementById('fc-player-capture-platform')?.value || 'linux';
  const defaults = _fcPlayerCapturePlatformDefaults[platform];
  const video = document.getElementById('fc-player-capture-video');
  const audio = document.getElementById('fc-player-capture-audio');
  const help = document.getElementById('fc-player-capture-source-help');
  if (!defaults || !video || !audio || !help) return;
  video.value = defaults.video;
  audio.value = defaults.audio;
  video.placeholder = platform === 'linux' ? 'video0' : 'Video device name';
  audio.placeholder = platform === 'linux' ? 'hw:1,0' : 'Audio device name';
  help.innerHTML = `Creates a Channels DVR <strong>HLS / Text</strong> source with ignored M3U channel numbering. Example: <code>${_escapeHtml(defaults.example)}</code>. Device names are from the computer running Channels DVR, not the FastChannels container.`;
}

async function createFcPlayerCaptureSource() {
  const button = document.getElementById('fc-player-create-capture-source');
  const status = document.getElementById('fc-player-encoder-status');
  const original = button.textContent;
  const payload = {
    platform: document.getElementById('fc-player-capture-platform').value,
    video: document.getElementById('fc-player-capture-video').value.trim(),
    audio: document.getElementById('fc-player-capture-audio').value.trim(),
    framerate: document.getElementById('fc-player-capture-framerate').value,
  };
  button.disabled = true;
  button.textContent = 'Creating in Channels DVR…';
  status.textContent = '';
  try {
    const response = await fetch('/api/settings/fc-player/create-capture-source', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload),
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Could not create the capture source.');
    if (data.stream_url) document.getElementById('fc-player-encoder-url').value = data.stream_url;
    status.textContent = data.message || 'Capture source created.';
    status.className = `save-status ${data.warning ? 'warning' : 'ok'}`;
  } catch (error) {
    status.textContent = error.message || 'Could not create the capture source.';
    status.className = 'save-status error';
  } finally {
    button.disabled = false;
    button.textContent = original;
  }
}

async function saveFcPlayerHdmiToggle() {
  const enabled = document.getElementById('fc-player-hdmi-enabled').checked;
  const ok = await saveSettings({fc_player_hdmi_enabled: enabled}, 'fc-player-status');
  // Affects whether the Single-port HDMI Capture M3U option shows up on the Feeds page.
  if (ok) setTimeout(() => location.reload(), 700);
}

async function saveFcPlayerIdleStopToggle() {
  const enabled = document.getElementById('fc-player-idle-stop-enabled').checked;
  await saveSettings({fc_player_idle_stop_enabled: enabled}, 'fc-player-status');
}

async function saveFcPlayerCaptionsToggle() {
  const enabled = document.getElementById('fc-player-captions-enabled').checked;
  await saveSettings({fc_player_captions_enabled: enabled}, 'fc-player-toggles-status');
}

async function saveFcPlayerAudioMode() {
  const mode = document.getElementById('fc-player-audio-mode').value;
  await saveSettings({fc_player_audio_mode: mode}, 'fc-player-toggles-status');
}

async function saveFcPlayerAh4cToggle() {
  const enabled = document.getElementById('fc-player-ah4c-enabled').checked;
  const ok = await saveSettings({fc_player_ah4c_enabled: enabled}, 'fc-player-ah4c-status');
  // Affects whether the ah4c M3U option shows up on the Feeds page.
  if (ok) setTimeout(() => location.reload(), 700);
}

async function saveFcPlayerAh4cSettings() {
  const url = document.getElementById('fc-player-ah4c-url').value.trim();
  if (await saveSettings({fc_player_ah4c_url: url || null}, 'fc-player-ah4c-status')) {
    loadAh4cActivity();
    loadAh4cPlayerCaptions();
  }
}

// ADBTuner card (app/templates/admin/bridge/adbtuner.html, app/adbtuner.py).
async function saveAdbtunerToggle() {
  const enabled = document.getElementById('adbtuner-enabled').checked;
  // Reload: the method's state, the rail and the Feeds playlists depend on it.
  if (await saveSettings({adbtuner_enabled: enabled}, 'adbtuner-status')) setTimeout(() => location.reload(), 700);
}

async function saveAdbtunerSettings() {
  const body = {adbtuner_url: document.getElementById('adbtuner-url').value.trim() || null};
  const key = document.getElementById('adbtuner-api-key').value.trim();
  const clear = document.getElementById('adbtuner-api-key-clear');
  if (key) body.adbtuner_api_key = key;
  else if (clear && clear.checked) body.adbtuner_api_key = null;
  if (await saveSettings(body, 'adbtuner-status')) setTimeout(() => location.reload(), 700);
}

async function setUpAdbtuner() {
  const status = document.getElementById('adbtuner-setup-status');
  const btn = document.getElementById('adbtuner-setup-btn');
  status.className = 'save-status';
  status.textContent = 'Setting up ADBTuner…';
  btn.disabled = true;
  try {
    const r = await fetch('/api/settings/adbtuner/setup', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({fastchannels_url: document.getElementById('adbtuner-fastchannels-url').value.trim()}),
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok || !data.ok) throw new Error(data.message || `HTTP ${r.status}`);
    const count = Number(data.channel_count) || 0;
    status.className = 'save-status ok';
    status.textContent = `✓ Done. ADBTuner list ${data.list_id} has ${count} channel${count === 1 ? '' : 's'}.`
      + (data.last_fetch_error ? ` ADBTuner reported: ${data.last_fetch_error}` : '');
    const cut = data.unreachable_devices || [];
    if (cut.length) {
      // No reload: this has to stay readable.
      status.className = 'save-status error';
      status.style.textAlign = 'left';
      status.textContent = `Set up, but these devices can't reach FastChannels at ${data.server_url}, so they will only show black: `
        + cut.map(d => `${d.name} (${d.reason})`).join('; ') + '. To change the address, go to Settings > FastChannels Server URL.';
      return;
    }
    setTimeout(() => location.reload(), 1800);
  } catch (e) {
    status.className = 'save-status error';
    status.textContent = '✕ ' + e.message;
  } finally {
    btn.disabled = false;
  }
}

// ADBTuner's tuners, laid out like the ah4c Tuners cards (bridge_devices.js
// loadAh4cActivity). State comes from adbtuner._tune_activity/_hold_activity.
const _ADBTUNER_STATE_LABELS = {
  idle: 'Idle', starting: 'Tuning', tuning: 'Tuning', watching: 'Streaming',
  stopping: 'Stopping', busy: 'Busy',
};
// The line under a tuner that has no channel to show (yet, or any more).
const _ADBTUNER_ACTIVITY = {
  starting: 'Starting stream…', tuning: 'Starting stream…', stopping: 'Stopping FastChannels Player…',
};

let _adbtunerTimer = null;
let _adbtunerSeq = 0;

async function loadAdbtunerStatus() {
  const grid = document.getElementById('adbtuner-tuners');
  if (!grid) return;
  const summary = document.getElementById('adbtuner-summary');
  const problem = document.getElementById('adbtuner-problem');
  const listCount = document.getElementById('adbtuner-list-count');
  const seq = ++_adbtunerSeq;
  let data;
  try {
    data = await (await fetch('/api/settings/adbtuner/status')).json();
  } catch (e) {
    data = {ok: false, message: "Couldn't load ADBTuner's tuners."};
  }
  if (seq !== _adbtunerSeq) return;
  grid.replaceChildren();
  problem.hidden = true;
  const warn = (text) => { problem.textContent = text; problem.hidden = false; };
  if (!data.ok) {
    summary.textContent = 'Unavailable';
    const message = document.createElement('div');
    message.className = 'fc-devices-empty';
    message.textContent = data.message || "Couldn't load ADBTuner's tuners.";
    grid.appendChild(message);
    return;
  }
  const tuners = data.tuners || [];
  const list = data.list;
  if (listCount) listCount.textContent = list ? ` (${list.channel_count} channel${list.channel_count === 1 ? '' : 's'})` : '';
  summary.textContent = !tuners.length ? ''
    : (data.in_use === null || data.in_use === undefined) ? `${tuners.length} tuner${tuners.length === 1 ? '' : 's'}`
    : `${data.in_use} of ${tuners.length} in use`;
  if (data.list_missing) warn('The FastChannels list is gone from ADBTuner: run setup again.');
  else if (list && list.last_fetch_error) warn(`ADBTuner's last update of the list failed: ${list.last_fetch_error}`);
  else if (tuners.length && data.in_use === null) warn("ADBTuner didn't say what its tuners are doing. Is it older than version 20260918?");
  if (!tuners.length) {
    const empty = document.createElement('div');
    empty.className = 'fc-devices-empty';
    empty.textContent = 'ADBTuner has no tuners yet. Add them in ADBTuner.';
    grid.appendChild(empty);
    return;
  }
  for (const t of tuners) {
    const act = t.activity;
    const active = !!act && act.state !== 'idle';
    const card = document.createElement('div');
    card.className = `fc-device ${active ? 'state-device' : ''}`;
    card.innerHTML = '<div class="fc-device-head"><span class="fc-device-dot" aria-hidden="true"></span><div class="fc-device-ident"><div class="fc-device-name"></div><div class="fc-device-sub"></div></div><span class="fc-device-state"></span></div><dl class="fc-device-facts"></dl>';
    card.querySelector('.fc-device-name').textContent = t.name || `Tuner ${t.id}`;
    card.querySelector('.fc-device-sub').textContent = t.device || 'Device address unavailable';
    card.querySelector('.fc-device-state').textContent = act ? (_ADBTUNER_STATE_LABELS[act.state] || 'Busy') : '';
    const facts = card.querySelector('.fc-device-facts');
    const fact = (label, text) => {
      const dt = document.createElement('dt');
      dt.textContent = label;
      const dd = document.createElement('dd');
      dd.textContent = text;
      facts.append(dt, dd);
    };
    fact('Encoder', t.encoder || 'None set in ADBTuner.');
    if (active) {
      if (act.channel && act.state !== 'stopping') {
        const name = act.number ? `${act.number} ${act.channel}` : act.channel;
        fact('Channel', act.elapsed === null || act.elapsed === undefined ? name : `${name} · ${_ah4cElapsed(act.elapsed)}`);
        // A channel set up in ADBTuner itself, not one of ours.
        if (!act.fastchannels) fact('Source', act.provider ? `ADBTuner · ${act.provider}` : 'ADBTuner');
      }
      if (act.state === 'watching') {
        // nothing more to say
      } else if (act.state === 'busy') {
        fact('Activity', act.message || 'ADBTuner is using this tuner.');
      } else if (!act.channel || act.state === 'stopping') {
        fact('Activity', _ADBTUNER_ACTIVITY[act.state] || act.message || 'Busy');
      }
    }
    grid.appendChild(card);
  }
}

// Keep the tuners current while the card is on screen and the tab is visible.
function _startAdbtunerRefresh() {
  if (_adbtunerTimer) return;
  _adbtunerTimer = setInterval(() => {
    const grid = document.getElementById('adbtuner-tuners');
    if (!grid || document.hidden || !grid.offsetParent) return;
    loadAdbtunerStatus();
  }, 15000);
}

document.addEventListener('DOMContentLoaded', () => {
  const grid = document.getElementById('adbtuner-tuners');
  if (grid && grid.dataset.load) {
    loadAdbtunerStatus();
    _startAdbtunerRefresh();
  }
});

// ah4c's "Use FastChannels Player captions" switch, read from and saved to ah4c itself.
function _renderAh4cPlayerCaptions(data) {
  const block = document.getElementById('ah4c-captions-block');
  const box = document.getElementById('ah4c-player-captions');
  const status = document.getElementById('ah4c-captions-status');
  const warnings = document.getElementById('ah4c-captions-warnings');
  if (!block) return;
  if (!data.ok) {
    // No ah4c URL yet: nothing to show. Unreachable: keep the row, say why.
    block.hidden = !block.dataset.loaded;
    box.disabled = true;
    status.textContent = data.message || 'Could not reach ah4c.';
    status.className = 'save-status error';
    return;
  }
  block.hidden = false;
  block.dataset.loaded = '1';
  status.textContent = '';
  status.className = 'save-status';
  box.checked = !!data.enabled;
  box.disabled = !data.supported;
  if (!data.supported) {
    status.textContent = 'Needs ah4c 2026.12.14 or newer.';
    status.className = 'save-status error';
  }
  warnings.replaceChildren();
  for (const text of data.warnings || []) {
    const li = document.createElement('li');
    li.textContent = text;
    warnings.appendChild(li);
  }
  warnings.hidden = !(data.warnings || []).length;
}

async function loadAh4cPlayerCaptions() {
  if (!document.getElementById('ah4c-captions-block')) return;
  let data;
  try {
    data = await (await fetch('/api/settings/fc-player/ah4c-captions')).json();
  } catch (e) {
    data = {ok: false, message: 'Could not reach ah4c.'};
  }
  _renderAh4cPlayerCaptions(data);
}

async function saveAh4cPlayerCaptions() {
  const box = document.getElementById('ah4c-player-captions');
  const status = document.getElementById('ah4c-captions-status');
  const wanted = box.checked;
  box.disabled = true;
  status.textContent = 'Saving…';
  status.className = 'save-status';
  let data;
  try {
    const response = await fetch('/api/settings/fc-player/ah4c-captions', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({enabled: wanted}),
    });
    data = await response.json();
  } catch (e) {
    data = {ok: false, message: 'Could not reach ah4c.'};
  }
  if (!data.ok) {
    box.checked = !wanted;
    box.disabled = false;
    status.textContent = data.message || 'Could not save.';
    status.className = 'save-status error';
    return;
  }
  _renderAh4cPlayerCaptions(data);
  status.textContent = 'Saved in ah4c.';
  status.className = 'save-status ok';
}

document.addEventListener('DOMContentLoaded', () => {
  const block = document.getElementById('ah4c-captions-block');
  if (block && block.dataset.load) loadAh4cPlayerCaptions();
});

async function saveAh4cCaptureFallover() {
  const enabled = document.getElementById('ah4c-capture-fallover').checked;
  await saveSettings({ah4c_capture_fallover: enabled}, 'ah4c-capture-fallover-status');
}

function renderAh4cTuners(tuners) {
  const box = document.getElementById('ah4c-tuners-result');
  box.textContent = '';
  const table = document.createElement('table');
  table.className = 'ah4c-tuners-table';
  const head = table.createTHead().insertRow();
  ['ah4c tuner', 'TUNERx_IP', 'Encoder', 'Authorized in FastChannels', 'Android / Fire OS', 'Sleep disabled', 'FC Player', 'Scripts'].forEach((label) => {
    const th = document.createElement('th');
    th.textContent = label;
    if (label === 'ah4c tuner') th.title = 'Numbered as in ah4c’s logs, which start at 0: TUNER1_IP is tuner #0.';
    // Keep the literal env-var name as-is; the other headers get uppercased by CSS.
    if (label === 'TUNERx_IP') th.className = 'no-transform';
    head.appendChild(th);
  });
  const body = table.createTBody();
  const badges = {
    device: ['✓ Authorized', 'ok'],
    unauthorized: ['✕ Not authorized', 'warn'],
    offline: ['✕ Offline', 'warn'],
    unreachable: ['✕ Unreachable', 'error'],
  };
  const addBadge = (cell, text, cls, note) => {
    const badge = document.createElement('span');
    badge.className = 'ah4c-tuner-badge ' + cls;
    badge.textContent = text;
    cell.appendChild(badge);
    if (note) {
      const el = document.createElement('div');
      el.className = 'ah4c-tuner-note';
      el.textContent = note;
      cell.appendChild(el);
    }
  };
  tuners.forEach((t) => {
    const row = body.insertRow();
    row.insertCell().textContent = '#' + t.index;
    const ipCell = row.insertCell();
    ipCell.textContent = t.tuner_ip;
    ipCell.className = 'mono';
    // ah4c's log numbers are 0-based, its env vars 1-based; name the env var so
    // "#0" beside TUNER1_IP's address doesn't read as a mismatch.
    const envNote = document.createElement('div');
    envNote.className = 'ah4c-tuner-note';
    envNote.textContent = 'TUNER' + (t.index + 1) + '_IP';
    ipCell.appendChild(envNote);

    // The encoder this stick's HDMI feeds (ENCODERn_URL); a tuner without one
    // runs its CMDn command instead (a USB capture device, say).
    const encCell = row.insertCell();
    encCell.textContent = t.encoder_url || 'No network encoder';
    if (t.encoder_url) encCell.className = 'mono';
    const encNote = document.createElement('div');
    encNote.className = 'ah4c-tuner-note';
    encNote.textContent = t.encoder_url ? 'ENCODER' + (t.index + 1) + '_URL'
      : 'ah4c captures this one itself with a command (CMD' + (t.index + 1) + '), e.g. a USB capture device';
    encCell.appendChild(encNote);

    const [text, cls] = badges[t.state] || ['✕ ' + t.state, 'error'];
    addBadge(row.insertCell(), text, cls, t.message);

    const osCell = row.insertCell();
    if (t.state !== 'device') {
      osCell.textContent = '—';
    } else if (t.os_label) {
      osCell.textContent = t.os_label;
      if (t.is_fire_os) osCell.classList.add('ah4c-fireos');
    } else {
      osCell.textContent = 'Unknown';
    }

    const sleepCell = row.insertCell();
    if (t.state !== 'device') {
      sleepCell.textContent = '—';
    } else if (t.sleep_disabled === true) {
      addBadge(sleepCell, '✓ Disabled', 'ok', t.sleep_detail);
    } else if (t.sleep_disabled === false) {
      addBadge(sleepCell, '✕ Still armed', 'warn', t.sleep_detail);
    } else {
      addBadge(sleepCell, '? Unknown', 'warn', t.sleep_detail);
    }

    const playerCell = row.insertCell();
    if (t.state !== 'device') {
      playerCell.textContent = '—';
    } else if (t.player_installed === true) {
      if (t.update_available) {
        addBadge(playerCell, '⬆ ' + (t.player_version || 'Installed'), 'warn');
        // The Update button lives on the device's card in Your devices, not here.
        const note = document.createElement('div');
        note.className = 'ah4c-tuner-note';
        const link = document.createElement('a');
        link.href = '#settings-section-devices';
        link.textContent = `Update to ${t.bundled_version || 'the latest'} in Your devices`;
        note.appendChild(link);
        playerCell.appendChild(note);
      } else {
        addBadge(playerCell, '✓ ' + (t.player_version || 'Installed'), 'ok');
      }
    } else if (t.player_installed === false) {
      addBadge(playerCell, '✕ Not installed', 'warn');
    } else {
      addBadge(playerCell, '? Unknown', 'warn');
    }

    // Reported by bmitune.sh on each tune — independent of adb reachability, and
    // only as fresh as the last tune, so an update shows after the next one. ah4c
    // runs one script set for all its tuners, so every row shows the same status.
    const scriptsCell = row.insertCell();
    const staleNote = 'Tuning still works, but fixes are missing. Use Update ah4c scripts; this rechecks on the next tune.';
    if (t.scripts_status === 'current') {
      addBadge(scriptsCell, '✓ Up to date', 'ok');
    } else if (t.scripts_status === 'outdated' || t.scripts_status === 'unversioned') {
      addBadge(scriptsCell, '⬆ Update recommended', t.scripts_status === 'outdated' ? 'warn' : '', staleNote);
    } else {
      addBadge(scriptsCell, '? Not used yet', '', 'Shown after ah4c’s first tune');
    }
  });
  box.appendChild(table);
  box.hidden = false;
}

async function checkAh4cTuners() {
  const statusEl = document.getElementById('ah4c-check-status');
  const box = document.getElementById('ah4c-tuners-result');
  statusEl.textContent = 'Checking tuners…';
  statusEl.className = 'save-status';
  try {
    const resp = await fetch('/api/settings/fc-player/ah4c-tuners', {method: 'POST'});
    const data = await resp.json();
    if (!data.ok) {
      box.hidden = true;
      box.textContent = '';
      statusEl.textContent = '✕ ' + (data.message || 'Tuner check failed.');
      statusEl.className = 'save-status error';
      return;
    }
    if (!data.tuners || !data.tuners.length) {
      box.hidden = true;
      box.textContent = '';
      statusEl.textContent = data.message || 'ah4c reports no configured tuners.';
      statusEl.className = 'save-status';
      return;
    }
    renderAh4cTuners(data.tuners);
    const unauthorized = data.tuners.filter((t) => !t.authorized).length;
    statusEl.textContent = unauthorized
      ? `${unauthorized} of ${data.tuners.length} tuner(s) not authorized`
      : `All ${data.tuners.length} tuner(s) authorized`;
    statusEl.className = 'save-status ' + (unauthorized ? 'error' : 'ok');
  } catch (e) {
    box.hidden = true;
    box.textContent = '';
    statusEl.textContent = '✕ Tuner check failed.';
    statusEl.className = 'save-status error';
  }
}

const FC_PLAYER_NEVER_TIMEOUT = 2147483647;

function fcPlayerTimeoutLabel(value) {
  const n = Number(value);
  if (!Number.isFinite(n)) return 'Unknown';
  if (n >= FC_PLAYER_NEVER_TIMEOUT) return 'Never';
  if (n % 3600000 === 0) return `${n / 3600000} hour${n === 3600000 ? '' : 's'}`;
  if (n % 60000 === 0) return `${n / 60000} minutes`;
  return `${n} ms`;
}

function setFcPlayerTimeoutSelect(id, value) {
  const select = document.getElementById(id);
  const text = String(value ?? '');
  if (text && !Array.from(select.options).some((option) => option.value === text)) {
    const option = document.createElement('option');
    option.value = text;
    option.textContent = fcPlayerTimeoutLabel(value);
    select.appendChild(option);
  }
  if (text) select.value = text;
}

function fcPlayerDeviceMessage(message, ok = true) {
  const el = document.getElementById('fc-player-device-controls-message');
  el.textContent = message || '';
  el.className = 'save-status ' + (ok ? 'ok' : 'error');
}

function closeFcPlayerDeviceControls() {
  document.getElementById('fc-player-device-controls-modal').classList.remove('open');
}

// The device the Device Controls modal acts on — opened from a tile in the
// FastChannels Player devices card (bridge_devices.js).
let fcPlayerDeviceAddress = null;

async function openFcPlayerDeviceControls(address, title) {
  fcPlayerDeviceAddress = address;
  document.getElementById('fc-player-device-controls-title').textContent = title || address;
  document.getElementById('fc-player-device-controls-modal').classList.add('open');
  await refreshFcPlayerDeviceControls();
}

async function downloadFcPlayerDeviceLogs() {
  const btn = document.getElementById('fc-player-device-logs');
  btn.disabled = true;
  fcPlayerDeviceMessage('Collecting logs…');
  try {
    const resp = await fetch('/api/settings/fc-player/device-logs?address=' + encodeURIComponent(fcPlayerDeviceAddress));
    if (!resp.ok) throw new Error((await resp.json().catch(() => ({}))).message || 'Could not collect logs.');
    const link = document.createElement('a');
    link.href = URL.createObjectURL(await resp.blob());
    link.download = (resp.headers.get('Content-Disposition') || '').match(/filename="([^"]+)"/)?.[1] || 'fc-device-logs.txt';
    link.click();
    URL.revokeObjectURL(link.href);
    fcPlayerDeviceMessage('Logs downloaded. Attach the file to your support post.', true);
  } catch (e) {
    fcPlayerDeviceMessage(e.message || 'Could not collect logs.', false);
  }
  btn.disabled = false;
}

async function updateFcPlayerFromDeviceControls() {
  if (await _bdInstall(fcPlayerDeviceAddress)) await refreshFcPlayerDeviceControls();
}

async function refreshFcPlayerDeviceControls() {
  const body = document.getElementById('fc-player-device-controls-status');
  body.textContent = 'Loading…';
  fcPlayerDeviceMessage('');
  try {
    const resp = await fetch('/api/settings/fc-player/device-controls?address=' + encodeURIComponent(fcPlayerDeviceAddress));
    const data = await resp.json();
    if (!data.ok) {
      body.textContent = data.message || 'Could not read device status.';
      return;
    }
    const awake = data.awake === true ? 'Awake' : data.awake === false ? 'Asleep' : data.wakefulness;
    let player = data.player_installed
      ? `Installed (${_escapeHtml(data.player_version || 'version unknown')})`
      : 'Not installed';
    if (data.update_available) {
      player += ` — <span style="color:var(--warning)">update available${data.bundled_version ? ` (${_escapeHtml(data.bundled_version)})` : ''}</span>`;
    }
    const playback = data.player_playing ? 'Playing' : 'Idle';
    const fcUrl = _escapeHtml(data.fastchannels_url || '');
    const fastchannels = data.reaches_fastchannels == null ? ''
      : `<strong>FastChannels</strong>${data.reaches_fastchannels
        ? `<span>Reachable at ${fcUrl}</span>`
        : `<span style="color:var(--warning)">This device can't reach ${fcUrl}, so channels will only show black: ${_escapeHtml(data.reaches_fastchannels_problem)}.${data.fastchannels_url_from_tune ? ' This is the address its last tune used; a new tune picks up a changed one.' : ''}</span>`}`;
    body.innerHTML = `
      <div style="display:grid;grid-template-columns:max-content 1fr;gap:0.25rem 0.8rem">
        <strong>Connection</strong><span style="color:var(--success)">Connected via ADB</span>
        <strong>Device</strong><span>${_escapeHtml(data.model || 'Android TV device')}${data.android_version ? ` · Android ${_escapeHtml(data.android_version)}` : ''}</span>
        <strong>Screen</strong><span>${_escapeHtml(awake)} · Display ${_escapeHtml(data.display_power || 'Unknown')}</span>
        <strong>Player</strong><span>${player} · ${playback}</span>
        ${fastchannels}
        <strong>Keep awake</strong><span>${Number(data.stay_on_while_powered) ? 'On while powered' : 'Off'}</span>
        <strong>Screen off</strong><span>${fcPlayerTimeoutLabel(data.screen_off_timeout)}</span>
        <strong>Sleep</strong><span>${fcPlayerTimeoutLabel(data.sleep_timeout)}</span>
      </div>`;
    document.getElementById('fc-player-device-stay-awake').checked = Number(data.stay_on_while_powered) !== 0;
    setFcPlayerTimeoutSelect('fc-player-device-screen-timeout', data.screen_off_timeout);
    setFcPlayerTimeoutSelect('fc-player-device-sleep-timeout', data.sleep_timeout);
    document.getElementById('fc-player-device-restore').disabled = !data.restore_available;
    document.getElementById('fc-player-device-update').hidden = !data.update_available;
  } catch (e) {
    body.textContent = 'Could not read device status.';
  }
}

async function fcPlayerDevicePost(path, payload = null) {
  try {
    const options = {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({...(payload || {}), address: fcPlayerDeviceAddress}),
    };
    const resp = await fetch(`/api/settings/fc-player/device-controls/${path}`, options);
    const data = await resp.json();
    fcPlayerDeviceMessage(data.message || (data.ok ? 'Saved.' : 'Action failed.'), !!data.ok);
    if (data.ok) await refreshFcPlayerDeviceControls();
  } catch (e) {
    fcPlayerDeviceMessage('Device action failed.', false);
  }
}

function wakeFcPlayerDevice() {
  return fcPlayerDevicePost('wake');
}

function applyFcPlayerHeadlessPreset() {
  return fcPlayerDevicePost('headless');
}

function restoreFcPlayerDeviceSettings() {
  return fcPlayerDevicePost('restore');
}

function saveFcPlayerDevicePowerSettings() {
  return fcPlayerDevicePost('power', {
    stay_awake: document.getElementById('fc-player-device-stay-awake').checked,
    screen_off_timeout: Number(document.getElementById('fc-player-device-screen-timeout').value),
    sleep_timeout: Number(document.getElementById('fc-player-device-sleep-timeout').value),
  });
}

async function runCaptureDiagnostics(drift) {
  const status = document.getElementById('capture-diag-status');
  const box = document.getElementById('capture-diag-result');
  const buttons = ['capture-diag-quick', 'capture-diag-drift'].map(id => document.getElementById(id));
  const total = drift ? 60 : 15;
  buttons.forEach(b => { b.disabled = true; });
  status.className = 'save-status';
  status.textContent = '';
  box.hidden = false;
  box.innerHTML = `<div class="capture-diag-progress"><div class="capture-diag-bar"><div id="capture-diag-fill"></div></div><div class="help" id="capture-diag-progress-text"></div></div>`;
  const fill = document.getElementById('capture-diag-fill');
  const text = document.getElementById('capture-diag-progress-text');
  const began = Date.now();
  const tick = () => {
    const elapsed = (Date.now() - began) / 1000;
    if (elapsed < total) {
      fill.style.width = `${Math.min(100, elapsed / total * 100)}%`;
      text.textContent = `Sampling the capture stream… ${Math.ceil(total - elapsed)} s left. Keep this page open.`;
    } else {
      fill.style.width = '100%';
      text.textContent = 'Analyzing the sample…';
    }
  };
  tick();
  const timer = setInterval(tick, 250);
  let rerun = false;
  try {
    const resp = await fetch('/api/settings/fc-player/capture-diagnostics', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({drift: !!drift}),
    });
    const data = await resp.json();
    if (resp.status === 202 && data.installing) {
      clearInterval(timer);
      rerun = await _waitForCaptureFfprobe(box);
      return;
    }
    if (!resp.ok) throw new Error(data.error || 'Capture test failed.');
    const r = data.result || {};
    const v = r.video || {}, a = r.audio || {}, d = data.dvr || {};
    const rows = [];
    if (r.video) {
      rows.push(['Video', `${v.codec || '?'} ${v.width || '?'}x${v.height || '?'}, labeled ${v.label_fps} fps, ${v.delivered_fps} fps delivered`]);
      rows.push(['Audio', a.codec ? `${a.codec}, ${a.channels} ch, ${a.rate} Hz` : 'none']);
      rows.push(['Speed', `${r.realtime_x}x real time, ${r.kbps} kbps`]);
      rows.push(['A/V offset', `${r.av_start_offset_ms} ms` + (r.drift ? `, drift ${r.drift.drift_ms} ms over ${Math.round(r.seconds)} s` : '')]);
    }
    if (d.version) rows.push(['Channels DVR', `${d.version} on ${d.os || '?'}${d.arch ? ' ' + d.arch : ''}`]);
    const icon = {ok: '✓', note: 'ℹ', warn: '⚠', bad: '✗'};
    box.innerHTML =
      '<ul class="capture-diag-verdicts">' + (data.verdicts || []).map(x =>
        `<li class="capture-diag-${x.level}">${icon[x.level] || ''} ${_escapeHtml(x.text)}</li>`).join('') + '</ul>' +
      '<table class="capture-diag-table">' + rows.map(([k, val]) =>
        `<tr><th>${_escapeHtml(k)}</th><td>${_escapeHtml(String(val))}</td></tr>`).join('') + '</table>';
    box.hidden = false;
  } catch (e) {
    box.hidden = true;
    status.textContent = e.message || 'Capture test failed.';
    status.className = 'save-status error';
  } finally {
    clearInterval(timer);
    buttons.forEach(b => { b.disabled = false; });
    if (rerun) setTimeout(() => runCaptureDiagnostics(drift), 0);
  }
}

// The capture test needs ffprobe, which isn't in the image: the first run installs
// FFmpeg through the capture service. Shows each step until it finishes; true when
// ffprobe is in and the test should run, false when the install failed or stopped
// (the box then says why and what to do).
async function _waitForCaptureFfprobe(box) {
  const steps = [['check', 'Checking installed packages'], ['lists', 'Updating package lists'],
                 ['install', 'Downloading and installing FFmpeg']];
  box.hidden = false;
  box.innerHTML = `<div class="capture-diag-progress">
    <div><strong>Installing FFmpeg (one time)</strong></div>
    <div class="help">The capture test uses ffprobe from FFmpeg, which isn't included with FastChannels. It's about 100 MB and usually takes 1 to 3 minutes. The test starts on its own when it's done.</div>
    <ul class="capture-diag-verdicts" id="capture-ffprobe-steps"></ul>
    <div class="help" id="capture-ffprobe-elapsed"></div></div>`;
  const list = document.getElementById('capture-ffprobe-steps');
  const elapsedEl = document.getElementById('capture-ffprobe-elapsed');
  const began = Date.now();
  let misses = 0;
  const fail = (msg) => {
    box.innerHTML = `<ul class="capture-diag-verdicts"><li class="capture-diag-bad">✗ ${_escapeHtml(msg)}</li></ul>
      <div class="help">Nothing else was changed. Click a test button to try again. If it keeps failing, post this message and the FastChannels log lines that start with [ffprobe-install].</div>`;
    return false;
  };
  for (;;) {
    let t;
    try {
      const resp = await fetch('/api/settings/fc-player/capture-diagnostics/tools');
      t = await resp.json();
      misses = 0;
    } catch (e) {
      if (++misses >= 5) return fail('Lost contact with FastChannels while FFmpeg was installing.');
      await new Promise(res => setTimeout(res, 3000));
      continue;
    }
    if (t.present) {
      box.innerHTML = '<ul class="capture-diag-verdicts"><li class="capture-diag-ok">✓ FFmpeg installed. Starting the test…</li></ul>';
      await new Promise(res => setTimeout(res, 800));
      return true;
    }
    if (t.state === 'failed') return fail(t.message || 'The FFmpeg install failed.');
    if (t.state === 'idle' || t.state === 'installed') {
      // installed without ffprobe can't happen (the installer checks); idle means the
      // capture service restarted mid-install.
      return fail('The FFmpeg install stopped before it finished (FastChannels may have restarted).');
    }
    const cur = steps.findIndex(([k]) => k === t.step);
    list.innerHTML = steps.map(([k, label], i) => {
      const done = cur > i, now = cur === i || (cur < 0 && i === 0);
      return `<li class="capture-diag-${done ? 'ok' : 'note'}"${!done && !now ? ' style="opacity:.5"' : ''}>${done ? '✓' : now ? '…' : '·'} ${_escapeHtml(label)}</li>`;
    }).join('');
    const secs = Math.round((Date.now() - began) / 1000);
    elapsedEl.textContent = `${Math.floor(secs / 60)}:${String(secs % 60).padStart(2, '0')} elapsed. If you leave this page the install keeps going; run the test again when you're back.`;
    if (Date.now() - began > 25 * 60 * 1000) return fail('The FFmpeg install is taking far longer than it should. Check the FastChannels log.');
    await new Promise(res => setTimeout(res, 2000));
  }
}

async function testFcPlayer() {
  const statusEl = document.getElementById('fc-player-encoder-status');
  statusEl.textContent = 'Testing…';
  statusEl.className = 'save-status';
  try {
    const resp = await fetch('/api/settings/fc-player/test', {method: 'POST'});
    const data = await resp.json();
    statusEl.textContent = data.message || (data.ok ? 'Connected' : 'Connection failed.');
    statusEl.className = 'save-status ' + (data.ok ? 'ok' : 'error');
  } catch (e) {
    statusEl.textContent = 'Connection failed.';
    statusEl.className = 'save-status error';
  }
}

function openAh4cScriptsModal() {
  // Suggested only — the ah4c container may run on a different machine/network
  // than whoever is loading this settings page, so this is a starting point for
  // the user to confirm or override, never submitted as-is without their eyes on it.
  const urlInput = document.getElementById('ah4c-scripts-url');
  urlInput.value = urlInput.dataset.default || window.location.origin;
  document.getElementById('ah4c-scripts-modal').classList.add('open');
  updateAh4cScriptsCommand();
}

function _ah4cScriptsExportUrl(serverUrl) {
  return serverUrl.replace(/\/+$/, '') + '/api/settings/fc-player/ah4c-scripts?url=' + encodeURIComponent(serverUrl);
}

function updateAh4cScriptsCommand() {
  const box = document.getElementById('ah4c-scripts-command');
  if (!box) return;
  const url = document.getElementById('ah4c-scripts-url').value.trim();
  // $STREAMER_APP is expanded inside the ah4c container, relative to its /opt
  // working directory — i.e. exactly the directory ah4c loads scripts from.
  box.value = url
    ? `docker exec ah4c sh -c 'cd /opt && curl -fsS "${_ah4cScriptsExportUrl(url)}" | tar xz -C "$STREAMER_APP"'`
    : '';
  // Grow to fit so the whole command shows at any width (it wraps more on phones).
  box.style.height = 'auto';
  box.style.height = box.scrollHeight + 'px';
}

async function copyAh4cScriptsCommand() {
  const box = document.getElementById('ah4c-scripts-command');
  if (!box || !box.value) return;
  try {
    await navigator.clipboard.writeText(box.value);
  } catch (e) {
    box.select();
    document.execCommand('copy');
  }
  const btn = document.getElementById('ah4c-scripts-copy-btn');
  if (btn) {
    btn.textContent = 'Copied';
    setTimeout(() => { btn.textContent = 'Copy command'; }, 1500);
  }
}

function closeAh4cScriptsModal() {
  document.getElementById('ah4c-scripts-modal').classList.remove('open');
}

function downloadAh4cScripts() {
  const url = document.getElementById('ah4c-scripts-url').value.trim();
  if (!url) return;
  window.location.href = '/api/settings/fc-player/ah4c-scripts?url=' + encodeURIComponent(url);
  closeAh4cScriptsModal();
}


// ── ah4c Connect: FastChannels fills in an existing ah4c's settings ─────────
let _ah4cConnectPreview = null;

function _el(tag, attrs, text) {
  const el = document.createElement(tag);
  Object.entries(attrs || {}).forEach(([k, v]) => { if (v !== undefined && v !== null) el.setAttribute(k, v); });
  if (text !== undefined) el.textContent = text;
  return el;
}

function _ah4cConnectStatus(text, cls) {
  const el = document.getElementById('ah4c-connect-status');
  el.textContent = text || '';
  el.className = 'save-status ' + (cls || '');
}

async function openAh4cConnectModal() {
  const urlInput = document.getElementById('ah4c-connect-url');
  urlInput.value = document.getElementById('fc-player-ah4c-url').value.trim();
  const fcInput = document.getElementById('ah4c-connect-fc-url');
  fcInput.value = fcInput.dataset.default || window.location.origin;
  document.getElementById('ah4c-connect-result').hidden = true;
  document.getElementById('ah4c-connect-apply-btn').disabled = true;
  _ah4cConnectPreview = null;
  _ah4cConnectStatus('');
  document.getElementById('ah4c-connect-modal').classList.add('open');
  if (urlInput.value) {
    previewAh4cConnect();
  } else {
    // Nothing to check yet: show the compose file so a new user can start ah4c.
    document.getElementById('ah4c-connect-compose-details').open = true;
    try {
      const resp = await fetch('/api/settings/fc-player/ah4c-connect');
      const data = await resp.json();
      if (data.compose) document.getElementById('ah4c-connect-compose').value = data.compose;
    } catch (e) { /* compose stays empty; Check ah4c fills it */ }
  }
}

// Editing either address makes the preview belong to a different ah4c (or a
// different FastChannels address), so Save waits for a fresh Check ah4c.
function invalidateAh4cConnectPreview() {
  if (!_ah4cConnectPreview) return;
  _ah4cConnectPreview = null;
  document.getElementById('ah4c-connect-apply-btn').disabled = true;
  const box = document.getElementById('ah4c-connect-result');
  box.hidden = true;
  box.textContent = '';
  _ah4cConnectStatus('Address changed. Click Check ah4c again.');
}

function closeAh4cConnectModal() {
  document.getElementById('ah4c-connect-modal').classList.remove('open');
}

async function previewAh4cConnect() {
  const url = document.getElementById('ah4c-connect-url').value.trim();
  const fcUrl = document.getElementById('ah4c-connect-fc-url').value.trim();
  const box = document.getElementById('ah4c-connect-result');
  const applyBtn = document.getElementById('ah4c-connect-apply-btn');
  applyBtn.disabled = true;
  _ah4cConnectPreview = null;
  _ah4cConnectStatus('Checking ah4c…');
  let data;
  try {
    const qs = new URLSearchParams({url, fastchannels_url: fcUrl});
    const resp = await fetch('/api/settings/fc-player/ah4c-connect?' + qs.toString());
    data = await resp.json();
  } catch (e) {
    _ah4cConnectStatus('Couldn’t ask FastChannels to check ah4c.', 'error');
    return;
  }
  if (data.compose) document.getElementById('ah4c-connect-compose').value = data.compose;
  box.textContent = '';
  if (!data.ok) {
    _ah4cConnectStatus(data.message || 'Check failed.', 'error');
    box.hidden = true;
    return;
  }
  _ah4cConnectStatus('ah4c ' + (data.version || '') + ' found.', 'ok');
  // Save goes to exactly the ah4c and FastChannels address that were checked.
  _ah4cConnectPreview = {...data, fastchannels_url: fcUrl};
  renderAh4cConnectPreview(data);
  box.hidden = false;
  applyBtn.disabled = data.missing_mounts.length > 0;
}

function _ah4cNotice(box, cls, text) {
  const div = _el('div', {class: 'ah4c-connect-notice ' + cls});
  div.textContent = text;
  box.appendChild(div);
  return div;
}

const _AH4C_ADDRESS_FIELDS = {
  IPADDRESS: {
    placeholder: '192.168.1.30:7654',
    required: 'Enter the address Channels DVR uses to reach ah4c.',
    help: 'The address Channels DVR uses to reach ah4c.',
    unusableCurrent: (a) => 'Channels DVR can’t reach ah4c at ' + a + '. Enter ah4c’s address on your network.',
    unusableGuess: (a) => 'FastChannels reaches ah4c at ' + a + ', which Channels DVR can’t use. Enter ah4c’s address on your network.',
    replacing: (a) => 'Replaces ' + a + ', which Channels DVR can’t reach.',
  },
  CHANNELSIP: {
    placeholder: '192.168.1.20:8089',
    help: 'The address ah4c uses to reach Channels DVR.',
    unusableCurrent: (a) => 'ah4c can’t reach Channels DVR at ' + a + '. Enter Channels DVR’s address on your network.',
    unusableGuess: (a) => 'FastChannels reaches Channels DVR at ' + a + ', which ah4c can’t use. Enter Channels DVR’s address on your network.',
    replacing: (a) => 'Replaces ' + a + ', which ah4c can’t reach from inside its container.',
  },
};

function renderAh4cConnectPreview(data) {
  const box = document.getElementById('ah4c-connect-result');
  if (data.missing_mounts.length) {
    const div = _ah4cNotice(box, 'error',
      'ah4c won’t save settings until these folders are mounted into its container: ' +
      data.missing_mounts.join(', ') + '. Add them to its compose file (see the example below), recreate the container, then check again.');
    div.appendChild(_el('div', {class: 'help'}, 'Using Project One-Click? Install its “ah4c-minimal” action instead of “ah4c”. It mounts every folder and leaves the settings for FastChannels to fill in.'));
    document.getElementById('ah4c-connect-compose-details').open = true;
  }
  if (data.replaces_streamer_app) {
    const div = _ah4cNotice(box, 'warn', '');
    const label = _el('label', {style: 'display:flex;gap:0.5rem;align-items:flex-start;cursor:pointer'});
    const cb = _el('input', {type: 'checkbox', id: 'ah4c-connect-switch'});
    label.appendChild(cb);
    label.appendChild(_el('span', {}, 'This ah4c is set up for ' + data.replaces_streamer_app +
      '. Switching it to FastChannels stops channels that use those scripts. Switch it anyway.'));
    div.appendChild(label);
  }
  if (data.restart_pending) {
    const what = (data.restart_pending_for || []).join(', ');
    _ah4cNotice(box, 'warn', 'ah4c has saved changes that apply when it restarts' + (what ? ': ' + what : '') +
      '. Until then, what’s shown here may not match what ah4c is running. Saving restarts it if nothing is playing.');
  }
  if (data.active_tunes) {
    _ah4cNotice(box, 'warn', 'ah4c is streaming right now. Settings save now, but ah4c won’t restart to apply them until nothing is playing.');
  }

  box.appendChild(_el('div', {class: 'toggle-row-label', style: 'margin:0.75rem 0 0.25rem'}, 'Settings'));
  const table = _el('table', {class: 'ah4c-tuners-table'});
  const head = table.createTHead().insertRow();
  ['Setting', 'Now', 'After'].forEach((h) => head.appendChild(_el('th', {}, h)));
  const body = table.createTBody();
  data.settings.forEach((r) => {
    const row = body.insertRow();
    row.insertCell().textContent = r.label;
    row.insertCell().textContent = r.current || '(blank)';
    const after = row.insertCell();
    const addr = _AH4C_ADDRESS_FIELDS[r.key];
    if (addr && !r.locked) {
      // Used across the network, so it has to work from there, not just from
      // FastChannels (a Docker service name or localhost doesn't).
      const input = _el('input', {type: 'text', class: 'ah4c-connect-address', 'data-key': r.key, placeholder: addr.placeholder, style: 'width:100%'});
      input.value = r.proposed;
      after.appendChild(input);
      const note = (data.address_notes || {})[r.key] || {};
      let text = addr.help;
      if (note.current && r.proposed && r.proposed !== note.current) text = addr.replacing(note.current);
      else if (note.current) text = addr.unusableCurrent(note.current);
      else if (note.guess && !r.proposed) text = addr.unusableGuess(note.guess);
      after.appendChild(_el('div', {class: 'ah4c-tuner-note'}, text));
    } else if (r.action === 'ok') {
      after.textContent = 'No change';
    } else if (r.action === 'locked') {
      after.appendChild(_el('span', {class: 'ah4c-tuner-badge warn'}, 'Set in compose'));
      after.appendChild(_el('div', {class: 'ah4c-tuner-note'}, 'Change it there to ' + r.key + '=' + r.proposed));
    } else {
      after.textContent = r.proposed;
    }
  });
  box.appendChild(table);

  box.appendChild(_el('div', {class: 'toggle-row-label', style: 'margin:1rem 0 0.25rem'}, 'Tuners'));
  if (data.tuners_locked) {
    box.appendChild(_el('div', {class: 'help'}, 'ah4c’s tuners are set in its compose file (NUMBER_TUNERS), so FastChannels leaves them alone. Change them there.'));
    (data.tuners || []).forEach((t, i) => box.appendChild(_el('div', {class: 'help'}, '#' + i + ': ' + (t.tunerIP || '(none)') + ' → ' + (t.encoderURL || t.cmd || '(none)'))));
    return;
  }
  box.appendChild(_el('div', {class: 'help', style: 'margin-bottom:0.5rem'}, 'One row per Fire TV or Android TV and the encoder that captures its HDMI output.'));
  const list = _el('datalist', {id: 'ah4c-connect-devices'});
  (data.known_devices || []).forEach((d) => list.appendChild(_el('option', {value: d})));
  box.appendChild(list);
  const rows = _el('div', {id: 'ah4c-connect-tuners'});
  box.appendChild(rows);
  if (data.tuners.length) {
    // Each row remembers which ah4c tuner it came from, so removing one row
    // doesn't move the next tuner's ah4c-only settings onto its neighbour.
    data.tuners.forEach((t, i) => addAh4cConnectTunerRow(t, i));
  } else {
    addAh4cConnectTunerRow({tunerIP: '', encoderURL: '', locked: {}});
  }
  const add = _el('button', {class: 'btn btn-secondary', type: 'button', style: 'margin-top:0.5rem'}, 'Add tuner');
  add.onclick = () => addAh4cConnectTunerRow({tunerIP: '', encoderURL: '', locked: {}});
  box.appendChild(add);
}

function addAh4cConnectTunerRow(t, index) {
  const rows = document.getElementById('ah4c-connect-tuners');
  const row = _el('div', {class: 'ah4c-connect-tuner', style: 'display:flex;gap:0.5rem;flex-wrap:wrap;margin-bottom:0.4rem'});
  if (Number.isInteger(index)) row.dataset.index = String(index);
  const locks = t.locked || {};
  const ip = _el('input', {type: 'text', class: 'ah4c-connect-ip', placeholder: 'Fire TV address, e.g. 192.168.1.40', list: 'ah4c-connect-devices', style: 'flex:1 1 180px'});
  ip.value = t.tunerIP || '';
  ip.disabled = !!locks.tunerIP;
  const enc = _el('input', {type: 'text', class: 'ah4c-connect-enc', placeholder: 'Encoder URL, e.g. http://192.168.1.50:8090/stream0', style: 'flex:2 1 260px'});
  enc.value = t.encoderURL || '';
  enc.disabled = !!locks.encoderURL;
  if (t.cmd) enc.placeholder = 'Uses a command set in ah4c (CMD)';
  const del = _el('button', {class: 'btn btn-secondary', type: 'button', title: 'Remove this tuner'}, '✕');
  del.onclick = () => row.remove();
  del.disabled = !!(locks.tunerIP || locks.encoderURL);
  row.append(ip, enc, del);
  rows.appendChild(row);
}

async function applyAh4cConnect() {
  const data = _ah4cConnectPreview;
  if (!data) return;
  const sw = document.getElementById('ah4c-connect-switch');
  if (data.replaces_streamer_app && !(sw && sw.checked)) {
    _ah4cConnectStatus('Tick the box to confirm switching ah4c to FastChannels.', 'error');
    return;
  }
  const payload = {
    url: data.url,
    fastchannels_url: data.fastchannels_url,
    allow_streamer_switch: !!(sw && sw.checked),
  };
  payload.addresses = {};
  for (const input of document.querySelectorAll('#ah4c-connect-result .ah4c-connect-address')) {
    const field = _AH4C_ADDRESS_FIELDS[input.dataset.key];
    if (field.required && !input.value.trim()) {
      _ah4cConnectStatus(field.required, 'error');
      input.focus();
      return;
    }
    payload.addresses[input.dataset.key] = input.value.trim();
  }
  if (!data.tuners_locked) {
    payload.tuners = Array.from(document.querySelectorAll('#ah4c-connect-tuners .ah4c-connect-tuner'))
      .map((row) => {
        const t = {tunerIP: row.querySelector('.ah4c-connect-ip').value.trim(),
                   encoderURL: row.querySelector('.ah4c-connect-enc').value.trim()};
        if (row.dataset.index !== undefined) t.index = Number(row.dataset.index);
        return t;
      })
      .filter((t) => t.tunerIP || t.encoderURL);
    if (!payload.tuners.length && data.tuners.length) {
      if (!confirm('This removes all ' + data.tuners.length + ' tuner(s) from ah4c, including any settings made in ah4c for them. Remove them all?')) return;
      payload.clear_tuners = true;
    }
  }
  const btn = document.getElementById('ah4c-connect-apply-btn');
  btn.disabled = true;
  _ah4cConnectStatus('Saving to ah4c. If it needs a restart this takes up to a minute…');
  let result;
  try {
    const resp = await fetch('/api/settings/fc-player/ah4c-connect', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)});
    result = await resp.json();
  } catch (e) {
    _ah4cConnectStatus('Lost contact while saving. Click Check ah4c to see where it got to.', 'error');
    btn.disabled = false;
    return;
  }
  if (!result.ok) {
    _ah4cConnectStatus(result.message || 'Save failed.', 'error');
    btn.disabled = false;
    return;
  }
  const pending = {
    busy: 'Saved, but ah4c is streaming, so it hasn’t restarted. Restart it from ah4c’s Settings page when nothing is playing.',
    failed: 'Saved, but ah4c wouldn’t restart. Restart its container to apply the settings.',
    no_return: 'Saved, but ah4c hasn’t come back after restarting. Check that its container has “restart: unless-stopped”, then start it.',
  };
  let message;
  if (result.capture_enabled) {
    message = result.restart === 'done'
      ? 'Done. ah4c restarted with the new settings, and ah4c Capture is on here.'
      : 'Done. ah4c Capture is on here.';
  } else if (!result.uses_fastchannels_scripts) {
    const fixes = (result.locked_settings || []).map((r) => r.key + '=' + r.proposed).join(', ');
    message = 'Saved what FastChannels could, but ah4c isn’t using the FastChannels scripts, so ah4c Capture stays off here. '
      + (fixes ? 'Change these in ah4c’s compose file or stack: ' + fixes + '. Then recreate the container and run this again. '
        + 'With Project One-Click, its “ah4c-minimal” action avoids this: it leaves these settings unset.' : '');
  } else {
    message = (pending[result.restart] || 'Saved.')
      + ' ah4c Capture stays off here until ah4c is running the new settings. After it restarts, run Set up ah4c again to turn Capture on.';
  }
  _ah4cConnectStatus(message, result.capture_enabled ? 'ok' : 'error');
  // The server changed the ah4c Capture settings only when it turned Capture on.
  // Reload then, so the settings form doesn't keep stale toggles that a later
  // save would write back.
  if (result.capture_enabled) setTimeout(() => location.reload(), 2500);
}


const tveProviders = settingsBootstrap.tveProviders || [];
const tveProviderMap = Object.fromEntries(tveProviders.map((p) => [p.id, p]));
const tvePasswordPlaceholder = settingsBootstrap.tvePasswordPlaceholder || 'TV provider password';

function selectedTveProvider() {
  const select = document.getElementById('tve-provider');
  const providerId = select?.value || 'Cox';
  return tveProviderMap[providerId] || tveProviderMap.Cox || tveProviders[0] || {id: 'Cox', name: 'Cox'};
}

function filterTveProviders() {
  const query = (document.getElementById('tve-provider-search')?.value || '').trim().toLowerCase();
  const select = document.getElementById('tve-provider');
  if (!select) return;
  for (const option of select.options) {
    option.hidden = query && !option.textContent.toLowerCase().includes(query) && !option.value.toLowerCase().includes(query);
  }
}

function updateTveProviderFields() {
  const select = document.getElementById('tve-provider');
  const provider = selectedTveProvider();
  const username = document.getElementById('tve-username');
  const password = document.getElementById('tve-password');
  const hint = document.getElementById('tve-provider-hint');
  const testBtn = document.getElementById('tve-test-btn');
  const lastStatus = document.getElementById('tve-last-status');
  if (username) username.placeholder = `${provider.name} username`;
  if (password) password.placeholder = tvePasswordPlaceholder;
  if (hint) {
    hint.textContent = provider.id === 'Cox'
      ? 'Used by all TVE sources. Tries a fast native Cox sign-in first; Cox accounts that have moved to Spectrum sign in on Spectrum\'s own page (browser-assisted) instead.'
      : `Used by all TVE sources — signs in through ${provider.name}'s own login (scripted where possible, browser-assisted sign-in below otherwise).`;
  }
  // "Test" is a fast, genuine credential check only for Cox (native scripted
  // login). For every other provider it's now redundant with the network
  // list's own "Sign in (browser)" buttons below — and the "Last test" line
  // it feeds just shows stale, out-of-context text once you're using those
  // instead (confirmed live 2026-08-05: a months-old scripted-auth error sat
  // there sandwiched between unrelated hint/status text). Hide both for
  // non-Cox rather than let them accumulate irrelevant leftovers.
  const isCox = provider.id === 'Cox';
  if (testBtn) testBtn.style.display = isCox ? '' : 'none';
  if (lastStatus) lastStatus.style.display = isCox ? '' : 'none';
  // Hulu signs in with a code, so there's no username or password to ask for.
  const isHulu = provider.id === 'Hulu';
  const huluRow = document.getElementById('tve-hulu-link');
  if (huluRow) huluRow.style.display = isHulu ? 'block' : 'none';
  const credentials = document.querySelector('.tve-credentials');
  if (credentials) credentials.style.display = isHulu ? 'none' : '';
  if (hint) hint.style.display = isHulu ? 'none' : '';
  // Nor anything for "Sign in for me" to fill in: Hulu is always by code.
  const methodRow = document.getElementById('tve-signin-method');
  if (methodRow) methodRow.style.display = isHulu ? 'none' : 'flex';
  const googleRow = document.getElementById('tve-google-signin-row');
  if (googleRow) googleRow.dataset.youtubeTv = provider.id === 'YouTubeTV' ? '1' : '';
  _updateTveGoogleRowForMethod();
  if (select) select.dataset.previousProvider = provider.id;
}

// Keeps the "TVE is disabled" banner in sync with the toggle without
// needing a page reload — called on toggle change, and after any save/reset
// that could have changed is_enabled. A disabled account fails every
// scraper and every "Sign in" click with no other visible indication
// otherwise (observed live 2026-08-11: resetTveState() correctly unchecks
// this — nothing to enable right after wiping credentials — but nothing
// told the user it was still off after they re-entered new credentials).
function _updateTveDisabledWarning() {
  const warning = document.getElementById('tve-disabled-warning');
  const enabledCheckbox = document.getElementById('tve-enabled');
  if (!warning || !enabledCheckbox) return;
  warning.style.display = enabledCheckbox.checked ? 'none' : 'block';
}

async function saveTveMvpdSettings() {
  const status = document.getElementById('tve-status');
  const usernameField = document.getElementById('tve-username');
  const passwordField = document.getElementById('tve-password');
  const enabledCheckbox = document.getElementById('tve-enabled');
  // resetTveState() explicitly unchecks this (correctly — there's nothing to
  // enable right after a reset), but nothing re-checked it afterward: saving
  // freshly re-entered credentials with "Enabled" still off silently left
  // the whole account disabled, and "Sign in to all" then just failed with
  // no visible explanation (observed live 2026-08-11). Auto-check it only
  // when credentials are genuinely being set for the first time (no
  // password was previously configured) — never overrides a deliberate
  // uncheck on an account that already has saved credentials.
  const hadNoPasswordBefore = passwordField.placeholder !== 'Password saved - leave blank to keep';
  // Hulu has no password, so for it "first time" is the save that picks Hulu.
  const pickingHulu = document.getElementById('tve-provider').value === 'Hulu'
    && window.FC_SETTINGS_BOOTSTRAP?.tveSelectedMsoId !== 'Hulu';
  if (hadNoPasswordBefore && (pickingHulu || (usernameField.value.trim() && passwordField.value))) {
    enabledCheckbox.checked = true;
  }
  _updateTveDisabledWarning();
  const body = {
    provider_id: document.getElementById('tve-provider').value,
    is_enabled: enabledCheckbox.checked,
    username: usernameField.value.trim(),
    password: passwordField.value,
  };
  status.className = 'save-status';
  status.textContent = 'Saving…';
  try {
    const r = await fetch('/api/settings/tve/mvpd', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(body),
    });
    const data = await r.json();
    if (!r.ok) throw new Error(data.error || `HTTP ${r.status}`);
    document.getElementById('tve-password').value = '';
    document.getElementById('tve-password').placeholder = data.password_configured ? 'Password saved - leave blank to keep' : 'TV provider password';
    if (window.FC_SETTINGS_BOOTSTRAP) {
      window.FC_SETTINGS_BOOTSTRAP.tveSelectedMsoId = data.selected_mso_id;
      window.FC_SETTINGS_BOOTSTRAP.tveXfinityCookieJarCapturedAt = data.xfinity_cookie_jar_captured_at;
    }
    _renderTveXfinityCacheStatus();
    status.className = 'save-status ok';
    status.textContent = '✓ Saved';
    setTimeout(() => { status.textContent = ''; }, 2500);
    return true;
  } catch (e) {
    status.className = 'save-status error';
    status.textContent = '✕ ' + e.message;
    return false;
  }
}

async function testTveMvpd() {
  const saved = await saveTveMvpdSettings();
  if (!saved) return;

  // "Test" is the real sign-in for every provider. Cox used to get a quick
  // synchronous scripted check here instead, but Adobe's "Cox" MVPD now
  // hands a Spectrum-migrated Cox account to Spectrum's own login page
  // (confirmed live 2026-09-24), which only the browser-assisted flow can
  // complete — and that flow already tries the scripted Cox login first.
  openMvpdLoginModal('legacy', 'HISTORY');
}

async function unlinkHulu() {
  if (!confirm('Unlink Hulu? TV Everywhere, Hulu + Live TV and CBS all stop using this Hulu sign-in.')) return;
  const r = await fetch('/api/hulu-link', { method: 'DELETE' }).catch(() => null);
  if (r && r.ok) location.reload();
  else alert('Could not unlink Hulu.');
}

async function resetTveState() {
  if (!confirm('Delete the saved TV provider username/password, every cached network sign-in, and the browser\'s saved login session?\n\nThis cannot be undone — you\'ll need to re-enter your TV provider credentials and sign in to each network again.')) return;
  const status = document.getElementById('tve-status');
  status.className = 'save-status';
  status.textContent = 'Resetting…';
  try {
    const r = await fetch('/api/settings/tve/reset', { method: 'POST' });
    const data = await r.json();
    if (!r.ok) throw new Error(data.error || `HTTP ${r.status}`);
    status.className = 'save-status ok';
    status.textContent = '✓ Reset';
    document.getElementById('tve-username').value = '';
    document.getElementById('tve-password').value = '';
    document.getElementById('tve-password').placeholder = 'TV provider password';
    document.getElementById('tve-enabled').checked = false;
    _updateTveDisabledWarning();
    if (window.FC_SETTINGS_BOOTSTRAP) {
      window.FC_SETTINGS_BOOTSTRAP.tveXfinityCookieJarCapturedAt = null;
    }
    _renderTveXfinityCacheStatus();
    loadTveNetworkStatus();
  } catch (e) {
    status.className = 'save-status error';
    status.textContent = '✕ Reset failed: ' + e.message;
  }
}

// ── MVPD interactive browser sign-in (Adobe Pass second-screen pairing) ────
// Same streamed-screenshot/forwarded-input pattern as Sling's own FAST
// sign-in (app/templates/admin/sources.html), applied to Adobe Pass instead —
// see app/worker.py's run_mvpd_browser_login docstring for why this exists
// (some MSO login pages block scripted clients outright, browser TLS
// impersonation included).
// Six networks share this one streamed-browser modal, each with its own
// backend flow and endpoint prefix (see app/tve/status.py's 'family' field):
// 'legacy' (A+E/Warner, needs a requestor_id) and 'nbc'/'fox'/'amcn'/
// 'discovery' (each a single fixed target, no requestor_id). They all
// report through the same status/redis keys as the legacy family's modal,
// so this same polling code works unchanged. (FOX One signs in from its
// own card on the Sources page.)
const MVPD_LOGIN_FAMILIES = {
  legacy:    { base: '/api/settings/tve/browser-login', needsRequestor: true },
  nbc:       { base: '/api/settings/tve/nbc/browser-login', needsRequestor: false },
  fox:       { base: '/api/settings/tve/fox/browser-login', needsRequestor: false },
  amcn:      { base: '/api/settings/tve/amcn/browser-login', needsRequestor: false },
  discovery: { base: '/api/settings/tve/discovery/browser-login', needsRequestor: false },
  tcm:       { base: '/api/settings/tve/link-login', needsRequestor: false },
  versant:   { base: '/api/settings/tve/link-login', needsRequestor: false },
  univision: { base: '/api/settings/tve/link-login', needsRequestor: false },
  disney:    { base: '/api/settings/tve/link-login', needsRequestor: false },
  tennis:    { base: '/api/settings/tve/link-login', needsRequestor: false },
  dazn:      { base: '/api/settings/tve/link-login', needsRequestor: false },
  cspan:     { base: '/api/settings/tve/link-login', needsRequestor: false },
  sundance:  { base: '/api/settings/tve/link-login', needsRequestor: false },
  cnn:       { base: '/api/settings/tve/link-login', needsRequestor: false },
  nesn:      { base: '/api/settings/tve/link-login', needsRequestor: false },
  monumental: { base: '/api/settings/tve/link-login', needsRequestor: false },
  altitude:  { base: '/api/settings/tve/link-login', needsRequestor: false },
  motv:      { base: '/api/settings/tve/link-login', needsRequestor: false },
  snp:       { base: '/api/settings/tve/link-login', needsRequestor: false },
  newsmax:   { base: '/api/settings/tve/link-login', needsRequestor: false },
  bein:      { base: '/api/settings/tve/link-login', needsRequestor: false },
  google:    { base: '/api/settings/tve/google/browser-login', needsRequestor: false },
};
// Phone-link sign-in (app/tve/link_login.py): the families whose provider
// login can happen on the user's own device instead of in our browser.
// Discovery is NOT here: its phone-link was retired when it moved to the
// Bolt/Max backend (link_login.py guards the old path), so Discovery signs
// in only through its own browser flow. The Google step isn't a network
// sign-in, so it stays browser-only too.
MVPD_LOGIN_FAMILIES.link = { base: '/api/settings/tve/link-login', needsRequestor: false };
const TVE_LINK_FAMILIES = new Set(['legacy', 'nbc', 'tcm', 'fox', 'amcn', 'versant', 'univision', 'disney', 'tennis', 'dazn', 'cspan', 'sundance', 'cnn', 'nesn', 'monumental', 'altitude', 'motv', 'snp', 'newsmax', 'bein']);
// Families with no browser sign-in at all: always the phone link.
const TVE_LINK_ONLY_FAMILIES = new Set(['tcm', 'versant', 'univision', 'disney', 'tennis', 'dazn', 'cspan', 'sundance', 'cnn', 'nesn', 'monumental', 'altitude', 'motv', 'snp', 'newsmax', 'bein']);
let _mvpdLoginActive = false;
let _mvpdLoginDone = false;
let _mvpdLoginPollTimer = null;
let _mvpdLoginFamily = 'legacy';
// Which requestor_id the current single (non-batch) sign-in's poll loop
// should accept a terminal status for — see _pollMvpdLoginModal's
// requestor_id check for why this matters (the legacy family's 7
// requestors share one status key).
let _mvpdLoginRequestorId = null;

// What to retry with after a force-stop — set by openMvpdLoginModal itself so
// forceStopMvpdLogin never needs family/requestorId embedded in an inline
// onclick (JSON.stringify()'d values inside a double-quoted HTML attribute
// broke on their own quote characters — code review, 2026-08-10).
let _mvpdLoginRetryArgs = null;

// This deliberately shows "last signed in" timestamps, not a live "signed
// in ✓" badge — cached TVE credentials have been observed to expire
// unpredictably, so a badge implying current validity would be misleading
// the same way the old scripted-only "Test" button was. See app/tve/status.py.
function _tveRelativeTime(unixSeconds) {
  if (!unixSeconds) return 'Never';
  const deltaMs = Date.now() - unixSeconds * 1000;
  const mins = Math.floor(deltaMs / 60000);
  if (mins < 1) return 'just now';
  if (mins < 60) return `${mins}m ago`;
  const hours = Math.floor(mins / 60);
  if (hours < 24) return `${hours}h ago`;
  const days = Math.floor(hours / 24);
  return `${days}d ago`;
}

// Xfinity/Comcast_SSO's browser-assisted sign-in harvests a cookie jar
// (Akamai Bot Manager + the Xfinity SESSION cookie) that every network's
// sign-in can then reuse over plain HTTP with no browser at all — see
// app/tve/adobe_pass.py's authorize_mvpd() and app/worker.py's
// _harvest_and_save_xfinity_cookies. Those cookies expire on their own
// timeline (observed ~2-4h for the short-lived ones), silently, with no
// user-visible signal otherwise — this just surfaces the last-refreshed
// age so "why did signing in just open a browser again" is answerable at
// a glance instead of a mystery. Only shown for Comcast_SSO; meaningless
// for Cox (which never needs a browser at all) or other MSOs (which don't
// have this mechanism yet).
function _renderTveXfinityCacheStatus() {
  const el = document.getElementById('tve-xfinity-cache-status');
  if (!el) return;
  const bootstrap = window.FC_SETTINGS_BOOTSTRAP || {};
  if (bootstrap.tveSelectedMsoId !== 'Comcast_SSO') {
    el.style.display = 'none';
    return;
  }
  el.style.display = 'block';
  const capturedAt = bootstrap.tveXfinityCookieJarCapturedAt;
  if (!capturedAt) {
    el.textContent = 'Xfinity sign-in cache: none saved yet — the next sign-in will open a browser.';
    return;
  }
  el.textContent = `Xfinity sign-in cache: last refreshed ${_tveRelativeTime(capturedAt)} — networks reuse this over plain HTTP until it goes stale, then automatically fall back to opening a browser.`;
}

function _escapeHtml(value) {
  const div = document.createElement('div');
  div.textContent = String(value == null ? '' : value);
  return div.innerHTML;
}

async function loadTveNetworkStatus() {
  const container = document.getElementById('tve-network-status');
  if (!container) return;
  try {
    const r = await fetch('/api/settings/tve/status');
    const d = await r.json();
    const row = n => {
      const signedIn = !!n.last_signed_in_at;
      const attention = !!n.needs_signin || (!!n.last_error_message && !n.unsupported);
      const dot = n.unsupported ? 'off' : (!signedIn || n.needs_signin ? 'warn' : (attention ? 'warn' : 'ok'));
      // Generic how-to text only matters before a sign-in; failures always show.
      let note = '';
      if (n.unsupported) note = `<div class="tve-note">${_escapeHtml(n.unsupported)}</div>`;
      else if (n.needs_signin && !n.never_signed_in) note = `<div class="tve-note warn">${_escapeHtml(n.last_error_message || 'The saved sign-in stopped working.')}</div>`;
      else if (n.last_error_message) note = `<div class="tve-note bad">Last attempt failed ${_tveRelativeTime(n.last_error_at)}: ${_escapeHtml(n.last_error_message)}</div>`;
      else if (n.note && !signedIn) note = `<div class="tve-note">${n.note}</div>`;
      const chip = n.separate_provider
        ? `<span class="tve-chip" title="Chosen on this source's card under Sources, where it can also be signed in">${_escapeHtml(n.separate_provider)}</span>` : '';
      const requestorArg = n.requestor_id ? `'${n.requestor_id}'` : 'null';
      const methodArg = n.signin_method ? `'${n.signin_method}'` : 'null';
      const signIn = `openMvpdLoginModal('${n.family}', ${requestorArg}, ${methodArg})`;
      let age = signedIn && !n.needs_signin ? _tveRelativeTime(n.last_signed_in_at) : '';
      let action = '';
      if (n.family && !n.unsupported) {
        if (!signedIn || n.needs_signin) {
          action = `<button class="btn btn-audit tve-act${n.needs_signin ? ' attn' : ''}" type="button" title="Sign in to just this network. Your saved credentials are reused and no other network is touched." onclick="${signIn}">${n.needs_signin && !n.never_signed_in ? 'Sign in again' : 'Sign in'}</button>`;
        } else {
          const label = _escapeHtml(n.label).replace(/'/g, "\\'");
          action = `<details class="tve-menu"><summary title="Options" aria-label="Options for ${_escapeHtml(n.label)}">&#8943;</summary>
            <div class="tve-pop">
              <button type="button" onclick="this.closest('details').open=false;${signIn}">Sign in again</button>
              <button type="button" class="danger" onclick="this.closest('details').open=false;signOutTveNetwork('${n.family}', ${requestorArg}, '${label}')">Sign out</button>
            </div></details>`;
        }
      }
      return `<div class="tve-row"><span class="tve-dot ${dot}"></span>
        <div class="tve-main"><div class="tve-name">${n.label}${chip}</div>${note}</div>
        <div class="tve-side"><span class="tve-age">${age}</span>${action}</div></div>`;
    };
    const nets = d.networks || [];
    const todo = nets.filter(n => !n.unsupported && (!n.last_signed_in_at || n.needs_signin));
    const done = nets.filter(n => !n.unsupported && n.last_signed_in_at && !n.needs_signin);
    const na = nets.filter(n => n.unsupported);
    const group = (title, list, cls) => list.length
      ? `<div class="tve-group ${cls || ''}"><div class="tve-group-title">${title} <span>${list.length}</span></div>${list.map(row).join('')}</div>` : '';
    container.innerHTML = nets.length
      ? group('Needs a sign-in', todo, 'todo') + group('Signed in', done) + group('Not available with your TV provider', na, 'na')
      : 'No TVE networks configured.';
  } catch (e) {
    container.textContent = 'Could not load network status.';
  }
}
document.addEventListener('click', e => {
  document.querySelectorAll('.tve-menu[open]').forEach(m => { if (!m.contains(e.target)) m.open = false; });
});

async function signOutTveNetwork(family, requestorId, label) {
  if (!confirm(`Sign out of ${label}? Its saved sign-in is forgotten. Your TV provider choice stays, and no other network is affected.`)) return;
  try {
    const r = await fetch('/api/settings/tve/signout', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ family, requestor_id: requestorId }),
    });
    const d = await r.json().catch(() => ({}));
    if (!r.ok) { alert(d.error || 'Could not sign out.'); return; }
  } catch (e) {
    alert('Could not sign out.');
    return;
  }
  loadTveNetworkStatus();
}

// method: a network with its own separate login passes 'phone', the only way
// that login signs in; everything else follows the page's choice.
function openMvpdLoginModal(family, requestorId, method) {
  family = family || 'legacy';
  if ((TVE_LINK_ONLY_FAMILIES.has(family) || (method || _tveSigninMethod()) === 'phone') && TVE_LINK_FAMILIES.has(family)) {
    openTveLinkModal(family, requestorId);
    return;
  }
  _tveLinkPanelOff();
  const cfg = MVPD_LOGIN_FAMILIES[family];
  if (!cfg) return;
  if (cfg.needsRequestor && !requestorId) return;
  _mvpdLoginRetryArgs = { family, requestorId, method };
  _mvpdLoginFamily = family;
  _mvpdLoginRequestorId = requestorId || null;
  _mvpdLoginActive = true;
  _mvpdLoginDone = false;
  if (_mvpdLoginPollTimer) { clearTimeout(_mvpdLoginPollTimer); _mvpdLoginPollTimer = null; }
  const modal = document.getElementById('mvpd-login-modal');
  const frame = document.getElementById('mvpd-login-frame');
  const status = document.getElementById('mvpd-login-status');
  frame.removeAttribute('src');
  frame.style.visibility = 'hidden';  // no src yet - avoid showing a broken-image icon
  status.style.color = '';
  document.getElementById('mvpd-login-hint').style.display = 'none';
  status.textContent = 'Starting…';
  _renderMvpdLoginSteps([]);
  _mvpdLoginLastLogLine = null;
  _renderMvpdLoginLog([]);
  modal.classList.add('open');
  _mvpdLoginBeginRequest(cfg, requestorId);
}

// A login attempted too soon after another one just takes longer to respond
// — see the comment above MVPD_LOGIN_FAMILIES — rather than anything here
// pre-emptively waiting.
function _mvpdLoginBeginRequest(cfg, requestorId, attempt = 1) {
  const status = document.getElementById('mvpd-login-status');
  const body = cfg.needsRequestor ? { requestor_id: requestorId } : {};
  fetch(`${cfg.base}/start`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  })
    .then(r => r.json().then(d => ({ ok: r.ok, status: r.status, d })))
    .then(({ ok, status: httpStatus, d }) => {
      // A non-2xx (e.g. 400 "Enable and save the TVE account first.") is a
      // DEFINITIVE failure — the request never got as far as enqueuing a
      // job. fetch() doesn't reject on this, only on network-level errors,
      // so without checking r.ok this looked identical to success from
      // here: it fell through to polling /state for a job that was never
      // created, which then hung forever (or picked up stale data from an
      // unrelated earlier run) with the user never told why (observed live
      // 2026-08-11: re-saved TVE credentials without re-checking "Enabled"
      // first, "Sign in to all" looked permanently stuck with zero
      // explanation on screen).
      if (!ok) {
        _mvpdLoginDone = true;
        status.style.color = 'var(--danger)';
        status.textContent = '✗ ' + ((d && d.error) || `HTTP ${httpStatus}`);
        return;
      }
      // Only one sign-in can run at a time (they used to share one on-disk
      // browser profile; now it's mainly to keep Cox login attempts spaced
      // out). If this click lost that race, the job we'd be polling for was
      // never started — polling anyway just shows a permanently blank
      // "Signing in…" frame that looks hung. Say so instead.
      if (d && d.status === 'already_running') {
        _mvpdLoginDone = true;
        status.style.color = 'var(--danger)';
        status.innerHTML = 'A sign-in is already in progress for another network. '
          + '<a href="#" onclick="forceStopMvpdLogin(); return false;" style="color:inherit;text-decoration:underline">'
          + 'Force-stop it and retry</a> if it looks stuck, or wait for it to finish on its own.';
        return;
      }
      // Closed while the start was in flight: the Cancel's stop went out
      // before this job existed, so stop it now rather than leave it waiting.
      if (!_mvpdLoginActive) {
        fetch(`${cfg.base}/stop`, { method: 'POST' }).catch(() => {});
        return;
      }
      _pollMvpdLoginModal();
    })
    .catch(() => {
      // A dropped/failed /start request (e.g. landing exactly during a
      // gunicorn worker recycle) must NOT fall through to polling — there
      // may be no job to poll for at all, and /state could show a stale
      // leftover result from an unrelated earlier run instead (observed
      // live 2026-08-11, correlated with a worker recycle mid sign-in).
      // Retry /start itself a few times before giving up.
      if (!_mvpdLoginActive) return;
      if (attempt >= 5) {
        _mvpdLoginDone = true;
        status.style.color = 'var(--danger)';
        status.textContent = 'Could not reach the server to start signing in. Try again.';
        return;
      }
      _mvpdLoginPollTimer = setTimeout(() => _mvpdLoginBeginRequest(cfg, requestorId, attempt + 1), 1000);
    });
}

async function forceStopMvpdLogin() {
  const status = document.getElementById('mvpd-login-status');
  status.style.color = '';
  status.textContent = 'Force-stopping the stuck sign-in…';
  // legacy/AMC/Discovery share one job_id+redis namespace, but NBC and FOX
  // each have their own — from here we can't tell which family is actually
  // holding the shared Camoufox profile, only that /start told US we lost
  // the race. Stopping all three is safe: it's a no-op on whichever two
  // aren't running (nothing ever checks their stop-flag), and
  // _force_kill_mvpd_browser() kills the one real browser process regardless
  // of which endpoint triggered it — so whichever family IS active still
  // gets its own stop-flag set correctly, instead of stopping the wrong one
  // and leaving the real blocker to burn through retries (code review, 2026-08-10).
  const stopUrls = [
    '/api/settings/tve/browser-login/stop',
    '/api/settings/tve/nbc/browser-login/stop',
    '/api/settings/tve/fox/browser-login/stop',
  ];
  await Promise.allSettled(stopUrls.map((u) => fetch(u, { method: 'POST' })));
  const retry = _mvpdLoginRetryArgs;
  setTimeout(() => {
    if (retry) openMvpdLoginModal(retry.family, retry.requestorId, retry.method);
  }, 1500);
}

function closeMvpdLoginModal(event) {
  if (event && event.target !== document.getElementById('mvpd-login-modal')) return;
  _closeMvpdLoginModal(true);
}

function _closeMvpdLoginModal(cancel) {
  document.getElementById('mvpd-login-modal').classList.remove('open');
  if (_mvpdLoginPollTimer) { clearTimeout(_mvpdLoginPollTimer); _mvpdLoginPollTimer = null; }
  const wasActive = _mvpdLoginActive;
  _mvpdLoginActive = false;
  if (cancel && !_mvpdLoginDone && wasActive && MVPD_LOGIN_FAMILIES[_mvpdLoginFamily]) {
    fetch(`${MVPD_LOGIN_FAMILIES[_mvpdLoginFamily].base}/stop`, { method: 'POST' }).catch(() => {});
  }
}

// Leaving the page with a sign-in open abandons it the same as Cancel —
// otherwise its job keeps the sign-in worker waiting for up to 30 minutes.
window.addEventListener('pagehide', () => {
  if (_mvpdLoginActive && !_mvpdLoginDone && MVPD_LOGIN_FAMILIES[_mvpdLoginFamily]) {
    navigator.sendBeacon(`${MVPD_LOGIN_FAMILIES[_mvpdLoginFamily].base}/stop`);
  }
});

const MVPD_STEP_LABELS = {
  HISTORY: 'History', AETV: 'A&E', LIFETIME: 'Lifetime', FYI: 'FYI',
  TNT: 'TNT', TBS: 'TBS', TRUTV: 'truTV',
};

function _renderMvpdLoginSteps(steps) {
  const el = document.getElementById('mvpd-login-steps');
  if (!el) return;
  if (!Array.isArray(steps) || !steps.length) { el.innerHTML = ''; return; }
  const styleFor = (state) => {
    if (state === 'done') return { bg: 'var(--success-soft)', fg: '#fff', icon: '✓' };
    if (state === 'failed') return { bg: 'var(--bg-hover)', fg: 'var(--text-muted)', icon: '·' };
    if (state === 'running') return { bg: 'var(--accent)', fg: '#fff', icon: '…' };
    return { bg: 'var(--bg-hover)', fg: 'var(--text-subtle)', icon: '' };  // pending
  };
  el.innerHTML = steps.map(s => {
    const label = MVPD_STEP_LABELS[s.label] || s.label;
    const st = styleFor(s.state);
    const title = s.message ? ` title="${String(s.message).replace(/"/g, '&quot;')}"` : '';
    return `<span${title} style="display:inline-flex;align-items:center;gap:0.3rem;padding:0.15rem 0.55rem;border-radius:999px;font-size:0.74rem;background:${st.bg};color:${st.fg}">${st.icon ? st.icon + ' ' : ''}${label}</span>`;
  }).join('');
}

// Scrolling activity feed — mirrors the underlying run_*_browser_login()'s
// own logger.info/.warning calls (page navigations, JS errors on the target
// site, the multi-minute "polling for server-side completion" stretch after
// the page closes itself) so long silent gaps between status-line changes
// don't read as a hung modal. See app.tve.browser_login.common's
// install_browser_login_activity_log — one shared server-side log, since
// only one sign-in job runs at a time. Backend already caps/trims the list,
// so this just renders whatever it's given.
let _mvpdLoginLastLogLine = null;
function _renderMvpdLoginLog(lines) {
  const el = document.getElementById('mvpd-login-log');
  if (!el) return;
  if (!Array.isArray(lines) || !lines.length) { el.style.display = 'none'; el.textContent = ''; return; }
  el.style.display = 'block';
  el.textContent = lines.join('\n');
  const latest = lines[lines.length - 1];
  if (latest !== _mvpdLoginLastLogLine) {
    _mvpdLoginLastLogLine = latest;
    el.scrollTop = el.scrollHeight;
  }
}

async function _pollMvpdLoginModal() {
  if (!_mvpdLoginActive) return;
  try {
    const r = await fetch(`${MVPD_LOGIN_FAMILIES[_mvpdLoginFamily].base}/state`);
    const d = await r.json();
    if (!_mvpdLoginActive) return;  // modal was closed mid-poll

    // The legacy family's 7 requestors (History/A&E/Lifetime/FYI/TNT/TBS/
    // truTV) all share ONE status key server-side. Right after /start,
    // there's a brief window before the newly-enqueued job has written its
    // own first status update — a poll landing in that window would
    // otherwise see the PREVIOUS requestor's still-fresh terminal status
    // and misattribute it to this one (observed live 2026-08-11: caused a
    // batch run to race far ahead of itself, treating stale successes as
    // its own and skipping several networks as spurious "already running").
    // Keep polling instead of accepting a status for a different requestor.
    // Case-insensitive: the admin-UI key is always uppercase ('TRUTV'), but
    // the server echoes back Adobe's actual wire-protocol casing (genuinely
    // 'truTV' for Warner's truTV specifically — see resolve_requestor_
    // target's docstring) — an exact-string compare here made this check
    // permanently reject truTV's own correct status, hanging forever
    // exactly one requestor (observed live 2026-08-11).
    if (
      _mvpdLoginRequestorId && d.requestor_id &&
      d.requestor_id.toUpperCase() !== _mvpdLoginRequestorId.toUpperCase()
    ) {
      _mvpdLoginPollTimer = setTimeout(_pollMvpdLoginModal, 400);
      return;
    }

    const status = document.getElementById('mvpd-login-status');
    const frame = document.getElementById('mvpd-login-frame');
    const hintEl = document.getElementById('mvpd-login-hint');
    if (d.screenshot) {
      frame.src = `data:image/jpeg;base64,${d.screenshot}`;
      frame.style.visibility = 'visible';
    }
    _renderMvpdLoginSteps(d.steps);
    _renderMvpdLoginLog(d.activity_log);

    // Server only sets this once a silent/automated wait has run long enough
    // that it genuinely can't tell "still working in the background" from
    // "actually needs a click" — landing on a generic sign-in gate page is
    // usually harmless, so this is a hedge, not an alarm. Terminal states
    // clear it immediately rather than waiting on its own short TTL.
    if (d.hint && d.state !== 'success' && d.state !== 'error' && d.state !== 'stopped') {
      hintEl.textContent = '⚠ ' + d.hint;
      hintEl.style.display = 'block';
    } else {
      hintEl.style.display = 'none';
    }

    if (d.state === 'success') {
      _mvpdLoginDone = true;
      status.style.color = 'var(--success-soft)';
      status.textContent = '✓ ' + (d.message || 'Signed in.');
      // Full reload rather than just loadTveNetworkStatus() — a successful
      // sign-in can also change tve-last-status (the Test button's
      // Jinja-rendered "last checked" line) and account.last_auth_*, which
      // nothing else on this page re-fetches after the initial page load.
      setTimeout(() => { window.location.reload(); }, 1800);
      return;
    }
    if (d.state === 'error' || d.state === 'stopped') {
      _mvpdLoginDone = true;
      status.style.color = d.state === 'error' ? 'var(--danger)' : '';
      const prefix = d.state === 'error' ? '✗ ' : '';
      status.textContent = prefix + (d.message || 'Sign-in stopped.');
      // The modal is left open below (user closes manually) so they can
      // read the result, but the screenshot frame was never cleared here —
      // it just froze on whatever page happened to be showing the instant
      // the run ended (e.g. a network's own "Sign In" gate page), which
      // reads as a live, stuck browser session even though the status text
      // right above it already shows the real, final, already-complete
      // result (reported live 2026-08-17). Clear it so a finished run
      // doesn't look like an active one.
      frame.removeAttribute('src');
      frame.style.visibility = 'hidden';
      loadTveNetworkStatus();  // even a cancelled/failed run may have paired some networks first
      return;  // leave the modal open showing the message; user closes manually
    }
    status.style.color = '';
    status.textContent = d.message || 'Signing in…';
  } catch (e) {
    // transient — keep polling
  }
  _mvpdLoginPollTimer = setTimeout(_pollMvpdLoginModal, 400);
}

// "Sign in to all" — re-implemented 2026-08-11 after the old browser-based
// cascade (app.worker._pair_sibling_requestors, one shared Camoufox tab
// swept across every network) was disabled for good: it doesn't apply
// anymore. Every network's Cox login is now an independent scripted
// request/poll (see openMvpdLoginModal), so this is just a client-side loop
// over the same /start+/state endpoints the individual "Sign in" buttons
// use, reusing the same cooldown between each one to avoid Cox/Okta rate-
// limiting. No server-side batch endpoint — nothing here needs a shared
// browser or shared job to coordinate.
async function signInToAllTve() {
  if (_mvpdLoginActive) return;  // a sign-in (single or batch) is already open
  if (_tveSigninMethod() === 'phone') return signInToAllTveByLink();
  _tveLinkPanelOff();
  const modal = document.getElementById('mvpd-login-modal');
  const frame = document.getElementById('mvpd-login-frame');
  const status = document.getElementById('mvpd-login-status');
  const hintEl = document.getElementById('mvpd-login-hint');
  frame.removeAttribute('src');
  frame.style.visibility = 'hidden';
  status.style.color = '';
  hintEl.style.display = 'none';
  _mvpdLoginRetryArgs = null;  // "retry" doesn't cleanly apply to a whole batch
  _mvpdLoginActive = true;
  _mvpdLoginDone = false;
  if (_mvpdLoginPollTimer) { clearTimeout(_mvpdLoginPollTimer); _mvpdLoginPollTimer = null; }
  _renderMvpdLoginSteps([]);
  _mvpdLoginLastLogLine = null;
  _renderMvpdLoginLog([]);
  modal.classList.add('open');
  status.textContent = 'Loading network list…';

  let networks;
  try {
    const r = await fetch('/api/settings/tve/status');
    const d = await r.json();
    // Networks that can't work with the selected TV provider (see
    // UNSUPPORTED_NETWORK_PROVIDERS in app/tve/providers.py) are skipped.
    // ...and so are networks with their own separate login: a different
    // account, signed in from its own row.
    networks = (d.networks || []).filter(n => !n.unsupported && !n.separate_provider && n.family && MVPD_LOGIN_FAMILIES[n.family]);
  } catch (e) {
    _mvpdLoginDone = true;
    status.style.color = 'var(--danger)';
    status.textContent = 'Could not load the TVE network list.';
    return;
  }
  if (!_mvpdLoginActive) return;  // modal closed while loading the list
  if (!networks.length) {
    _mvpdLoginDone = true;
    status.textContent = 'No TVE networks configured.';
    return;
  }

  const steps = networks.map(n => ({ label: n.requestor_id || n.label, state: 'pending' }));
  _renderMvpdLoginSteps(steps);

  for (let i = 0; i < networks.length; i++) {
    if (!_mvpdLoginActive) return;  // modal closed / force-stopped mid-batch
    const n = networks[i];
    _mvpdLoginFamily = n.family;  // so a mid-batch cancel/force-stop hits the right endpoint
    steps[i].state = 'running';
    _renderMvpdLoginSteps(steps);
    const result = TVE_LINK_ONLY_FAMILIES.has(n.family)
      ? await _tveLinkRunOne(n.family, null, status, null)
      : await _mvpdLoginRunOneForBatch(MVPD_LOGIN_FAMILIES[n.family], n.requestor_id, n.label, status, hintEl);
    if (!_mvpdLoginActive) return;
    steps[i].state = result.ok ? 'done' : 'failed';
    steps[i].message = result.message;
    _renderMvpdLoginSteps(steps);
  }

  _mvpdLoginDone = true;
  const okCount = steps.filter(s => s.state === 'done').length;
  status.style.color = okCount === steps.length ? 'var(--success-soft)' : '';
  status.textContent = `✓ Signed in to ${okCount}/${steps.length} networks.`;
  loadTveNetworkStatus();
  setTimeout(() => { window.location.reload(); }, 2200);
}

// Runs one network's sign-in (/start, poll /state to a terminal state) as
// part of signInToAllTve()'s loop. Resolves rather than rejects on failure —
// one network being not-entitled/erroring shouldn't abort the rest of the
// batch.
function _mvpdLoginRunOneForBatch(cfg, requestorId, label, status, hintEl) {
  return new Promise((resolve) => {
    let startAttempts = 0;
    // ~90s of retrying a stuck lock before giving up on this network. AMCN
    // (which shares this same lock, see MVPD_LOGIN_FAMILIES/app/routes/
    // tasks.py's _mvpd_tve_profile_busy) runs 4 channel logins, so its own
    // worst case is already ~30s+ — a 30-attempt/1s budget left the next step in line (Discovery)
    // one slow login from spuriously failing with "another sign-in
    // stayed busy too long" purely from sequencing, nothing actually wrong
    // (observed live 2026-08-14: Discovery retried the full 30s while AMCN
    // was still legitimately running). 2s between attempts instead of 1s
    // also halves how many "already running" log lines a normal wait like
    // this produces.
    const MAX_START_ATTEMPTS = 45;
    const START_RETRY_MS = 2000;

    const tryStart = () => {
      if (!_mvpdLoginActive) { resolve({ ok: false, message: 'cancelled' }); return; }
      status.textContent = `Signing in to ${label}…`;
      const body = cfg.needsRequestor ? { requestor_id: requestorId } : {};
      fetch(`${cfg.base}/start`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      })
        .then(r => r.json().then(d => ({ ok: r.ok, status: r.status, d })))
        .then(({ ok, status: httpStatus, d }) => {
          // A non-2xx (e.g. 400 "Enable and save the TVE account first.")
          // is a DEFINITIVE failure — no job was ever enqueued. fetch()
          // doesn't reject on this, only on network-level errors, so
          // without checking r.ok this looked identical to success and
          // fell through to polling /state for a job that didn't exist,
          // hanging this step forever with the user never told why
          // (observed live 2026-08-11: same underlying gap as
          // openMvpdLoginModal's version of this check).
          if (!ok) {
            resolve({ ok: false, message: (d && d.error) || `HTTP ${httpStatus}` });
            return;
          }
          if (d && d.status === 'already_running') {
            // This loop is sequential and awaits each step to a terminal
            // state before starting the next, so this shouldn't normally
            // happen — but if something else IS holding the shared job
            // lock (another tab, a leftover request), retrying instead of
            // giving up immediately means this network still gets signed
            // in once that clears, rather than being wrongly marked failed
            // for a transient scheduling collision that has nothing to do
            // with its own credentials (observed live 2026-08-11).
            startAttempts += 1;
            if (startAttempts >= MAX_START_ATTEMPTS) {
              resolve({ ok: false, message: 'another sign-in stayed busy too long' });
              return;
            }
            status.textContent = `Waiting for another sign-in to finish before starting ${label}…`;
            _mvpdLoginPollTimer = setTimeout(tryStart, START_RETRY_MS);
            return;
          }
          poll();
        })
        .catch(() => {
          // A dropped/failed /start request (e.g. landing exactly during a
          // gunicorn worker recycle) must NOT fall through to polling —
          // there may be no job to poll for at all, and /state could show a
          // stale leftover result from an unrelated earlier run instead
          // (observed live 2026-08-11, correlated with a worker recycle
          // mid-batch). Retry /start itself, sharing the same attempt
          // budget as the already_running case above.
          startAttempts += 1;
          if (startAttempts >= MAX_START_ATTEMPTS) {
            resolve({ ok: false, message: 'could not reach the server to start sign-in' });
            return;
          }
          _mvpdLoginPollTimer = setTimeout(tryStart, START_RETRY_MS);
        });
    };

    const poll = () => {
      if (!_mvpdLoginActive) { resolve({ ok: false, message: 'cancelled' }); return; }
      fetch(`${cfg.base}/state`)
        .then(r => r.json())
        .then((d) => {
          if (!_mvpdLoginActive) { resolve({ ok: false, message: 'cancelled' }); return; }
          // Same requestor-mismatch guard as _pollMvpdLoginModal — the
          // legacy family's 7 requestors share one status key, so a poll
          // right after /start can still see the PREVIOUS requestor's
          // terminal status before this job has written its own first
          // update. Without this check the batch loop raced ahead of
          // itself, treating a stale success as this network's own and
          // moving on to the next one while this one was still actually
          // running (observed live 2026-08-11 — the real cause of several
          // networks in a row coming back spurious "already running").
          // Case-insensitive — see _pollMvpdLoginModal's version of this
          // same check for why (truTV's wire-protocol casing genuinely
          // differs from its uppercase admin-UI key; an exact-string
          // compare here hung the batch forever exactly at truTV, observed
          // live 2026-08-11).
          if (
            cfg.needsRequestor && d.requestor_id &&
            d.requestor_id.toUpperCase() !== requestorId.toUpperCase()
          ) {
            _mvpdLoginPollTimer = setTimeout(poll, 400);
            return;
          }
          // Unlike _pollMvpdLoginModal (the single-network "Sign in" button),
          // this batch loop never wired the screenshot into the modal frame —
          // it only ever updated status text. Harmless for Cox (fully
          // scripted, nothing to look at), but for any MSO that needs a real
          // human click (YouTubeTV's Google account-chooser, a captcha, etc.)
          // the modal just sat there with an empty/hidden frame the whole
          // batch, indistinguishable from a hang (reported live 2026-08-17
          // during a YouTubeTV "Sign in to all" run). Mirror
          // _pollMvpdLoginModal's frame update here too.
          const frame = document.getElementById('mvpd-login-frame');
          if (d.screenshot && frame) {
            frame.src = `data:image/jpeg;base64,${d.screenshot}`;
            frame.style.visibility = 'visible';
          }
          if (d.hint) {
            hintEl.textContent = '⚠ ' + d.hint;
            hintEl.style.display = 'block';
          } else {
            hintEl.style.display = 'none';
          }
          _renderMvpdLoginLog(d.activity_log);
          if (d.state === 'success') { resolve({ ok: true, message: d.message || 'Signed in.' }); return; }
          if (d.state === 'error' || d.state === 'stopped') { resolve({ ok: false, message: d.message || d.state }); return; }
          status.textContent = d.message || `Signing in to ${label}…`;
          _mvpdLoginPollTimer = setTimeout(poll, 400);
        })
        .catch(() => { _mvpdLoginPollTimer = setTimeout(poll, 400); });
    };

    tryStart();
  });
}

function _mvpdLoginFrameScale(frame) {
  const rect = frame.getBoundingClientRect();
  return {
    x: (frame.naturalWidth || rect.width) / rect.width,
    y: (frame.naturalHeight || rect.height) / rect.height,
    rect,
  };
}

function _mvpdLoginSendInput(payload) {
  if (!_mvpdLoginActive) return;
  fetch(`${MVPD_LOGIN_FAMILIES[_mvpdLoginFamily].base}/input`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  }).catch(() => {});
}

let _mvpdLoginDragging = false;

function mvpdLoginFrameMousedown(event) {
  if (!_mvpdLoginActive) return;
  const frame = event.currentTarget;
  frame.focus();
  _mvpdLoginDragging = true;
  const { x: sx, y: sy, rect } = _mvpdLoginFrameScale(frame);
  _mvpdLoginSendInput({ type: 'mousedown', x: (event.clientX - rect.left) * sx, y: (event.clientY - rect.top) * sy });
}

document.addEventListener('mouseup', function (event) {
  if (!_mvpdLoginDragging) return;
  _mvpdLoginDragging = false;
  const frame = document.getElementById('mvpd-login-frame');
  if (!frame) return;
  const { x: sx, y: sy, rect } = _mvpdLoginFrameScale(frame);
  _mvpdLoginSendInput({ type: 'mouseup', x: (event.clientX - rect.left) * sx, y: (event.clientY - rect.top) * sy });
});

let _mvpdLoginLastMoveSent = 0;

function mvpdLoginFrameMousemove(event) {
  if (!_mvpdLoginActive) return;
  const now = performance.now();
  if (now - _mvpdLoginLastMoveSent < 60) return;  // throttle to ~16/s
  _mvpdLoginLastMoveSent = now;
  const frame = event.currentTarget;
  const { x: sx, y: sy, rect } = _mvpdLoginFrameScale(frame);
  const x = (event.clientX - rect.left) * sx;
  const y = (event.clientY - rect.top) * sy;
  _mvpdLoginSendInput({ type: 'mousemove', x, y });
}

function mvpdLoginFrameKeydown(event) {
  if (!_mvpdLoginActive) return;
  event.preventDefault();
  _mvpdLoginSendInput({ type: 'key', key: event.key });
}

let _lastPrismcastDiagnostics = '';
let _prismcastTestRun = 0;
let _prismcastTestSources = false;

function formatPrismcastDiagnostics(data) {
  const d = data.diagnostics || {};
  const settings = d.settings || {};
  const topology = d.topology || {};
  const resources = d.resources || {};
  const browserContext = d.browser_context || {};
  const health = d.health || {};
  const attempts = d.attempts || [];
  const candidates = d.candidates || [];
  const healthSnapshots = d.health_snapshots || [];
  const portProbes = d.port_probes || [];
  const streamText = h => h && h.streams ? `${h.streams.active}/${h.streams.limit}` : '(unknown)';
  const snapshotLine = snap => {
    const body = snap.body || {};
    return `  ${snap.phase || '(unknown)'}: HTTP ${snap.status_code == null ? '(none)' : snap.status_code}, ${snap.latency_ms == null ? '?' : snap.latency_ms}ms, status ${body.status || '(unknown)'}, streams ${streamText(body)}${snap.error ? `, error ${snap.error}` : ''}`;
  };
  const lines = [
    'PrismCast setup diagnostics',
    `FastChannels: ${d.fastchannels_version || '(unknown)'}`,
    `Tested: ${d.tested_at || '(unknown)'}`,
    `Test run: ${d.test || '(unknown)'}`,
    `Overall: ${data.overall_label || (data.overall || 'unknown').toUpperCase()}`,
    '',
    'Settings:',
    `  Public Base URL: ${settings.public_base_url || '(blank)'}`,
    `  PrismCast Server URL: ${settings.prismcast_url || '(blank)'}`,
    `  Watch-page URL base: ${settings.watch_page_url_base || '(blank)'}`,
    `  Channels DVR URL: ${settings.channels_dvr_url || '(blank)'}`,
    `  Bridge mode enabled: ${settings.bridge_enabled}`,
    `  PrismCast enabled: ${settings.prismcast_enabled}`,
    `  PrismCast max height: ${settings.prismcast_max_height || 0}`,
    `  Diagnostic runtime OS: ${settings.diagnostic_runtime_os || '(unknown)'}`,
    `  Browser origin: ${browserContext.origin || '(unknown)'}`,
    `  Browser isSecureContext: ${browserContext.is_secure_context == null ? '(not reported)' : browserContext.is_secure_context}`,
    '',
    'Runtime / network topology:',
    '  FastChannels runtime: ' + (topology.fastchannels_runtime || '(unknown)'),
    '  FastChannels OS: ' + (topology.fastchannels_os || '(unknown)'),
    '  FastChannels hostname: ' + (topology.fastchannels_hostname || '(unknown)'),
    '  PrismCast runtime: ' + (topology.prismcast_runtime || '(unknown)'),
    '  PrismCast host: ' + (topology.prismcast_host || '(unknown)'),
    '  PrismCast network mode: ' + (topology.prismcast_network_mode || '(unknown)'),
    '  Watch-page host: ' + (topology.watch_page_host || '(unknown)'),
    '  Watch-page loopback: ' + (topology.watch_page_loopback == null ? '(unknown)' : topology.watch_page_loopback),
    '  Public base host: ' + (topology.public_base_host || '(unknown)'),
    '  Public/watch host match: ' + (topology.public_watch_host_match == null ? '(unknown)' : topology.public_watch_host_match),
    '  Docker socket visible: ' + (topology.docker_socket_available == null ? '(unknown)' : topology.docker_socket_available),
    '  Network-mode source: ' + (topology.network_mode_source || '(unknown)'),
    '  Network-mode note: ' + (topology.network_mode_note || '(none)'),
    '  Timing note: ' + (d.timing_note || '(none)'),
    '',
    'FastChannels resource snapshot:',
    '  Load average: ' + (resources.load_average ? resources.load_average.join(', ') : '(unknown)'),
    '  Memory: ' + (resources.memory_mb && resources.memory_mb.MemAvailable != null ? resources.memory_mb.MemAvailable + ' MB available / ' + (resources.memory_mb.MemTotal || '?') + ' MB total' : '(unknown)'),
    '  Process max RSS: ' + (resources.max_rss_mb == null ? '(unknown)' : resources.max_rss_mb + ' MB'),
    '  Cgroup memory: ' + (resources.cgroup_memory_mb && resources.cgroup_memory_mb.current != null ? resources.cgroup_memory_mb.current + ' MB / ' + resources.cgroup_memory_mb.limit + ' MB' : '(not limited or unavailable)'),
    '  PrismCast streams at end: ' + (resources.prismcast_streams ? resources.prismcast_streams.active + '/' + resources.prismcast_streams.limit : '(unknown)'),
    '',
    'PrismCast health:',
    `  Status: ${health.status || '(unknown)'}`,
    `  Version: ${health.version || '(unknown)'}`,
    `  Latest release: ${d.upgrade?.latestVersion || '(unknown)'}`,
    `  Install method: ${d.upgrade?.method || '(unknown)'}`,
    `  Chrome: ${health.chrome || '(unknown)'}`,
    `  Capture mode: ${health.captureMode || '(unknown)'}`,
    `  FFmpeg available: ${health.ffmpegAvailable}`,
    `  Initial streams: ${streamText(health)}`,
    '',
  ];
  lines.push('PrismCast port probes:');
  if (!portProbes.length) {
    lines.push('  (none)');
  } else {
    portProbes.forEach(p => {
      lines.push(`  ${p.label}: ${p.host || '?'}:${p.port} ${p.open ? 'open' : 'closed'} (${p.latency_ms == null ? '?' : p.latency_ms}ms)${p.error ? `, ${p.error}` : ''}`);
    });
  }
  lines.push('', 'PrismCast health snapshots:');
  if (!healthSnapshots.length) {
    lines.push('  (none)');
  } else {
    healthSnapshots.forEach(snap => lines.push(snapshotLine(snap)));
  }
  if (d.test === 'Test my sources') {
    lines.push('', 'DRM candidates:');
    if (!candidates.length) {
      lines.push('  (none)');
    } else {
      candidates.forEach(c => {
        lines.push(`  ${c.source}: ${c.selected_channel_name ? `selected ${c.selected_channel_name} (#${c.selected_channel_id})` : 'no selected channel'}; active/enabled ${c.total_active_enabled}; bridge candidates ${c.candidate_count}`);
        lines.push(`    Auth: ${c.auth_detail || '(unknown)'}`);
        if (c.test_skipped_reason) lines.push(`    Test: ${c.test_skipped_reason}`);
        if (c.reason) lines.push(`    Readiness: ${c.reason}`);
        if (c.fix) lines.push(`    Fix: ${c.fix}`);
      });
    }
  }
  lines.push('', 'Checks:');
  (data.checks || []).forEach(c => {
    lines.push(`  [${c.status || '?'}] ${c.name || ''}: ${c.detail || ''}`);
    if (c.fix) {
      const label = c.status === 'info' ? 'Note' : 'Fix';
      lines.push(`      ${label}: ${c.fix}`);
    }
  });
  const proxyFailures = d.proxy_failures || [];
  lines.push('', 'Proxy failures during diagnostic:');
  if (!proxyFailures.length) {
    lines.push('  (none)');
  } else {
    proxyFailures.forEach(e => {
      const when = e.timestamp ? new Date(Number(e.timestamp) * 1000).toISOString() : '(unknown time)';
      lines.push('  ' + when + ' ' + (e.label || 'upstream')
        + ' | request_id=' + (e.request_id || '-')
        + ' | upstream_status=' + (e.upstream_status == null ? '?' : e.upstream_status)
        + ' | bytes=' + (e.bytes || 0)
        + ' | ' + (e.error || 'stream failure'));
    });
  }
  lines.push('', 'Capture attempts:');
  if (!attempts.length) {
    lines.push('  (none)');
  } else {
    attempts.forEach((a, i) => {
      lines.push(`  Attempt ${i + 1}: ${a.channel_name || '(unknown)'} (${a.source || '?'}/${a.source_channel_id || a.channel_id || '?'})`);
      lines.push(`    Diagnostic ID: ${a.request_id || '(none)'}`);
      if (a.detail) lines.push(`    Result: ${a.detail}`);
      lines.push(`    Watch URL: ${a.watch_url || '(blank)'}`);
      lines.push(`    PrismCast /play URL: ${a.prismcast_play_url || '(blank)'}`);
      lines.push(`    /play status: ${a.play_status == null ? '(none)' : a.play_status}`);
      if (a.failure_class) lines.push(`    Failure classification: ${a.failure_class}`);
      if (a.prismcast_play_elapsed_seconds != null) lines.push(`    PrismCast /play elapsed: ${a.prismcast_play_elapsed_seconds}s`);
      if (a.hls_probe_elapsed_seconds != null) lines.push(`    HLS probe elapsed: ${a.hls_probe_elapsed_seconds}s`);
      if (a.play_body) lines.push(`    /play body: ${a.play_body}`);
      if (a.prismcast_log?.length) {
        lines.push('    PrismCast log:');
        a.prismcast_log.forEach(l => lines.push(`      ${l}`));
      }
      if (a.redirect_url) lines.push(`    HLS redirect: ${a.redirect_url}`);
      if (a.health_before_play) lines.push(`    Health before /play: ${snapshotLine(a.health_before_play).trim()}`);
      if (a.health_after_play) lines.push(`    Health after /play: ${snapshotLine(a.health_after_play).trim()}`);
      if (a.health_after_hls) lines.push(`    Health after HLS: ${snapshotLine(a.health_after_hls).trim()}`);
      lines.push(`    HLS statuses: ${(a.hls_statuses || []).join(', ') || '(none)'}`);
      lines.push(`    Segments: ${a.segments || 0}`);
      if (a.test_page) lines.push(`    Test page: ${Object.keys(a.test_page).length ? JSON.stringify(a.test_page) : '(never reported)'}`);
      if (a.watch_debug?.player_error_extra) lines.push(`    Player error: ${JSON.stringify(a.watch_debug.player_error_extra)}`);
      if (a.failure_class !== 'capture_success' && a.watch_debug?.event_log?.length) {
        lines.push('    Last player events:');
        a.watch_debug.event_log.slice(-8).forEach(e => lines.push(`      ${e.age_ms ?? '?'}ms ${e.event} ${JSON.stringify(e.extra || {})}`));
      }
      if (a.watch_debug?.last_event) {
        const wd = a.watch_debug || {};
        const state = wd.last_state || {};
        lines.push(`    Watch debug: event ${wd.last_event || '(none)'}, max ready ${wd.max_ready_state == null ? '(unknown)' : wd.max_ready_state}, max decoded ${wd.max_decoded == null ? '(unknown)' : wd.max_decoded}, playback ${wd.browser_playback ? 'true' : 'false'}`);
        if (state.video_size || state.buffered_ahead != null) lines.push(`    Watch state: video ${state.video_size || '(unknown)'}, buffered ahead ${state.buffered_ahead == null ? '(unknown)' : state.buffered_ahead}`);
      }
      lines.push(`    Elapsed seconds: ${a.elapsed_seconds == null ? '(unknown)' : a.elapsed_seconds}`);
    });
  }
  return lines.join('\n');
}

// Copy a multi-line report. navigator.clipboard only exists on https/localhost, and
// window.prompt is a one-line box that loses the line breaks, so it's the last resort.
async function copyReport(text, promptTitle) {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch (_) { /* plain http, or permission refused */ }
  const box = document.createElement('textarea');
  box.value = text;
  box.setAttribute('readonly', '');
  box.style.cssText = 'position:fixed;top:0;left:0;opacity:0';
  document.body.appendChild(box);
  box.select();
  let ok = false;
  try { ok = document.execCommand('copy'); } catch (_) { /* not supported */ }
  box.remove();
  if (!ok) window.prompt(promptTitle, text);
  return ok;
}

async function copyPrismcastDiagnostics() {
  if (!_lastPrismcastDiagnostics) return;
  const btn = document.getElementById('prismcast-copy-diagnostics');
  if (await copyReport(_lastPrismcastDiagnostics, 'Copy diagnostics') && btn) {
    const old = btn.textContent;
    btn.textContent = 'Copied';
    setTimeout(() => { btn.textContent = old; }, 1200);
  }
}

// Two built-in test videos by default; sources=true plays one channel from each
// DRM source instead.
async function testPrismcast(sources = false) {
  _prismcastTestSources = sources;
  const modal = document.getElementById('prismcast-test-modal');
  const body  = document.getElementById('prismcast-test-body');
  const rerun = document.getElementById('prismcast-test-rerun');
  const copyBtn = document.getElementById('prismcast-copy-diagnostics');
  const esc = s => String(s == null ? '' : s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
  const escAttr = s => esc(s).replace(/'/g, '&#39;');
  modal.classList.add('open');
  rerun.disabled = true;
  if (copyBtn) copyBtn.disabled = true;
  _lastPrismcastDiagnostics = '';
  const run = ++_prismcastTestRun;
  // Closing the window or starting another run stops this one between requests.
  const stopped = () => run !== _prismcastTestRun || !modal.classList.contains('open');
  body.innerHTML = '<div class="prismcast-loading" role="status" aria-live="polite">'
    + '<div class="prismcast-loading-copy"><span class="prismcast-loading-spinner" aria-hidden="true"></span>'
    + '<div><div class="prismcast-loading-title">Running checks</div>'
    + '<div class="prismcast-loading-step" id="prismcast-loading-step">Checking PrismCast health</div></div></div>'
    + '<div class="prismcast-loading-bar" aria-hidden="true"><span></span></div></div>'
    + '<div id="prismcast-progress" style="font-size:0.86rem"></div>';
  const post = async (path, payload) => {
    const r = await fetch('/api/settings/prismcast/test' + path, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(payload),
    });
    const json = await r.json().catch(() => null);
    if (!r.ok || !json) throw new Error(json?.error || `HTTP ${r.status}`);
    return json;
  };
  try {
    const data = await post('', { sources, browser_origin: window.location.origin, browser_secure_context: window.isSecureContext });
    if (stopped()) return;
    const d0 = data.diagnostics;
    const channels = sources
      ? (data.test_channels || []).map(c => ({ payload: { channel_id: c.id }, source: c.source, id: c.id, name: c.name }))
      : (data.builtin_checks || []).map(c => ({ payload: { check: c.check }, source: c.check, name: c.name }));
    const results = [];
    for (let i = 0; i < channels.length; i++) {
      const ch = channels[i];
      document.getElementById('prismcast-loading-step').textContent =
        `Capturing ${sources ? ch.source + ': ' : ''}${ch.name} (${i + 1} of ${channels.length})`;
      let result;
      try {
        result = await post('/capture', ch.payload);
      } catch (e) {
        result = {
          ok: false,
          status: 'fail',
          name: ch.name,
          detail: `"${ch.name}": the test request failed (${e.message}).`,
          attempt: { source: ch.source, channel_id: ch.id, channel_name: ch.name, failure_class: 'test_request_failed' },
        };
      }
      if (stopped()) return;
      result.attempt.detail = result.detail;
      results.push(result);
      d0.attempts.push(result.attempt);
      d0.health_snapshots.push(...(result.health_snapshots || []));
      d0.proxy_failures.push(...(result.proxy_failures || []));
      document.getElementById('prismcast-progress').insertAdjacentHTML('beforeend',
        `<div style="padding:0.3rem 0;color:${result.ok ? 'var(--success-soft)' : 'var(--danger)'}">`
        + `${result.ok ? '✓' : '✗'} ${esc(sources ? ch.source : ch.name)} <span style="color:var(--text-muted)">${esc(result.ok ? (sources ? ch.name : '') : result.detail)}</span></div>`);
    }
    const lastStreams = d0.health_snapshots[d0.health_snapshots.length - 1]?.body?.streams;
    if (lastStreams) d0.resources.prismcast_streams = { active: lastStreams.active, limit: lastStreams.limit };
    Object.assign(data, await post('/summary', {
      checks: data.checks, health_ok: data.health_ok, builtin: !sources, results, proxy_failures: d0.proxy_failures,
    }));
    if (stopped()) return;
    _lastPrismcastDiagnostics = formatPrismcastDiagnostics(data);
    if (copyBtn) copyBtn.disabled = false;
    const icon  = { ok:'✓', warn:'⚠', fail:'✗', skip:'–', info:'ℹ' };
    const color = { ok:'var(--success-soft)', warn:'var(--warning-soft)', fail:'var(--danger)', skip:'var(--text-muted)', info:'var(--accent-soft)' };
    const overall = (data.overall || 'ok');
    const d = data.diagnostics || {};
    const topology = d.topology || {};
    const resources = d.resources || {};
    const attempts = d.attempts || [];
    const candidates = d.candidates || [];
    const browserContext = d.browser_context || {};
    const portProbes = d.port_probes || [];
    const health = d.health || {};
    const attemptBySource = {};
    attempts.forEach(a => { if (a.source) attemptBySource[a.source] = a; });
    const sourceCandidates = candidates.filter(c => c.source_enabled);
    const disabledSources = candidates.filter(c => !c.source_enabled).map(c => c.source);
    // The built-in videos get their own rows, passes included.
    const builtinResults = sources ? [] : results;
    const builtinNames = builtinResults.map(r => r.name);
    const actionChecks = (data.checks || []).filter(c => (c.status === 'warn' || c.status === 'fail') && !String(c.name || '').includes('candidate readiness') && !builtinNames.includes(c.name));
    const secureContext = browserContext.is_secure_context === true;
    const summaryItem = (label, value, tone='var(--text-subtle)') =>
      `<div style="min-width:0"><div style="font-size:0.72rem;color:var(--text-muted);text-transform:uppercase">${esc(label)}</div><div style="margin-top:0.18rem;color:${tone};font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">${esc(value)}</div></div>`;

    let html = `<div style="display:flex;align-items:center;justify-content:space-between;gap:0.75rem;margin-bottom:0.8rem">`
      + `<div><div style="font-size:1.05rem;font-weight:700;color:${color[overall]||'var(--text)'}">${esc(data.overall_label || overall.toUpperCase())}</div>`
      + `<div style="color:var(--text-muted);font-size:0.82rem;margin-top:0.18rem">${sources ? 'Your DRM sources' : 'PrismCast setup'}</div></div>`
      + `<div style="font-size:1.7rem;color:${color[overall]||'var(--text)'}" aria-hidden="true">${icon[overall]||'?'}</div></div>`;

    html += `<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(125px,1fr));gap:0.65rem;padding:0.7rem 0;border-top:1px solid var(--border);border-bottom:1px solid var(--border);margin-bottom:0.8rem">`
      + summaryItem('PrismCast', (health.status === 'healthy' ? 'Healthy' : (health.status || 'Unknown')) + (health.version ? ` · ${health.version}` : ''), health.status === 'healthy' ? 'var(--success-soft)' : health.status === 'degraded' ? 'var(--warning-soft)' : 'var(--danger)')
      + summaryItem('This browser', secureContext ? 'Secure page' : 'Plain HTTP')
      + summaryItem('Chrome', health.chrome || 'Unknown')
      + summaryItem('Capture slots', health.streams ? `${health.streams.active}/${health.streams.limit}` : 'Unknown')
      + `</div>`;

    if (actionChecks.length) {
      html += `<div style="margin-bottom:0.8rem">`;
      actionChecks.forEach(c => {
        html += `<div style="padding:0.6rem 0;border-bottom:1px solid var(--border)">`
          + `<div style="color:${color[c.status]||''};font-weight:600">${icon[c.status]||'?'} ${esc(c.name)}</div>`
          + `<div style="color:var(--text-subtle);font-size:0.86rem;margin-top:0.2rem">${esc(c.detail)}</div>`
          + (c.fix ? `<div style="color:var(--warning-soft);font-size:0.82rem;margin-top:0.25rem">Fix: ${esc(c.fix)}</div>` : '')
          + `</div>`;
      });
      html += `</div>`;
    }

    if (builtinResults.length) {
      html += `<div style="font-size:0.8rem;color:var(--text-muted);text-transform:uppercase;margin-bottom:0.35rem">Test videos</div>`;
      builtinResults.forEach(r => {
        const status = r.status || (r.ok ? 'ok' : 'fail');
        html += `<div style="display:flex;align-items:flex-start;gap:0.55rem;padding:0.62rem 0;border-bottom:1px solid var(--border)">`
          + `<div style="color:${color[status]};font-size:1rem;line-height:1.2">${icon[status]}</div>`
          + `<div style="min-width:0;flex:1"><strong>${esc(r.name)}</strong>`
          + `<div style="color:var(--text-subtle);font-size:0.84rem;margin-top:0.2rem">${esc(r.detail)}</div>`
          + (r.fix ? `<div style="color:var(--warning-soft);font-size:0.82rem;margin-top:0.25rem">Fix: ${esc(r.fix)}</div>` : '')
          + `</div></div>`;
      });
    }

    if (sourceCandidates.length) {
      html += `<div style="font-size:0.8rem;color:var(--text-muted);text-transform:uppercase;margin-bottom:0.35rem">Source results</div>`;
      sourceCandidates.forEach(c => {
        const attempt = attemptBySource[c.source];
        const passed = attempt && (attempt.segments || 0) >= 2;
        const skipped = Boolean(c.test_skipped_reason);
        const notTested = !c.selected_channel_name;
        const state = passed ? 'Passed' : (skipped ? 'Skipped' : (notTested ? 'Not tested' : 'Failed'));
        const stateColor = passed ? 'var(--success-soft)' : (skipped || notTested ? 'var(--warning-soft)' : 'var(--danger)');
        const detail = passed ? `${attempt.segments}+ segments · ${attempt.elapsed_seconds || '?'}s` : (c.test_skipped_reason || attempt?.detail || c.reason);
        html += `<div style="display:flex;align-items:flex-start;gap:0.55rem;padding:0.62rem 0;border-bottom:1px solid var(--border)">`
          + `<div style="color:${stateColor};font-size:1rem;line-height:1.2">${passed ? '✓' : (skipped || notTested ? '⚠' : '✗')}</div>`
          + `<div style="min-width:0;flex:1"><div style="display:flex;justify-content:space-between;gap:0.5rem;flex-wrap:wrap"><strong>${esc(c.source)}</strong><span style="color:${stateColor};font-size:0.82rem;font-weight:600">${state}</span></div>`
          + `<div style="color:var(--text-subtle);font-size:0.84rem;margin-top:0.2rem">${esc(c.selected_channel_name ? c.selected_channel_name : detail)}</div>`
          + `<div style="color:var(--text-muted);font-size:0.78rem;margin-top:0.15rem">${esc(c.auth_detail || '')}${c.selected_channel_name ? ` · ${esc(detail)}` : ''}</div></div></div>`;
      });
      html += `</div>`;
    }

    if (disabledSources.length) {
      html += `<details style="margin-top:0.75rem"><summary style="cursor:pointer;color:var(--text-muted);font-size:0.82rem">Disabled DRM sources (${disabledSources.length})</summary><div style="color:var(--text-muted);font-size:0.82rem;margin-top:0.45rem">${disabledSources.map(esc).join(' · ')}</div></details>`;
    }

    html += `<details style="margin-top:0.75rem"><summary style="cursor:pointer;color:var(--text-soft);font-weight:600">Technical details</summary>`;
    html += `<div style="margin-top:0.55rem;color:var(--text-subtle);font-size:0.84rem">Watch page: ${esc(d.settings?.watch_page_url_base || '(unknown)')}<br>PrismCast: ${esc(d.settings?.prismcast_url || '(unknown)')}<br>Secure context: ${esc(browserContext.origin || '(unknown)')} · ${secureContext ? 'true' : 'false'}</div>`;
    html += '<div style="margin-top:0.65rem;color:var(--text-muted);font-size:0.8rem">Runtime / network topology: ' + esc(topology.fastchannels_runtime || '(unknown)') + ' · PrismCast runtime ' + esc(topology.prismcast_runtime || '(unknown)') + ' · network mode ' + esc(topology.prismcast_network_mode || '(unknown)') + ' · Watch-page host ' + esc(topology.watch_page_host || '(unknown)') + '</div>';
    html += '<div style="margin-top:0.35rem;color:var(--text-muted);font-size:0.8rem">Timing: ' + esc(d.timing_note || '(unknown)') + '</div>';
    html += '<div style="margin-top:0.35rem;color:var(--text-muted);font-size:0.8rem">Resources: ' + esc(resources.load_average ? 'load ' + resources.load_average.join(', ') : 'load unknown') + ' · ' + esc(resources.memory_mb && resources.memory_mb.MemAvailable != null ? resources.memory_mb.MemAvailable + ' MB available' : 'memory unknown') + ' · max RSS ' + esc(resources.max_rss_mb == null ? 'unknown' : resources.max_rss_mb + ' MB') + '</div>';
    if (portProbes.length) {
      html += `<div style="margin-top:0.65rem;color:var(--text-muted);font-size:0.8rem">`
        + portProbes.map(p => `${esc(p.label)} · ${p.open ? 'open' : 'closed'}`).join('<br>')
        + `</div>`;
    }
    html += `</details>`;

    if (attempts.length) {
      html += `<details style="margin-top:0.65rem"><summary style="cursor:pointer;color:var(--text-muted);font-size:0.82rem">Capture details (${attempts.length})</summary>`;
      attempts.forEach((a, i) => {
        html += `<div style="margin-top:0.55rem;padding:0.55rem 0;border-top:1px solid var(--border);font-size:0.8rem;color:var(--text-muted)">`
          + `<strong>${i + 1}. ${esc(a.source || '')} · ${esc(a.channel_name || 'Unknown channel')}</strong><br>`
          + `Diagnostic ID: ${esc(a.request_id || '(none)')} · HTTP ${esc(a.play_status == null ? '(none)' : a.play_status)} · ${esc(a.segments || 0)} segments · ${esc(a.elapsed_seconds == null ? '?' : a.elapsed_seconds)}s`
          + `<br>Class: ${esc(a.failure_class || 'unknown')} · /play ${esc(a.prismcast_play_elapsed_seconds == null ? '?' : a.prismcast_play_elapsed_seconds)}s · HLS ${esc(a.hls_probe_elapsed_seconds == null ? '?' : a.hls_probe_elapsed_seconds)}s`
          + (a.play_body ? `<br><span style="color:var(--warning-soft)">${esc(a.play_body)}</span>` : '')
          + `</div>`;
      });
      html += `</details>`;
    }
    html += `<details style="margin-top:0.65rem"><summary style="cursor:pointer;color:var(--text-muted);font-size:0.82rem">Copyable diagnostics</summary>`
      + `<pre style="white-space:pre-wrap;word-break:break-word;font-size:0.75rem;color:var(--text-muted);background:rgba(255,255,255,0.03);border:1px solid var(--border);border-radius:6px;padding:0.65rem;max-height:220px;overflow:auto;margin-top:0.5rem">${esc(_lastPrismcastDiagnostics)}</pre></details>`;
    body.innerHTML = html;
  } catch (e) {
    if (run === _prismcastTestRun) body.innerHTML = `<div style="color:var(--danger)">Test failed to run: ${esc(e.message)}</div>`;
  } finally {
    if (run === _prismcastTestRun) rerun.disabled = false;
  }
}

async function saveBridgeMode() {
  const enabled = document.getElementById('bridge-enabled').checked;
  await saveSettings({ bridge_enabled: enabled }, 'bridge-mode-status');
  // The toggle reconciles existing DRM channels server-side; reload so the nudge,
  // badges, and counts reflect the new state.
  setTimeout(() => location.reload(), 700);
}

async function savePrismcastToggle() {
  const enabled = document.getElementById('prismcast-enabled').checked;
  await saveSettings({ prismcast_enabled: enabled }, 'prismcast-status');
  setTimeout(() => location.reload(), 700);
}

async function saveCharonToggle() {
  const enabled = document.getElementById('charon-enabled').checked;
  await saveSettings({ charon_enabled: enabled }, 'charon-status');
  setTimeout(() => location.reload(), 700);
}

async function saveCharonSettings() {
  const url = document.getElementById('charon-url').value.trim();
  if (await saveSettings({ charon_url: url || null }, 'charon-status')) {
    setTimeout(() => location.reload(), 700);
  }
}

async function copyCharonOrigin() {
  const box = document.getElementById('charon-origin');
  if (!box) return;
  try {
    await navigator.clipboard.writeText(box.value);
  } catch (e) {
    box.select();
    document.execCommand('copy');
  }
  const btn = document.getElementById('charon-origin-copy');
  btn.textContent = 'Copied';
  setTimeout(() => { btn.textContent = 'Copy'; }, 1500);
}

// Charon setup check (POST /api/charon/test). Saves the address first so the
// test uses what's in the box; the test plays a Widevine video through Charon,
// so it can take up to ~30 s.
async function testCharon() {
  const esc = s => String(s == null ? '' : s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
  const box = document.getElementById('charon-test-results');
  const btn = document.getElementById('charon-test-btn');
  const url = document.getElementById('charon-url').value.trim();
  if (!url) {
    box.hidden = false;
    box.innerHTML = '<p class="help">Enter the Charon address first.</p>';
    return;
  }
  if (!await saveSettings({ charon_url: url }, 'charon-status')) return;
  btn.disabled = true;
  box.hidden = false;
  box.innerHTML = '<p class="help">Testing… Charon is playing a DRM test video. This takes up to 30 seconds.</p>';
  try {
    const r = await fetch('/api/charon/test', { method: 'POST' });
    const d = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(d.error || `HTTP ${r.status}`);
    const mark = { ok: ['✓', 'var(--success-soft)'], fail: ['✗', 'var(--danger)'], skip: ['·', 'var(--text-muted)'] };
    const rows = d.checks.map(c => {
      const [icon, color] = mark[c.state] || mark.skip;
      return `<li style="margin:0.35rem 0"><span style="color:${color};font-weight:700">${icon}</span> `
        + `<strong>${esc(c.label)}</strong>: ${esc(c.detail)}`
        + (c.fix ? `<div class="help" style="margin-left:1.2rem">${esc(c.fix)}</div>` : '') + '</li>';
    }).join('');
    const verdict = d.ok
      ? '<p style="color:var(--success-soft);font-weight:600">Charon is ready. Turn it on and add its playlist from Feeds.</p>'
      : '<p style="color:var(--danger);font-weight:600">Not ready yet. Fix the first ✗ and test again.</p>';
    box.innerHTML = verdict + `<ul style="list-style:none;padding:0;margin:0">${rows}</ul>`;
  } catch (e) {
    box.innerHTML = `<p style="color:var(--danger)">Test failed: ${esc(e.message)}</p>`;
  } finally {
    btn.disabled = false;
  }
}

async function saveExternalPlayerToggle() {
  const enabled = document.getElementById('external-player-enabled').checked;
  if (await saveSettings({ external_player_enabled: enabled }, 'external-player-status')) {
    setTimeout(() => location.reload(), 700);
  }
}

async function saveExternalPlayerFeed(select) {
  select.disabled = true;
  try {
    if (await saveSettings({ external_player_feed_slug: select.value || null }, 'external-player-feed-status')) {
      select.dataset.saved = select.value;
    } else {
      select.value = select.dataset.saved;
    }
  } finally {
    select.disabled = false;
  }
}

async function copyExternalPlayerToken() {
  const box = document.getElementById('external-player-token');
  if (!box || !box.value) return;
  try {
    await navigator.clipboard.writeText(box.value);
  } catch (e) {
    box.select();
    document.execCommand('copy');
  }
  const btn = document.getElementById('external-player-token-copy');
  if (btn) {
    btn.textContent = 'Copied';
    setTimeout(() => { btn.textContent = 'Copy'; }, 1500);
  }
}

async function regenerateExternalPlayerToken() {
  if (!confirm('Make a new token? Tuners using the current one stop working until you give them the new one.')) return;
  const status = document.getElementById('external-player-status');
  try {
    const r = await fetch('/api/settings/external-player/token', { method: 'POST' });
    const payload = await r.json().catch(() => null);
    if (!r.ok) throw new Error(payload?.error || `HTTP ${r.status}`);
    document.getElementById('external-player-token').value = payload.external_player_token;
    status.className = 'save-status ok';
    status.textContent = '✓ New token';
    setTimeout(() => { status.textContent = ''; }, 2500);
  } catch (e) {
    status.className = 'save-status error';
    status.textContent = '✕ ' + e.message;
  }
}

let _lastBridgeHealthcheckReport = '';

function _bridgeHealthcheckEsc(value) {
  return String(value == null ? '' : value).replace(/[&<>"']/g, char => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  }[char]));
}

async function runBridgeHealthcheck() {
  const run = document.getElementById('bridge-healthcheck-run');
  const copy = document.getElementById('bridge-healthcheck-copy');
  const results = document.getElementById('bridge-healthcheck-results');
  if (!run || !results) return;
  run.disabled = true;
  if (copy) copy.disabled = true;
  results.hidden = false;
  results.innerHTML = '<div class="bridge-healthcheck-row"><span class="bridge-healthcheck-icon info">…</span><div><div class="bridge-healthcheck-name">Running healthcheck</div><div class="bridge-healthcheck-detail">Checking configured paths without tuning a channel…</div></div></div>';
  try {
    const response = await fetch('/api/settings/bridge/healthcheck', {method: 'POST'});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
    _lastBridgeHealthcheckReport = data.forum_report || '';
    const icon = {ok: '✓', warn: '⚠', fail: '✗', skip: '–', info: 'ℹ'};
    const checks = data.checks || [];
    let html = `<div class="bridge-healthcheck-summary"><strong class="${_bridgeHealthcheckEsc(data.overall)}">${_bridgeHealthcheckEsc(data.overall_label || 'COMPLETE')}</strong><span class="help">${data.summary?.ok || 0} passed · ${data.summary?.warn || 0} warning${(data.summary?.warn || 0) === 1 ? '' : 's'} · ${data.summary?.fail || 0} failed</span></div>`;
    for (const check of checks) {
      const state = check.status || 'info';
      html += `<div class="bridge-healthcheck-row"><span class="bridge-healthcheck-icon ${_bridgeHealthcheckEsc(state)}">${icon[state] || '?'}</span><div><div class="bridge-healthcheck-name">${_bridgeHealthcheckEsc(check.name)}</div><div class="bridge-healthcheck-detail">${_bridgeHealthcheckEsc(check.detail)}</div>${check.fix ? `<div class="bridge-healthcheck-fix">Next step: ${_bridgeHealthcheckEsc(check.fix)}</div>` : ''}</div></div>`;
    }
    results.innerHTML = html;
    if (copy && _lastBridgeHealthcheckReport) { copy.disabled = false; copy.hidden = false; }
  } catch (error) {
    results.innerHTML = `<div class="bridge-healthcheck-row"><span class="bridge-healthcheck-icon fail">✗</span><div><div class="bridge-healthcheck-name">Healthcheck could not run</div><div class="bridge-healthcheck-detail">${_bridgeHealthcheckEsc(error.message || error)}</div></div></div>`;
  } finally {
    run.disabled = false;
  }
}

async function copyBridgeHealthcheck() {
  if (!_lastBridgeHealthcheckReport) return;
  await copyReport(_lastBridgeHealthcheckReport, 'Copy forum report');
}

let _bridgeLiveTestChannels = [];

async function openBridgeLiveTest() {
  const button = document.getElementById('bridge-live-test-open');
  const picker = document.getElementById('bridge-live-test-picker');
  if (!picker) return;
  const original = button?.textContent || 'Choose a channel…';
  if (button) {
    button.disabled = true;
    button.textContent = 'Loading channels…';
  }
  try {
    const response = await fetch('/api/settings/bridge/live-test-channels');
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Could not load bridge channels.');
    _bridgeLiveTestChannels = data.channels || [];
    picker.hidden = false;
    if (!_bridgeLiveTestChannels.length) {
      picker.innerHTML = '<div class="help">No active, enabled channels are currently marked for bridge output. Run Stream Audit on a DRM source first.</div>';
      return;
    }
    picker.innerHTML = `<div class="bridge-live-test-warning"><strong>Live bridge test will change what is playing on the configured Single-port HDMI Capture device.</strong> It triggers one real bridge channel, waits briefly, and verifies the saved capture stream from inside FastChannels.</div>
      <label for="bridge-live-test-channel">Bridge channel to tune</label>
      <select id="bridge-live-test-channel">${_bridgeLiveTestChannels.map(channel => `<option value="${channel.id}">${_bridgeHealthcheckEsc(channel.label)}</option>`).join('')}</select>
      <div class="field-actions"><button class="btn btn-primary" id="bridge-live-test-run" onclick="runBridgeLiveTest()">Start live test</button></div>`;
  } catch (error) {
    picker.hidden = false;
    picker.innerHTML = `<div class="bridge-healthcheck-detail" style="color:var(--danger)">${_bridgeHealthcheckEsc(error.message || error)}</div>`;
  } finally {
    if (button) {
      button.disabled = false;
      button.textContent = original;
    }
  }
}

async function runBridgeLiveTest() {
  const select = document.getElementById('bridge-live-test-channel');
  const run = document.getElementById('bridge-live-test-run');
  const picker = document.getElementById('bridge-live-test-picker');
  const channel = _bridgeLiveTestChannels.find(item => item.id === Number(select?.value));
  if (!channel || !run || !picker) return;
  if (!window.confirm(`Tune ${channel.label} on the Single-port HDMI Capture device now? This will interrupt anything currently playing there.`)) return;
  run.disabled = true;
  run.textContent = 'Tuning device and sampling capture…';
  try {
    const response = await fetch('/api/settings/bridge/live-test', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({channel_id: channel.id}),
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || data.detail || `HTTP ${response.status}`);
    const state = data.status || (data.ok ? 'ok' : 'fail');
    const icon = state === 'ok' ? '✓' : (state === 'warn' ? '⚠' : '✗');
    const player = data.player_playing ? 'Player reports playback active' : (data.player_visible ? 'FastChannels Player is foreground' : 'Player did not report active playback');
    const focus = data.player_focus ? `<br>Device focus: ${_bridgeHealthcheckEsc(data.player_focus)}` : '';
    picker.innerHTML = `<div class="bridge-healthcheck-row"><span class="bridge-healthcheck-icon ${state}">${icon}</span><div><div class="bridge-healthcheck-name">Live bridge test: ${_bridgeHealthcheckEsc(data.channel || channel.label)}</div><div class="bridge-healthcheck-detail">${_bridgeHealthcheckEsc(data.detail || '')}<br>Endpoint: ${_bridgeHealthcheckEsc(data.endpoint || '')}<br>Capture: ${_bridgeHealthcheckEsc(String(data.bytes_received || 0))} bytes in ${_bridgeHealthcheckEsc(String(data.elapsed_ms || 0))} ms (${_bridgeHealthcheckEsc(data.content_type || 'unspecified')})<br>Media: ${_bridgeHealthcheckEsc(data.media_summary || 'Not available')}<br>${_bridgeHealthcheckEsc(player)}${focus}</div><div class="field-actions"><button class="btn btn-secondary" id="bridge-live-test-stop" onclick="stopBridgeLiveTest()">Stop test playback</button></div></div></div>`;
  } catch (error) {
    picker.innerHTML = `<div class="bridge-healthcheck-row"><span class="bridge-healthcheck-icon fail">✗</span><div><div class="bridge-healthcheck-name">Live bridge test failed</div><div class="bridge-healthcheck-detail">${_bridgeHealthcheckEsc(error.message || error)}</div></div></div>`;
  }
}

async function stopBridgeLiveTest() {
  const button = document.getElementById('bridge-live-test-stop');
  if (!button) return;
  const original = button.textContent;
  button.disabled = true;
  button.textContent = 'Stopping…';
  try {
    const response = await fetch('/api/settings/bridge/live-test/stop', {method: 'POST'});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Could not stop Player playback.');
    button.textContent = data.message || 'Playback stopped';
  } catch (error) {
    button.disabled = false;
    button.textContent = original;
    window.alert(error.message || error);
  }
}

async function testDvrConnection() {
  const statusEl = document.getElementById('dvr-settings-status');
  statusEl.textContent = 'Testing…';
  statusEl.className = 'save-status';
  try {
    const resp = await fetch('/api/dvr/test-connection');
    const data = await resp.json();
    if (data.ok) {
      let msg = `✓ Saved — connected to Channels DVR v${data.version}`;
      if (data.username) msg += ` (${data.username})`;
      statusEl.textContent = msg;
      statusEl.className = 'save-status ok';
    } else {
      statusEl.textContent = '✕ Saved, but could not connect: ' + (data.error || 'connection failed.');
      statusEl.className = 'save-status error';
    }
  } catch (e) {
    statusEl.textContent = '✕ Saved, but could not connect.';
    statusEl.className = 'save-status error';
  }
}

async function saveDvrSettings() {
  const dvrUrl = document.getElementById('channels-dvr-url').value.trim();
  const ok = await saveSettings({
    channels_dvr_url: dvrUrl || null,
  }, 'dvr-settings-status');
  if (ok) {
    settingsNeedsConfigState.channels_dvr_url = !dvrUrl && !settingsBootstrap.channelsDvrUrlFromEnv;
    refreshSettingsNeedsConfigBanner();
    // Test right away so a typo shows up now, not at "Add to Channels DVR".
    if (dvrUrl || settingsBootstrap.channelsDvrUrlFromEnv) await testDvrConnection();
  }
}

async function saveDvrAutoRefresh() {
  await saveSettings({
    dvr_epg_auto_refresh: document.getElementById('dvr-epg-auto-refresh').checked,
  }, 'dvr-settings-status');
}

async function saveTimezoneSettings() {
  const timezoneName = document.getElementById('tz-input').value.trim();
  // Reject a typed value that isn't an exact IANA name from the list (e.g. a
  // legacy alias like "US/Central") before hitting the server, and point the
  // user at the search so they can pick a canonical name.
  if (timezoneName && typeof window.fcTimezoneIsValid === 'function' && !window.fcTimezoneIsValid(timezoneName)) {
    const status = document.getElementById('timezone-settings-status');
    if (status) {
      status.className = 'save-status error';
      status.textContent = `✕ "${timezoneName}" isn't a valid timezone — pick one from the list (try typing a city or "central", "eastern", …)`;
    }
    document.getElementById('tz-input').focus();
    return false;
  }
  const ok = await saveSettings({
    timezone_name: timezoneName || null,
  }, 'timezone-settings-status');
  if (ok) {
    settingsNeedsConfigState.timezone_name = !timezoneName;
    refreshSettingsNeedsConfigBanner();
  }
}

async function downloadDbBackup() {
  const btn = document.getElementById('backup-db-btn');
  const status = document.getElementById('backup-db-status');
  if (!btn || !status) return;
  if (btn.disabled) return;

  const originalText = btn.textContent;
  btn.disabled = true;
  btn.textContent = 'Compressing…';
  status.className = 'save-status';
  status.textContent = 'Preparing backup…';

  try {
    const r = await fetch('/api/settings/backup-db');
    if (!r.ok) {
      let message = `HTTP ${r.status}`;
      try {
        const payload = await r.json();
        if (payload?.error) message = payload.error;
      } catch (_) {}
      throw new Error(message);
    }

    const blob = await r.blob();
    const objectUrl = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = objectUrl;
    const disposition = r.headers.get('Content-Disposition') || '';
    const match = disposition.match(/filename=\"?([^\";]+)\"?/i);
    link.download = match ? match[1] : 'fastchannels_backup.db.gz';
    document.body.appendChild(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(objectUrl), 30_000);

    status.className = 'save-status ok';
    status.textContent = '✓ Backup ready';
    setTimeout(() => { status.textContent = ''; }, 3000);
  } catch (e) {
    status.className = 'save-status error';
    status.textContent = '✕ ' + e.message;
  } finally {
    btn.disabled = false;
    btn.textContent = originalText;
  }
}

function restoreDbFileChosen(input) {
  const label = document.getElementById('restore-db-filename');
  const btn   = document.getElementById('restore-db-btn');
  if (input.files && input.files[0]) {
    label.textContent = input.files[0].name;
    btn.disabled = false;
  } else {
    label.textContent = 'No file chosen';
    btn.disabled = true;
  }
}

async function uploadDbRestore() {
  const input  = document.getElementById('restore-db-file');
  const btn    = document.getElementById('restore-db-btn');
  const status = document.getElementById('restore-db-status');
  if (!input.files || !input.files[0]) return;

  if (!confirm('Replace the current database with this backup? This cannot be undone.')) return;

  const originalText = btn.textContent;
  btn.disabled = true;
  status.className = 'save-status';
  status.textContent = 'Uploading…';

  const form = new FormData();
  form.append('db_file', input.files[0]);

  try {
    const r = await fetch('/api/settings/restore-db', { method: 'POST', body: form });
    const payload = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(payload.error || `HTTP ${r.status}`);
    status.className = 'save-status ok';
    status.textContent = '✓ Restore complete — restart the container to finish.';
  } catch (e) {
    status.className = 'save-status error';
    status.textContent = '✕ ' + e.message;
    btn.disabled = false;
    btn.textContent = originalText;
  }
}

function closeLocalBackups() {
  document.getElementById('local-backups-modal').classList.remove('open');
}

async function openLocalBackups() {
  const modal = document.getElementById('local-backups-modal');
  const list  = document.getElementById('local-backups-list');
  modal.classList.add('open');
  list.textContent = 'Loading…';
  try {
    const r = await fetch('/api/settings/local-backups');
    const payload = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(payload.error || `HTTP ${r.status}`);
    const backups = payload.backups || [];
    if (!backups.length) {
      list.innerHTML = '<div style="color:var(--text-muted)">No server-side backups yet — the first one runs overnight at 3:30&nbsp;AM.</div>';
      return;
    }
    list.innerHTML = backups.map(b => {
      const mb   = (b.size / 1024 / 1024).toFixed(1);
      const when = new Date(b.mtime * 1000).toLocaleString();
      const safe = b.name.replace(/'/g, "\\'");
      return `<div style="display:flex;align-items:center;justify-content:space-between;gap:0.75rem;padding:0.5rem 0;border-bottom:1px solid var(--border)">
        <div>
          <div style="font-size:0.9rem">${when}</div>
          <div style="color:var(--text-muted);font-size:0.8rem">${mb} MB</div>
        </div>
        <button class="btn btn-delete" style="margin:0" onclick="restoreLocalBackup('${safe}')">Restore</button>
      </div>`;
    }).join('');
  } catch (e) {
    list.innerHTML = '<div class="save-status error">✕ ' + e.message + '</div>';
  }
}

async function restoreLocalBackup(name) {
  if (!confirm('Replace the current database with this backup?\n\n' + name + '\n\nThis cannot be undone.')) return;
  const list = document.getElementById('local-backups-list');
  list.innerHTML = '<div style="color:var(--text-muted)">Restoring…</div>';
  try {
    const r = await fetch('/api/settings/restore-local-backup', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name }),
    });
    const payload = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(payload.error || `HTTP ${r.status}`);
    list.innerHTML = '<div class="save-status ok">✓ Restore complete — restart the container to finish.</div>';
  } catch (e) {
    list.innerHTML = '<div class="save-status error">✕ ' + e.message + '</div>';
  }
}

async function loadLatestBackup() {
  const snap    = document.getElementById('latest-backup-snapshot');
  const viewAll = document.getElementById('backup-viewall-btn');
  if (!snap) return;
  try {
    const r = await fetch('/api/settings/local-backups');
    const payload = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(payload.error || `HTTP ${r.status}`);
    const backups = payload.backups || [];
    if (!backups.length) {
      snap.innerHTML = '<span class="snap-when" style="color:var(--text-muted)">No auto-backups yet — the first runs tonight at 3:30&nbsp;AM.</span>';
      if (viewAll) { viewAll.disabled = true; viewAll.textContent = 'View all snapshots →'; }
      return;
    }
    const latest = backups[0];
    const mb   = (latest.size / 1024 / 1024).toFixed(1);
    const when = new Date(latest.mtime * 1000).toLocaleString();
    const safe = latest.name.replace(/'/g, "\\'");
    snap.innerHTML = `
      <div>
        <div class="snap-when">${when}</div>
        <div class="snap-meta">${mb} MB · latest snapshot</div>
      </div>
      <button class="btn btn-danger" style="margin:0" onclick="restoreLocalBackup('${safe}')">Restore</button>`;
    if (viewAll) {
      viewAll.disabled = backups.length < 2;
      viewAll.textContent = backups.length < 2
        ? 'View all snapshots →'
        : `View all ${backups.length} snapshots →`;
    }
  } catch (e) {
    snap.innerHTML = '<span class="snap-when" style="color:var(--text-muted)">Could not load auto-backups.</span>';
    if (viewAll) viewAll.disabled = false;  // modal can still try
  }
}

// ── Timezone searchable combobox ───────────────────────────────────────────
(function () {
  const TZ_LIST = settingsBootstrap.timezoneChoices || [];
  const TZ_ALIAS_MAP = {
    'America/New_York': ['eastern', 'east coast', 'new york'],
    'America/Chicago': ['central', 'chicago'],
    'America/Denver': ['mountain', 'denver'],
    'America/Los_Angeles': ['pacific', 'west coast', 'los angeles', 'la'],
    'America/Phoenix': ['arizona', 'phoenix'],
    'America/Anchorage': ['alaska', 'anchorage'],
    'Pacific/Honolulu': ['hawaii', 'honolulu'],
  };
  const TZ_ENTRIES = TZ_LIST.map(tz => {
    const parts = tz.split('/');
    const locationParts = parts.slice(1).flatMap(part => part.split('_'));
    const searchTokens = new Set([
      tz.toLowerCase(),
      tz.toLowerCase().replaceAll('_', ' '),
      ...parts.map(part => part.toLowerCase()),
      ...locationParts.map(part => part.toLowerCase()),
      ...(TZ_ALIAS_MAP[tz] || []),
    ]);
    return {
      value: tz,
      searchText: Array.from(searchTokens).join(' '),
    };
  });

  // Exact-match set so other code (Save) can reject typed-but-invalid values
  // before they ever reach the server.
  const TZ_SET = new Set(TZ_LIST);
  window.fcTimezoneIsValid = (v) => TZ_SET.has(v);

  const input    = document.getElementById('tz-input');
  const dropdown = document.getElementById('tz-dropdown');
  if (!input || !dropdown) return;

  let activeIdx = -1;

  function getItems() { return dropdown.querySelectorAll('.tz-option'); }

  function setActive(idx) {
    const items = getItems();
    items.forEach((el, i) => el.classList.toggle('active', i === idx));
    activeIdx = idx;
    if (idx >= 0 && items[idx]) {
      items[idx].scrollIntoView({ block: 'nearest' });
    }
  }

  function renderDropdown(query) {
    const q = query.trim().toLowerCase();
    const matches = q
      ? TZ_ENTRIES.filter(entry => entry.searchText.includes(q)).slice(0, 100)
      : TZ_ENTRIES.slice(0, 100);

    dropdown.innerHTML = '';
    activeIdx = -1;

    if (matches.length === 0) {
      const el = document.createElement('div');
      el.className = 'tz-no-results';
      el.textContent = 'No timezones match';
      dropdown.appendChild(el);
    } else {
      matches.forEach((entry, i) => {
        const el = document.createElement('div');
        el.className = 'tz-option';
        el.textContent = entry.value;
        el.dataset.value = entry.value;
        el.addEventListener('mousedown', e => {
          e.preventDefault(); // keep focus on input
          input.value = entry.value;
          closeDropdown();
        });
        dropdown.appendChild(el);
      });
    }
  }

  function openDropdown() {
    renderDropdown(input.value);
    dropdown.hidden = false;
  }

  function closeDropdown() {
    dropdown.hidden = true;
    activeIdx = -1;
  }

  input.addEventListener('focus', () => openDropdown());

  input.addEventListener('input', () => {
    renderDropdown(input.value);
    dropdown.hidden = false;
  });

  input.addEventListener('keydown', e => {
    if (dropdown.hidden) {
      if (e.key === 'ArrowDown' || e.key === 'Enter') { openDropdown(); e.preventDefault(); }
      return;
    }
    const items = getItems();
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      setActive(Math.min(activeIdx + 1, items.length - 1));
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      setActive(Math.max(activeIdx - 1, 0));
    } else if (e.key === 'Enter') {
      e.preventDefault();
      if (activeIdx >= 0 && items[activeIdx]) {
        input.value = items[activeIdx].dataset.value;
      }
      closeDropdown();
    } else if (e.key === 'Escape') {
      closeDropdown();
    }
  });

  document.addEventListener('click', e => {
    if (!document.getElementById('tz-combobox').contains(e.target)) {
      closeDropdown();
    }
  });
})();

// ── Gracenote auto-fill toggle ─────────────────────────────────────────────
function onGracenoteAutoFillChange(checkbox) {
  saveSettings({ gracenote_auto_fill: checkbox.checked }, 'gracenote-auto-fill-status');
}

async function disableAllGracenote() {
  document.getElementById('gracenote-clear-modal').classList.remove('open');
  const status = document.getElementById('gracenote-auto-fill-status');
  status.className = 'save-status';
  status.textContent = 'Clearing…';
  try {
    const r = await fetch('/api/settings/gracenote-clear-all', { method: 'POST' });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    document.getElementById('gracenote-auto-fill-toggle').checked = false;
    status.className = 'save-status ok';
    status.textContent = '✓ Disabled — IDs being cleared in background';
    setTimeout(() => { status.textContent = ''; }, 4000);
  } catch (e) {
    status.className = 'save-status error';
    status.textContent = '✕ ' + e.message;
  }
}

function cancelGracenoteClear() {
  document.getElementById('gracenote-clear-modal').classList.remove('open');
}


// ── System Stats ──────────────────────────────────────────────────────────
function _fmt_bytes(b) {
  if (b >= 1073741824) return (b / 1073741824).toFixed(1) + ' GB';
  if (b >= 1048576)    return (b / 1048576).toFixed(1) + ' MB';
  if (b >= 1024)       return (b / 1024).toFixed(0) + ' KB';
  return b + ' B';
}
function _fmt_uptime(s) {
  const d = Math.floor(s / 86400), h = Math.floor((s % 86400) / 3600), m = Math.floor((s % 3600) / 60);
  if (d > 0) return `${d}d ${h}h ${m}m`;
  if (h > 0) return `${h}h ${m}m`;
  return `${m}m`;
}
function _fmt_seconds(s) {
  if (s == null) return 'Unavailable';
  if (s >= 3600) return `${(s / 3600).toFixed(1)} h`;
  if (s >= 60) return `${(s / 60).toFixed(1)} m`;
  return `${s.toFixed ? s.toFixed(1) : s} s`;
}
function _stat(label, value, cls = '') {
  return `<div class="stat-row"><span class="stat-label">${label}</span><span class="stat-value ${cls}">${value}</span></div>`;
}

function _captureStatsSection(c) {
  if (!c) return '';
  if (!c.running) {
    return `<div><div class="stats-section-label">Built-in Capture</div>${_stat('Status', 'Not running', 'warn')}</div>`;
  }
  const t = c.tuners || {};
  const parts = [['busy', 'playing'], ['idle', 'ready'], ['starting', 'starting'], ['asleep', 'closed'], ['error', 'problem']]
    .filter(([k]) => t[k]).map(([k, w]) => `${t[k]} ${w}`);
  return `
        <div>
          <div class="stats-section-label">Built-in Capture</div>
          ${_stat('Tuners', c.enabled ? (parts.join(', ') || 'none') : 'Turned off', t.error ? 'warn' : '')}
          ${_stat('Memory (part of process memory)', c.memory_bytes != null ? _fmt_bytes(c.memory_bytes) : (c.enabled ? 'Unavailable' : '0 B'))}
          ${_stat('Between channels', c.keep_warm === false ? 'Chrome closes when idle' : 'Chrome kept ready', 'muted')}
          ${_stat('Quality', (c.quality || '').replace('p', 'p ') + ' fps', 'muted')}
          ${_stat('Encoder', c.encoder, 'muted')}
        </div>`;
}

async function loadSystemStats() {
  const body = document.getElementById('system-stats-body');
  try {
    const r = await fetch('/api/system-stats');
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    const d = await r.json();

    const db = d.db, ic = d.image_cache, mem = d.memory || {}, cpu = d.cpu || {}, proc = d.processes || {}, disk = d.disk || {};
    const totalCacheBytes = ic.logos_bytes + ic.posters_bytes;
    const containerUsage = mem.container_bytes ? _fmt_bytes(mem.container_bytes) : 'Unavailable';
    const containerLimit = mem.container_limit_bytes ? _fmt_bytes(mem.container_limit_bytes) : null;
    const anonBytes = mem.container_anon_bytes ? _fmt_bytes(mem.container_anon_bytes) : 'Unavailable';
    const fileCacheBytes = mem.container_file_cache_bytes ? _fmt_bytes(mem.container_file_cache_bytes) : 'Unavailable';
    const hostAvailable = mem.host_mem_available_bytes ? _fmt_bytes(mem.host_mem_available_bytes) : 'Unavailable';
    const loadAvg = Array.isArray(cpu.loadavg) ? cpu.loadavg.map(v => v.toFixed(2)).join(' / ') : 'Unavailable';
    const memWarn = (mem.container_percent || 0) >= 80 ? 'warn' : '';
    const flagged = (label, n) => _stat(label, n > 0 ? n.toLocaleString() : '0', n > 0 ? 'warn' : 'muted');

    body.innerHTML = `
      <div class="stats-sections">
        <div>
          <div class="stats-section-label">Database</div>
          ${_stat('File size', _fmt_bytes(db.size_bytes))}
          ${_stat('Channels (active)', `${db.channels_active.toLocaleString()} / ${db.channels_total.toLocaleString()}`)}
          ${d.show_drm ? _stat('DRM (bridge-only)', (db.channels_bridge_only || 0).toLocaleString(), 'muted') : ''}
          ${d.show_drm && db.channels_drm > 0 ? flagged('DRM switched off', db.channels_drm) : ''}
          ${flagged('Dead flagged', db.channels_dead)}
          ${flagged('VOD flagged', db.channels_vod || 0)}
          ${_stat('EPG programs', db.programs_total.toLocaleString())}
          ${_stat('Sources enabled', `${db.sources_enabled} / ${db.sources_total}`)}
        </div>
        <div>
          <div class="stats-section-label">Image Cache</div>
          ${_stat('Logos', `${ic.logos_count.toLocaleString()} files / ${_fmt_bytes(ic.logos_bytes)}`)}
          ${_stat('Posters', `${ic.posters_count.toLocaleString()} files / ${_fmt_bytes(ic.posters_bytes)}`)}
          ${_stat('Total cache', _fmt_bytes(totalCacheBytes), totalCacheBytes > 2147483648 ? 'warn' : '')}
        </div>
        <div>
          <div class="stats-section-label">Disk</div>
          ${_stat('Container', disk.container_bytes != null ? _fmt_bytes(disk.container_bytes) : 'Unavailable')}
          ${disk.camoufox_bytes != null ? _stat('&nbsp;&nbsp;Camoufox (browser sign-ins)', _fmt_bytes(disk.camoufox_bytes), 'muted') : ''}
          ${disk.chromium_bytes != null ? _stat('&nbsp;&nbsp;Chromium (headless)', _fmt_bytes(disk.chromium_bytes), 'muted') : ''}
          ${disk.python_bytes != null ? _stat('&nbsp;&nbsp;Python packages', _fmt_bytes(disk.python_bytes), 'muted') : ''}
          ${disk.capture_chrome_bytes != null ? _stat('&nbsp;&nbsp;Chrome (Built-in Capture)', _fmt_bytes(disk.capture_chrome_bytes), 'muted') : ''}
          ${_stat('Data volume (/data)', disk.data_bytes != null ? _fmt_bytes(disk.data_bytes) : 'Unavailable')}
          ${disk.capture_data_bytes != null ? _stat('&nbsp;&nbsp;Built-in Capture', _fmt_bytes(disk.capture_data_bytes), 'muted') : ''}
          ${disk.data_disk_free_bytes != null ? _stat('Free on /data disk', `${_fmt_bytes(disk.data_disk_free_bytes)} of ${_fmt_bytes(disk.data_disk_total_bytes)}`, disk.data_disk_free_bytes < 5368709120 ? 'warn' : 'muted') : ''}
        </div>
        <div>
          <div class="stats-section-label">Memory</div>
          ${_stat('Container total (incl. cache)', containerLimit ? `${containerUsage} / ${containerLimit}` : containerUsage, memWarn)}
          ${_stat('Container limit', containerLimit ? `${mem.container_percent}% used` : 'No limit', containerLimit ? (memWarn || 'muted') : 'muted')}
          ${_stat('Process memory', anonBytes)}
          ${_stat('File cache (reclaimable)', fileCacheBytes, 'muted')}
          ${_stat('Host available', hostAvailable)}
        </div>
        <div>
          <div class="stats-section-label">CPU</div>
          ${_stat('Load avg', loadAvg)}
          ${_stat('CPU cores', cpu.cpu_count != null ? cpu.cpu_count.toLocaleString() : 'Unavailable')}
        </div>
        <div>
          <div class="stats-section-label">Processes</div>
          ${_stat('Web workers', proc.web_worker_count != null ? proc.web_worker_count.toLocaleString() : 'Unavailable')}
          ${_stat('Web RSS avg', proc.web_worker_rss_avg_bytes ? _fmt_bytes(proc.web_worker_rss_avg_bytes) : 'Unavailable')}
          ${_stat('Background workers', proc.background_worker_count != null ? proc.background_worker_count.toLocaleString() : 'Unavailable')}
          ${_stat('Background RSS avg', proc.background_worker_rss_avg_bytes ? _fmt_bytes(proc.background_worker_rss_avg_bytes) : 'Unavailable')}
        </div>
        ${_captureStatsSection(d.capture)}
      </div>
      <div class="stats-uptime">Uptime: ${_fmt_uptime(d.uptime_seconds)}</div>`;
  } catch(e) {
    body.innerHTML = `<span style="color:var(--danger);font-size:0.85rem">Failed to load stats: ${e.message}</span>`;
  }
}

initSettingsSectionNav();
if (document.getElementById('system-stats-body')) loadSystemStats();
if (document.getElementById('tve-provider')) updateTveProviderFields();
if (document.getElementById('tve-network-status')) loadTveNetworkStatus();
if (document.getElementById('tve-xfinity-cache-status')) _renderTveXfinityCacheStatus();

// ── Community Gracenote map remote status ───────────────────────────────────
async function loadRemoteGracenoteStatus() {
  try {
    const r = await fetch('/api/gracenote/remote-map/status');
    const d = await r.json();
    const urlInput = document.getElementById('gn-map-url');
    const meta = document.getElementById('gn-remote-meta');
    if (urlInput) urlInput.value = d.url_is_default ? '' : (d.url || '');
    if (urlInput) urlInput.placeholder = d.url || 'Default Gist URL';
    if (meta) {
      const ts = d.fetched_at ? new Date(d.fetched_at * 1000).toLocaleString() : null;
      const count = d.row_count ? `${d.row_count.toLocaleString()} rows` : 'not yet fetched';
      const last = ts ? ` · Last fetched ${ts}` : '';
      meta.textContent = `${count}${last}`;
    }
  } catch(e) { /* silently ignore */ }
}

async function saveGracenoteMapUrl() {
  const url = (document.getElementById('gn-map-url')?.value || '').trim();
  const status = document.getElementById('gn-remote-status');
  status.className = 'save-status'; status.textContent = 'Saving…';
  try {
    const r = await fetch('/api/settings', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ gracenote_map_url: url }),
    });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    status.className = 'save-status ok'; status.textContent = '✓ Saved';
    setTimeout(() => { status.textContent = ''; }, 3000);
    loadRemoteGracenoteStatus();
  } catch(e) {
    status.className = 'save-status error'; status.textContent = '✕ ' + e.message;
  }
}

async function refreshRemoteGracenoteMap() {
  const btn = document.getElementById('gn-remote-refresh-btn');
  const status = document.getElementById('gn-remote-status');
  if (btn) { btn.disabled = true; btn.textContent = 'Fetching…'; }
  status.className = 'save-status';
  status.textContent = '';
  try {
    const r = await fetch('/api/gracenote/remote-map/refresh', { method: 'POST' });
    const d = await r.json();
    if (!d.ok) throw new Error(d.message || `HTTP ${r.status}`);
    status.className = 'save-status ok';
    status.textContent = '✓ ' + d.message;
    loadRemoteGracenoteStatus();
  } catch(e) {
    status.className = 'save-status error';
    status.textContent = '✕ ' + e.message;
  } finally {
    if (btn) { btn.disabled = false; btn.textContent = 'Refresh Now'; }
    setTimeout(() => { status.textContent = ''; }, 5000);
  }
}

if (document.getElementById('gn-map-url')) loadRemoteGracenoteStatus();
if (document.getElementById('local-backups-list')) loadLatestBackup();


// ── Phone-link sign-in ──────────────────────────────────────────────────────
// Same modal as the browser sign-in, but instead of the live browser view it
// shows a link the user opens on their own device. The job (app/tve/
// link_login.py) polls the provider and saves the sign-in exactly where the
// browser flow would, so network status updates the same way.

function _tveSigninMethod() {
  // The saved provider is the one a sign-in uses. Hulu is always by code,
  // whatever was chosen for an earlier provider.
  if (window.FC_SETTINGS_BOOTSTRAP?.tveSelectedMsoId === 'Hulu') return 'phone';
  const el = document.getElementById('tve-signin-method');
  return (el && el.dataset.method) || 'phone';
}

async function saveTveSigninMethod(method) {
  const el = document.getElementById('tve-signin-method');
  const status = document.getElementById('tve-signin-method-status');
  status.className = 'save-status';
  status.textContent = 'Saving…';
  try {
    const r = await fetch('/api/settings/tve/signin-method', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ method }),
    });
    const d = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(d.error || `HTTP ${r.status}`);
    el.dataset.method = d.signin_method;
    _updateTveGoogleRowForMethod();
    status.className = 'save-status ok';
    status.textContent = 'Saved';
  } catch (e) {
    status.className = 'save-status err';
    status.textContent = 'Not saved: ' + e.message;
    const current = el.dataset.method || 'browser';
    document.querySelectorAll('input[name="tve-signin-method"]').forEach(i => { i.checked = i.value === current; });
  }
  setTimeout(() => { status.textContent = ''; }, 2500);
}

// YouTube TV's "Sign in with Google" only helps the browser flow (it signs
// our browser in to Google once); on a phone, Google's sign-in is part of
// each network's link — so show the row only for YouTube TV + browser mode.
function _updateTveGoogleRowForMethod() {
  const row = document.getElementById('tve-google-signin-row');
  if (!row) return;
  row.style.display = row.dataset.youtubeTv && _tveSigninMethod() !== 'phone' ? '' : 'none';
}

// Back to the browser view — called by the browser-mode openers.
function _tveLinkPanelOff() {
  document.getElementById('mvpd-link-panel').style.display = 'none';
  document.getElementById('mvpd-login-frame').style.display = '';
}

function _tveLinkModalOpen() {
  const modal = document.getElementById('mvpd-login-modal');
  const status = document.getElementById('mvpd-login-status');
  const frame = document.getElementById('mvpd-login-frame');
  frame.removeAttribute('src');
  frame.style.display = 'none';
  document.getElementById('mvpd-link-panel').style.display = 'none';
  document.getElementById('mvpd-login-hint').style.display = 'none';
  _mvpdLoginLastLogLine = null;
  _renderMvpdLoginLog([]);
  _renderMvpdLoginSteps([]);
  status.style.color = '';
  status.textContent = 'Getting a sign-in link…';
  if (_mvpdLoginPollTimer) { clearTimeout(_mvpdLoginPollTimer); _mvpdLoginPollTimer = null; }
  _mvpdLoginRetryArgs = null;
  _mvpdLoginFamily = 'link';  // so Cancel stops the link job
  _mvpdLoginActive = true;
  _mvpdLoginDone = false;
  modal.classList.add('open');
  return status;
}

function _showTveLink(label, url, code) {
  const panel = document.getElementById('mvpd-link-panel');
  const a = document.getElementById('mvpd-link-url');
  document.getElementById('mvpd-link-label').textContent = `Sign in for ${label}`;
  document.getElementById('mvpd-link-code-row').style.display = code ? '' : 'none';
  document.getElementById('mvpd-link-code').textContent = code || '';
  if (a.getAttribute('href') !== url) {
    a.setAttribute('href', url);
    a.textContent = url;
    document.getElementById('mvpd-link-copy').textContent = 'Copy link';
    renderQrCode(document.getElementById('mvpd-link-qr'), url);
  }
  panel.style.display = 'block';
}

// QR code for a sign-in link (vendored qrcode-generator, drawn in the page —
// no server or network involved). Leaves the box empty if the library
// didn't load; the link and Copy button still work.
function renderQrCode(el, text) {
  if (!el) return;
  el.innerHTML = '';
  if (typeof qrcode !== 'function' || !text) return;
  try {
    const qr = qrcode(0, 'M');
    qr.addData(text);
    qr.make();
    el.innerHTML = qr.createSvgTag({ cellSize: 4, margin: 0, scalable: true });
    const svg = el.querySelector('svg');
    if (svg) { svg.style.width = '100%'; svg.style.height = '100%'; svg.style.display = 'block'; }
  } catch (e) {
    el.innerHTML = '';
  }
}

function copyTveLink() {
  const url = document.getElementById('mvpd-link-url').getAttribute('href');
  const btn = document.getElementById('mvpd-link-copy');
  if (navigator.clipboard && url) {
    navigator.clipboard.writeText(url).then(() => { btn.textContent = 'Copied'; }).catch(() => {});
  }
}

// Stops the current link job; its _tveLinkRunOne resolves 'stopped' and a
// "Sign in to all" run carries on with the next network.
function skipTveLink() {
  document.getElementById('mvpd-link-panel').style.display = 'none';
  fetch(`${MVPD_LOGIN_FAMILIES.link.base}/stop`, { method: 'POST' }).catch(() => {});
}

// One network (AMC: its four channels, one link each). Resolves with
// {ok, message} once the job reaches a terminal state; onSteps gets the
// job's own per-channel steps.
function _tveLinkRunOne(family, requestorId, status, onSteps) {
  return new Promise((resolve) => {
    let runId = null;
    let startedAt = 0;
    const poll = () => {
      if (!_mvpdLoginActive) { resolve({ ok: false, message: 'cancelled' }); return; }
      fetch(`${MVPD_LOGIN_FAMILIES.link.base}/state`)
        .then(r => r.json())
        .then((d) => {
          if (!_mvpdLoginActive) { resolve({ ok: false, message: 'cancelled' }); return; }
          if (d.run_id !== runId) {
            if (d.state === 'idle') { resolve({ ok: false, message: 'stopped' }); return; }
            _mvpdLoginPollTimer = setTimeout(poll, 1000);
            return;
          }
          if (onSteps && Array.isArray(d.steps)) onSteps(d.steps);
          const label = MVPD_STEP_LABELS[d.label] || d.label || '';
          if (d.state === 'waiting' && d.url) {
            status.textContent = `Waiting for you to sign in for ${label}…`;
            _showTveLink(label, d.url, d.code);
          } else if (d.state === 'waiting') {
            status.textContent = `Checking ${label}…`;
          } else if (d.state === 'starting' && (d.queue_notice || Date.now() - startedAt > 10000)) {
            // Sign-ins share the maintenance worker; a nightly job or a bulk
            // channel update can hold it for a bit. The server names it.
            status.textContent = d.queue_notice || 'Waiting for the background worker to pick this up…';
          }
          if (d.state === 'success' || d.state === 'error') {
            document.getElementById('mvpd-link-panel').style.display = 'none';
            resolve({ ok: d.state === 'success', message: d.message || '' });
            return;
          }
          _mvpdLoginPollTimer = setTimeout(poll, 2000);
        })
        .catch(() => { _mvpdLoginPollTimer = setTimeout(poll, 3000); });
    };
    fetch(`${MVPD_LOGIN_FAMILIES.link.base}/start`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ family, requestor_id: requestorId || null }),
    })
      .then(r => r.json().then(d => ({ ok: r.ok, status: r.status, d })))
      .then(({ ok, status: httpStatus, d }) => {
        if (!ok) { resolve({ ok: false, message: (d && d.error) || `HTTP ${httpStatus}` }); return; }
        // Closed while the start was in flight (see openMvpdLoginModal).
        if (!_mvpdLoginActive) {
          fetch(`${MVPD_LOGIN_FAMILIES.link.base}/stop`, { method: 'POST' }).catch(() => {});
          resolve({ ok: false, message: 'cancelled' });
          return;
        }
        runId = d.run_id;
        startedAt = Date.now();
        poll();
      })
      .catch(() => resolve({ ok: false, message: 'could not reach the server to start sign-in' }));
  });
}

async function openTveLinkModal(family, requestorId) {
  if (_mvpdLoginActive) return;
  const status = _tveLinkModalOpen();
  // AMC's four channels show as steps; a single network needs none.
  const res = await _tveLinkRunOne(family, requestorId, status,
    steps => _renderMvpdLoginSteps(steps.length > 1 ? steps : []));
  if (!_mvpdLoginActive) return;
  _mvpdLoginDone = true;
  status.style.color = res.ok ? 'var(--success-soft)' : 'var(--danger)';
  status.textContent = (res.ok ? '✓ ' : '✗ ') + res.message;
  loadTveNetworkStatus();
}

async function signInToAllTveByLink() {
  const status = _tveLinkModalOpen();
  status.textContent = 'Loading network list…';
  let networks;
  try {
    const d = await (await fetch('/api/settings/tve/status')).json();
    networks = (d.networks || []).filter(n => !n.unsupported && !n.separate_provider && n.family);
  } catch (e) {
    _mvpdLoginDone = true;
    status.style.color = 'var(--danger)';
    status.textContent = 'Could not load the TVE network list.';
    return;
  }
  if (!_mvpdLoginActive) return;
  const steps = networks.map(n => ({ label: n.requestor_id || n.label, state: 'pending' }));
  _renderMvpdLoginSteps(steps);
  for (let i = 0; i < networks.length; i++) {
    if (!_mvpdLoginActive) return;
    const n = networks[i];
    if (!TVE_LINK_FAMILIES.has(n.family)) {
      steps[i].state = 'failed';
      steps[i].message = 'needs "Sign in for me"';
      _renderMvpdLoginSteps(steps);
      continue;
    }
    steps[i].state = 'running';
    _renderMvpdLoginSteps(steps);
    status.textContent = `Getting a sign-in link for ${n.label}…`;
    const res = await _tveLinkRunOne(n.family, n.requestor_id, status, null);
    if (!_mvpdLoginActive) return;
    steps[i].state = res.ok ? 'done' : 'failed';
    steps[i].message = res.message;
    _renderMvpdLoginSteps(steps);
  }
  _mvpdLoginDone = true;
  const okCount = steps.filter(s => s.state === 'done').length;
  const skipped = steps.filter(s => s.message === 'needs "Sign in for me"').length;
  status.style.color = okCount ? 'var(--success-soft)' : '';
  status.textContent = `✓ Signed in to ${okCount}/${steps.length} networks.`
    + (skipped ? ` ${skipped} need "Sign in for me" (not available as a phone link).` : '');
  loadTveNetworkStatus();
}

// ── Admin login (app/admin_auth.py) ──────────────────────────────────────────
function _applyAdminLoginState(state) {
  const meta = document.getElementById('admin-login-meta');
  meta.textContent = '';
  if (state.enabled) {
    meta.append('On — username ');
    const strong = document.createElement('strong');
    strong.textContent = state.username;
    meta.append(strong);
  } else {
    meta.textContent = 'Off — anyone who can reach this server can open the admin UI';
  }
  document.getElementById('admin-login-disable').style.display = state.enabled ? '' : 'none';
  document.getElementById('admin-login-signout').style.display = state.enabled ? '' : 'none';
  document.getElementById('admin-login-save').textContent = state.enabled ? 'Change password' : 'Turn on';
  document.querySelector('label[for="admin-login-password"]').textContent = state.enabled ? 'New password' : 'Password';
  document.getElementById('admin-login-password').value = '';
  document.getElementById('admin-login-password-confirm').value = '';
}

async function _adminLoginRequest(method, body) {
  const status = document.getElementById('admin-login-status');
  status.className = 'save-status';
  status.textContent = 'Saving…';
  try {
    const r = await fetch('/api/settings/admin-login', {
      method,
      headers: {'Content-Type': 'application/json'},
      body: body ? JSON.stringify(body) : undefined,
    });
    let payload = null;
    try { payload = await r.json(); } catch (_) {}
    if (!r.ok) throw new Error(payload?.error || `HTTP ${r.status}`);
    _applyAdminLoginState(payload);
    status.className = 'save-status ok';
    status.textContent = '✓ Saved';
    setTimeout(() => { status.textContent = ''; }, 2500);
  } catch (e) {
    status.className = 'save-status error';
    status.textContent = '✕ ' + e.message;
  }
}

function saveAdminLogin() {
  const username = document.getElementById('admin-login-username').value.trim();
  const password = document.getElementById('admin-login-password').value;
  const confirmPw = document.getElementById('admin-login-password-confirm').value;
  const status = document.getElementById('admin-login-status');
  if (password !== confirmPw) {
    status.className = 'save-status error';
    status.textContent = '✕ Passwords don’t match';
    return;
  }
  _adminLoginRequest('POST', {username, password});
}

function disableAdminLogin() {
  if (!confirm('Turn off the admin login? Anyone who can reach this server will be able to open the admin UI again.')) return;
  _adminLoginRequest('DELETE');
}

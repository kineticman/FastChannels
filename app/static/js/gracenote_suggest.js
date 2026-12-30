/**
 * gracenote_suggest.js
 *
 * Shared Gracenote Suggestions popup logic used by channels, settings,
 * and help admin pages.
 *
 * Requires: a gs-modal overlay element and an escHtml() function defined
 * on the page (or the bundled one below is used as default).
 *
 * Public API:
 *   openGracenoteSuggestModal(channelId, { onApplied })
 *   closeGracenoteSuggestModal()
 */

(function (global) {

  function escHtml(s) {
    return String(s || '')
      .replace(/&/g, '&amp;')
      .replace(/</g,  '&lt;')
      .replace(/>/g,  '&gt;')
      .replace(/"/g,  '&quot;');
  }

  function fmtTime(iso) {
    if (!iso) return '';
    try {
      return new Date(iso).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' });
    } catch { return ''; }
  }

  function fmtEpisode(p) {
    const parts = [];
    if (p?.episode_title) parts.push(escHtml(p.episode_title));
    if (p?.season && p?.episode)
      parts.push(`S${String(p.season).padStart(2,'0')}E${String(p.episode).padStart(2,'0')}`);
    else if (p?.season)
      parts.push(`Season ${p.season}`);
    return parts.length ? `<div class="gs-channel-now-sub">${parts.join(' · ')}</div>` : '';
  }

  // ── Render now-playing slot into a gs-now-playing placeholder ───────────────

  function renderNowPlayingInto(el, data) {
    if (!el) return;
    if (!data.found || data.error === 'not_in_index') {
      el.innerHTML = '<div class="gs-now-missing">Not in FAST guide index</div>';
      return;
    }
    if (data.error === 'rate_limited') {
      el.innerHTML = '<div class="gs-now-missing">Guide preview unavailable (rate limited)</div>';
      return;
    }
    if (data.error === 'unavailable') {
      el.innerHTML = '<div class="gs-now-missing">Guide preview unavailable</div>';
      return;
    }
    if (!data.now && !data.next && !(data.upcoming || []).length) {
      el.innerHTML = '<div class="gs-now-missing">No guide data available</div>';
      return;
    }
    // The station's next few airings, like the XMLTV tab's cards, with how
    // they compare with this channel's own coming programmes.
    if ((data.upcoming || []).length) {
      el.classList.add('gs-now-sched');
      const items = data.upcoming.map(a => ({ title: a.title, subtitle: a.subtitle, start: a.start, stop: a.end }));
      el.innerHTML = airingBadge(data.schedule) + renderSchedule(items);
      return;
    }
    const nowTime  = (data.now?.start && data.now?.end)
      ? `${fmtTime(data.now.start)} – ${fmtTime(data.now.end)}` : '';
    const nextTime = data.next?.start ? `Starts ${fmtTime(data.next.start)}` : '';
    const nowSub   = data.now?.subtitle
      ? `<div class="gs-now-subtitle">${escHtml(data.now.subtitle)}</div>` : '';
    const nextSub  = data.next?.subtitle
      ? `<div class="gs-now-subtitle">${escHtml(data.next.subtitle)}</div>` : '';
    el.innerHTML = `
      <div class="gs-now-slot">
        <div class="gs-now-label now">Now</div>
        <div class="gs-now-title${data.now?.title ? '' : ' dim'}">${escHtml(data.now?.title || '—')}</div>
        ${nowSub}
        <div class="gs-now-time">${escHtml(nowTime)}</div>
      </div>
      <div class="gs-now-slot">
        <div class="gs-now-label">Next</div>
        <div class="gs-now-title dim">${escHtml(data.next?.title || '—')}</div>
        ${nextSub}
        <div class="gs-now-time">${escHtml(nextTime)}</div>
      </div>`;
  }

  // ── Render full suggestions HTML ─────────────────────────────────────────────

  function renderGracenoteSuggestions(ch, payload, previewData, opts) {
    const results    = Array.isArray(payload?.results) ? payload.results : [];
    const dvrMissing = !!payload?.dvr_missing;
    const currentId  = String(ch?.gracenote_id || '').trim();
    const gnSource   = ch?.gracenote_source || null;
    const csvSuggestion = ch?.csv_suggestion || null;

    // Channel's own now/next from scraper preview
    let channelNowHtml = '';
    const cur = previewData?.current_program;
    const nxt = previewData?.next_program;
    if (!opts?.omitNow && (cur?.title || nxt?.title)) {
      const curTime = (cur?.start_time && cur?.end_time)
        ? `${fmtTime(cur.start_time)} – ${fmtTime(cur.end_time)}` : '';
      const nxtTime = nxt?.start_time ? `Starts ${fmtTime(nxt.start_time)}` : '';
      channelNowHtml = `
        <div class="gs-channel-now">
          <div class="gs-channel-now-slot">
            <div class="gs-channel-now-label">Now Playing</div>
            <div class="gs-channel-now-title${cur?.title ? '' : ' dim'}">${escHtml(cur?.title || '—')}</div>
            ${fmtEpisode(cur)}
            <div class="gs-channel-now-time">${escHtml(curTime)}</div>
          </div>
          <div class="gs-channel-now-slot">
            <div class="gs-channel-now-label next">Up Next</div>
            <div class="gs-channel-now-title dim">${escHtml(nxt?.title || '—')}</div>
            ${fmtEpisode(nxt)}
            <div class="gs-channel-now-time">${escHtml(nxtTime)}</div>
          </div>
        </div>`;
    }

    // Current ID badge
    let currentLine = '';
    if (currentId) {
      const badgeMap = {
        manual: ['manual', 'manual',          'You set this Gracenote ID by hand.'],
        native: ['native', 'source-provided', 'Supplied by the source’s own metadata — not independently confirmed against a schedule. Spot-check it.'],
        csv:    ['csv',    'community map',    'Mapped in the community gracenote_map.csv — not independently verified.'],
      };
      const [cls, label, title] = badgeMap[gnSource] || [];
      const badge = cls
        ? `<span class="gs-source-badge ${escHtml(cls)}" title="${escHtml(title || '')}">${escHtml(label)}</span>` : '';
      currentLine = `<div class="gs-current-card">
          <div class="gs-current">Current Gracenote ID: <strong>${escHtml(currentId)}</strong>${badge}</div>
          <div class="gs-now-playing" id="gs-now-cur-${escHtml(currentId)}"><div class="gs-now-loading">Loading guide data…</div></div>
        </div>`;
    }

    // Community map section
    let communitySection = '';
    if (csvSuggestion?.tmsid) {
      const csvId = String(csvSuggestion.tmsid);
      const csvNotes = csvSuggestion.notes ? ` · ${escHtml(csvSuggestion.notes)}` : '';
      const alreadySet = currentId === csvId;
      communitySection = `
        <div class="gs-community-section">
          <div class="gs-community-label">Community Map</div>
          <div class="gs-community-item">
            <div class="gs-suggest-main">
              <div class="gs-suggest-station">${escHtml(csvId)}</div>
              <div class="gs-suggest-detail">Mapped in gracenote_map.csv${csvNotes}</div>
              <div class="gs-suggest-reasons">Not independently verified — confirm against Channels DVR or spot-check the schedule.</div>
              <div class="gs-now-playing" id="gs-now-csv-${escHtml(csvId)}">
                <div class="gs-now-loading">Loading guide data…</div>
              </div>
            </div>
            <div class="gs-suggest-actions">
              <span class="gs-source-badge csv">community map</span>
              <button class="btn-apply-gn"
                onclick="gsApplySuggestion(${Number(ch.id)}, '${escHtml(csvId)}', this)"
                ${alreadySet ? 'disabled' : ''}
              >${alreadySet ? 'Applied' : 'Apply'}</button>
            </div>
          </div>
        </div>`;
    }

    // DVR results section
    let dvrSection = '';
    if (dvrMissing) {
      dvrSection = `
        <div class="gs-dvr-label">Channels DVR</div>
        <div class="gs-no-dvr">Channels DVR URL is not configured — station search unavailable. Set it in Settings to enable ranked suggestions.</div>`;
    } else if (!results.length) {
      dvrSection = `
        <div class="gs-dvr-label">Channels DVR</div>
        <div class="gs-suggest-empty">No candidates came back from Channels DVR for this channel name.</div>`;
    } else {
      const items = results.map((item, idx) => {
        const reasons = Array.isArray(item.reasons) && item.reasons.length
          ? `<div class="gs-suggest-reasons">${escHtml(item.reasons.join(' · '))}</div>` : '';
        const bits = [
          item.affiliate || '', item.type || '', item.video || '',
          item.primary_language || '', item.call_sign || '',
        ].filter(Boolean);
        const stationId  = String(item.station_id || '');
        const alreadySet = currentId && currentId === stationId;
        return `
          <div class="gs-suggest-item">
            <div class="gs-suggest-main">
              <div class="gs-suggest-title">${escHtml(item.name || 'Unknown')}</div>
              <div class="gs-suggest-station">${escHtml(stationId)}</div>
              <div class="gs-suggest-detail">${escHtml(bits.join(' · ') || 'No extra station details')}</div>
              ${reasons}
              ${stationId ? `<div class="gs-now-playing" id="gs-now-dvr-${idx}-${escHtml(stationId)}"><div class="gs-now-loading">Loading guide data…</div></div>` : ''}
            </div>
            <div class="gs-suggest-actions">
              <span class="preview-conf ${escHtml(item.confidence || 'weak')}">${escHtml(item.confidence || 'weak')}</span>
              <button class="btn-apply-gn"
                onclick="gsApplySuggestion(${Number(ch.id)}, '${escHtml(stationId)}', this)"
                ${alreadySet ? 'disabled' : ''}
              >${alreadySet ? 'Applied' : 'Apply'}</button>
            </div>
          </div>`;
      }).join('');
      dvrSection = `
        <div class="gs-dvr-label">Channels DVR</div>
        <div class="gs-suggest-meta">Results come from your Channels DVR station search and are ranked locally, so the top row should usually be the useful one.</div>
        <div class="gs-suggest-meta">Guide data shown below is pulled from a third-party source (not Channels DVR) — use it as a helper to confirm the match, not as a guarantee.</div>
        <div class="gs-suggest-list">${items}</div>`;
    }

    return `
      <div class="gs-subsection">
        ${channelNowHtml}
        ${currentLine}
        ${communitySection}
        ${dvrSection}
      </div>`;
  }


  // ── Gracenote tab: the answer first, then every candidate station once ─────
  //
  // Candidates come from the channel's current ID, the community map and the
  // Channels DVR station search, often naming the same station two or three
  // times. Each station is listed once with all its tags, checked against the
  // channel's own coming programmes, and grouped by that verdict: stations with
  // the same schedule are the right network (SD/HD/regional feeds alike).

  const gn = { channelId: null, currentId: '', gnSource: null, stations: [], dvrMissing: false,
               mineCount: 0, isEvent: false, game: null, loaded: false, seq: 0 };

  function gnBuildStations(ch, data) {
    const byId = new Map();
    const get = sid => {
      sid = String(sid || '').trim();
      if (!sid) return null;
      if (!byId.has(sid)) byId.set(sid, { sid, name: '', callSign: '', bits: [], community: false, csvNotes: '',
        dvrRank: null, conf: null, reasons: [], hd: false, lookup: null });
      return byId.get(sid);
    };
    const cur = get(ch?.gracenote_id);
    const csv = ch?.csv_suggestion;
    if (csv?.tmsid) { const st = get(csv.tmsid); st.community = true; st.csvNotes = csv.notes || ''; }
    (Array.isArray(data?.results) ? data.results : []).forEach((r, i) => {
      const st = get(r.station_id);
      if (!st || st.dvrRank !== null) return;
      st.dvrRank = i; st.name = r.name || st.name; st.callSign = r.call_sign || st.callSign;
      st.conf = r.confidence || 'weak'; st.reasons = Array.isArray(r.reasons) ? r.reasons : [];
      st.bits = [r.type, r.video, r.primary_language].filter(Boolean);
      st.hd = /HD/i.test(r.video || '');
    });
    if (cur && !cur.name && csv?.tmsid === cur.sid && csv.notes) cur.name = csv.notes;
    return [...byId.values()];
  }

  function gnVerdict(st) {
    const v = st.lookup?.schedule?.verdict;
    if (v === 'same' || v === 'source') return 'same';
    if (v === 'similar') return 'similar';
    if (v === 'different' || v === 'mixed') return 'differ';
    return 'unknown';
  }

  // Best station to recommend among those with the channel's schedule: the
  // community map's pick, then HD, then Channels DVR's ranking.
  function gnRank(a, b) {
    const key = st => [st.sid === gn.currentId ? 0 : 1, st.community ? 0 : 1, st.hd ? 0 : 1,
                       st.dvrRank === null ? 99 : st.dvrRank];
    const ka = key(a), kb = key(b);
    for (let i = 0; i < ka.length; i++) if (ka[i] !== kb[i]) return ka[i] - kb[i];
    return 0;
  }

  function gnLabel(st) {
    const name = st.name || st.lookup?.call_sign || st.callSign || `Station ${st.sid}`;
    return `<strong>${escHtml(name)}</strong> <span class="gn-sid">${escHtml(st.sid)}</span>`;
  }

  function gnEvidence(st) {
    if (!gn.loaded && !st.lookup) return '<span class="gn-ev wait">Checking…</span>';
    const d = st.lookup;
    if (!d || !d.found) return `<span class="gn-ev none">${d && d.error === 'not_in_index' ? 'Not in the guide index' : 'No guide data to check'}</span>`;
    const sc = d.schedule;
    if (!sc) return gn.mineCount ? '<span class="gn-ev none">Its listings don\'t overlap this channel\'s yet</span>' : '';
    const sum = scheduleSummary(sc, true);
    let extra = '';
    // A one-slot verdict already quotes the programme.
    if ((sc.verdict === 'different' || sc.verdict === 'mixed') && sc.compared > 1 && sc.example && sc.example.theirs) {
      const w = fmtWhen(sc.example);
      extra = ` <span class="gn-ex">· ${w === 'now' ? 'now' : w} it shows ${quote(sc.example.theirs)}</span>`;
    }
    const m = /^([✓≠~≈=])\s*(.*)$/.exec(sum.text);
    const text = m ? `<b class="gn-sym">${m[1]}</b> ${m[2]}` : sum.text;
    return `<span class="gn-ev ${sum.cls}" title="${escHtml(sum.title || '')}">${text}</span>${extra}`;
  }

  function gnRow(st) {
    const inUse = st.sid === gn.currentId;
    const srcLabel = { manual: 'set by you', native: 'from the source', csv: 'from the community map' }[gn.gnSource] || '';
    const tags = [
      st.community ? `<span class="gn-tag csv" title="Mapped in the community gracenote_map.csv${st.csvNotes ? ` (${escHtml(st.csvNotes)})` : ''}">Community map</span>` : '',
      st.dvrRank !== null ? `<span class="gn-tag dvr" title="${escHtml([`Channels DVR station search: ${st.conf === 'high' ? 'strong' : st.conf} name match`, ...st.reasons].join(' · '))}">Channels DVR</span>` : '',
    ].join('');
    const sub = [st.callSign, ...st.bits].filter(Boolean).join(' · ');
    const items = (st.lookup?.upcoming || []).map(a => ({ title: a.title, subtitle: a.subtitle, start: a.start, stop: a.end }));
    return `<div class="gn-row${inUse ? ' in-use' : ''}" data-sid="${escHtml(st.sid)}">
        <div class="gn-row-main">
          <div class="gn-row-title">${gnLabel(st)}${tags}</div>
          <div class="gn-row-sub">${sub ? escHtml(sub) + ' · ' : ''}${gnEvidence(st)}${items.length
            ? ` <button type="button" class="gn-more" data-gn="sched">Schedule</button>` : ''}</div>
          ${items.length ? `<div class="gn-sched" hidden>${renderSchedule(items)}</div>` : ''}
        </div>
        <div class="gn-row-act">${inUse
          ? `<span class="gn-inuse" title="${escHtml(srcLabel ? `Current ID, ${srcLabel}` : 'Current ID')}">✓ In use</span>`
          : `<button class="btn-apply-gn${gn.loaded && gn.mineCount && gnVerdict(st) === 'differ' ? ' gn-quiet' : ''}" data-gn="use" data-sid="${escHtml(st.sid)}">Use</button>`}</div>
      </div>`;
  }

  function gnBanner(groups) {
    if (!gn.loaded) {
      return `<div class="gn-banner wait"><span class="gn-spin"></span>Checking ${gn.stations.length} station${gn.stations.length === 1 ? '' : 's'} against this channel's schedule…</div>`;
    }
    const cur = gn.stations.find(st => st.sid === gn.currentId);
    const best = groups.same.find(st => st.sid !== gn.currentId);
    const near = groups.similar.find(st => st.sid !== gn.currentId);
    const nearText = st => {
      const ex = st.lookup?.schedule?.example || {};
      return `${name(st)} (${escHtml(st.sid)}) has a ${quote(ex.theirs)} block ${fmtWhen(ex)}, but its guide doesn't name the programme`;
    };
    const useBtn = st => `<button class="btn-apply-gn" data-gn="use" data-sid="${escHtml(st.sid)}">Use ${escHtml(st.sid)}</button>`;
    const name = st => escHtml(st.name || st.lookup?.call_sign || st.callSign || st.sid);
    if (!gn.mineCount) {
      return `<div class="gn-banner info"><span class="gn-mark">i</span><div><strong>Nothing to compare against.</strong> This channel has no listings of its own yet, so pick by name, and open a station's schedule to check it.</div></div>`;
    }
    if (cur) {
      const v = cur.lookup?.schedule?.verdict;
      if (v === 'source') return `<div class="gn-banner info"><span class="gn-mark">i</span><div><strong>${escHtml(cur.sid)} (${name(cur)}) supplies this channel's listings,</strong> so it can't be checked against them. Other stations with the same schedule below confirm it's the right network.</div></div>`;
      if (gnVerdict(cur) === 'same') {
        const others = groups.same.length - 1;
        return `<div class="gn-banner ok"><span class="gn-mark">✓</span><div><strong>${escHtml(cur.sid)} (${name(cur)}) is the right station.</strong> It shows the same programmes as this channel${others ? `, like ${others} other station${others === 1 ? '' : 's'} below (other feeds of the same network)` : ''}.${gnEventNote()}</div></div>`;
      }
      if (gnVerdict(cur) === 'similar') {
        return `<div class="gn-banner info"><span class="gn-mark">i</span><div><strong>${escHtml(cur.sid)} (${name(cur)}) is likely right, but can't be confirmed:</strong> ${nearText(cur).replace(/^.*? has a/, 'its guide has a')}.${best
          ? ` ${name(best)} (${escHtml(best.sid)}) names this channel's programmes.` : ''}${gnEventNote()}</div>${best ? useBtn(best) : ''}</div>`;
      }
      if (gnVerdict(cur) === 'differ') {
        return `<div class="gn-banner warn"><span class="gn-mark">!</span><div><strong>${escHtml(cur.sid)} (${name(cur)}) doesn't match this channel's schedule.</strong> ${best
          ? `${name(best)} (${escHtml(best.sid)}) does.` : 'None of the other stations here do either: search Channels DVR under another name.'}</div>${best ? useBtn(best) : ''}</div>`;
      }
      return `<div class="gn-banner info"><span class="gn-mark">i</span><div><strong>${escHtml(cur.sid)} couldn't be checked:</strong> no guide data for it.${best ? ` ${name(best)} (${escHtml(best.sid)}) has this channel's schedule.` : ''}</div>${best ? useBtn(best) : ''}</div>`;
    }
    if (gn.isEvent) {
      const g = gn.game;
      const when = g?.start ? fmtWhen({ at: g.start, on_now: new Date(g.start) <= new Date() }) : '';
      const alt = best || near;
      const altText = !alt ? ''
        : best ? `${name(best)} (${escHtml(best.sid)}) also lists this event, if you'd rather use a station.`
        : `${name(near)} (${escHtml(near.sid)}) has a ${quote(near.lookup?.schedule?.example?.theirs)} block at the time, if you'd rather use a station.`;
      return `<div class="gn-banner ok"><span class="gn-mark">✓</span><div><strong>Keep the event listing.</strong> This is an event channel: its guide is the event itself${g?.title ? `, ${quote(g.title)} ${when}` : ''}, built by FastChannels with its sport and live details. It doesn't need a Gracenote ID.`
        + (alt ? `<span class="gn-evnote">${altText} A station replaces the event listing with the station's own guide.</span>` : '')
        + `</div>${alt ? useBtn(alt).replace('btn-apply-gn', 'btn-apply-gn gn-quiet') : ''}</div>`;
    }
    if (best) return `<div class="gn-banner ok"><span class="gn-mark">✓</span><div><strong>Suggested: ${name(best)} (${escHtml(best.sid)}).</strong> ${best.lookup.schedule.compared === 1
      ? `Its guide lists the same programme ${fmtWhen(best.lookup.schedule.example)}: ${quote(best.lookup.schedule.example.theirs_sub || best.lookup.schedule.example.theirs)}.`
      : 'It shows the same programmes as this channel.'}</div>${useBtn(best)}</div>`;
    if (near) return `<div class="gn-banner info"><span class="gn-mark">i</span><div><strong>Closest: ${name(near)} (${escHtml(near.sid)}).</strong> ${nearText(near)}, so it can't be confirmed.</div>${useBtn(near)}</div>`;
    return `<div class="gn-banner warn"><span class="gn-mark">!</span><div><strong>No station here has this channel's schedule.</strong> The closest names are below; search Channels DVR under another name if none is right.</div></div>`;
  }

  // An event channel's own listing is the game itself, built by FastChannels;
  // a Gracenote station replaces it with whatever the station's guide says.
  function gnEventNote() {
    return gn.isEvent
      ? ` <span class="gn-evnote">This is an event channel: without a Gracenote ID its listing is the event itself, built by FastChannels. The station replaces that with its own guide.</span>` : '';
  }

  function gnGroups() {
    const g = { same: [], similar: [], differ: [], unknown: [] };
    gn.stations.forEach(st => g[gn.loaded ? gnVerdict(st) : 'unknown'].push(st));
    // Within a group, more programmes matched first.
    const hits = st => -(st.lookup?.schedule?.matched || 0);
    Object.values(g).forEach(list => list.sort((a, b) => hits(a) - hits(b) || gnRank(a, b)));
    return g;
  }

  function gnRenderPane() {
    const g = gnGroups();
    const section = (title, note, list) => list.length ? `<div class="gn-group">
        <div class="gn-group-head">${title}${note ? `<span>${note}</span>` : ''}</div>
        ${list.map(gnRow).join('')}</div>` : '';
    let list;
    if (!gn.stations.length) {
      list = `<div class="gs-suggest-empty">${gn.dvrMissing
        ? 'Channels DVR isn\'t set up, so there\'s no station search. Set its URL in Settings to get suggestions.'
        : 'No stations came back for this channel\'s name.'}</div>`;
    } else if (!gn.loaded || !gn.mineCount) {
      list = section(gn.loaded ? 'Stations' : 'Candidates', '', g.unknown.concat(g.same, g.similar, g.differ));
    } else {
      list = section('Same schedule as this channel', g.same.length > 1 ? 'Any of these works; they\'re feeds of the same network.' : '', g.same)
        + section('Same sport, programme not named', 'Their guide has a block of the right kind at the time, without naming it.', g.similar)
        + section('Different schedule', 'Similar name, different programmes.', g.differ)
        + section('Couldn\'t check', '', g.unknown);
    }
    return `${gnBanner(g)}${list}
      <p class="gn-foot">Stations from ${gn.dvrMissing ? 'the community map' : 'your Channels DVR station search and the community map'}. Schedules come from Gracenote's listings: a strong hint, not a guarantee.</p>`;
  }

  function gnRefresh() {
    const pane = document.getElementById('gs-pane-gn');
    if (pane) pane.innerHTML = gnRenderPane();
  }

  async function gnLoad(channelId) {
    const seq = ++gn.seq;
    await Promise.allSettled(gn.stations.map(async st => {
      const ctl = new AbortController();
      const timer = setTimeout(() => ctl.abort(), 15000);
      try {
        const r = await fetch(`/api/stations/${encodeURIComponent(st.sid)}/now-playing?channel=${Number(channelId)}`, { signal: ctl.signal });
        st.lookup = await r.json();
      } catch { st.lookup = { found: false, error: 'unavailable' }; }
      finally { clearTimeout(timer); }
    }));
    if (seq !== gn.seq) return;
    gn.loaded = true;
    gnRefresh();
  }

  async function gnUse(sid, btn) {
    const orig = btn.textContent;
    btn.disabled = true; btn.textContent = 'Saving…';
    try {
      const r = await fetch(`/api/channels/${gn.channelId}`, {
        method: 'PATCH', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ gracenote_id: sid, gracenote_mode: 'manual' }),
      });
      const body = await r.json().catch(() => ({}));
      if (!r.ok) throw new Error(body.error || `HTTP ${r.status}`);
      gn.currentId = sid; gn.gnSource = 'manual';
      gnRefresh();
      if (global._gsOnApplied) global._gsOnApplied(gn.channelId, sid);
    } catch (e) {
      btn.disabled = false; btn.textContent = orig;
      alert(`Couldn't apply: ${e.message}`);
    }
  }

  // ── XMLTV guides tab (custom playlists' additional guides) ─────────────────
  //
  // A playlist channel can take its listings from one of its playlist's
  // additional XMLTV guides instead of the playlist's own. This tab ranks that
  // guide's channels by name, previews what each is showing, and checks it
  // against what the channel itself is showing now.

  const XG_STYLE = `
    .gs-tabs { display: flex; gap: 0.25rem; margin: 0.9rem 0 0.2rem; border-bottom: 1px solid var(--border); }
    .gs-tab { background: none; border: none; border-bottom: 2px solid transparent; color: var(--text-soft);
      padding: 0.45rem 0.8rem; font-size: 0.85rem; font-weight: 600; cursor: pointer; margin-bottom: -1px;
      display: inline-flex; align-items: center; gap: 0.4rem; }
    .gs-tab:hover { color: var(--text); }
    .gs-tab.active { color: var(--accent-soft); border-bottom-color: var(--accent-soft); }
    .gs-tab-pill { font-size: 0.66rem; font-weight: 700; padding: 0.05rem 0.4rem; border-radius: 999px;
      background: var(--accent-bg); color: var(--accent-soft); }
    .gs-tab-pill.on { background: var(--success-bg-2); color: var(--success-soft); }
    .gs-tab-pill.warn { background: var(--warning-bg-2); color: var(--warning-soft); }
    /* Gracenote tab */
    .gn-banner { display: flex; align-items: flex-start; gap: 0.7rem; border-radius: 10px; padding: 0.75rem 0.9rem; margin: 0.9rem 0 0.4rem;
      font-size: 0.84rem; line-height: 1.5; color: var(--text-soft); border: 1px solid var(--border); background: var(--bg); }
    .gn-banner > div { flex: 1; min-width: 0; }
    .gn-banner strong { color: var(--text); font-weight: 650; }
    .gn-banner .btn-apply-gn { align-self: center; }
    .gn-mark { flex: none; width: 1.3rem; height: 1.3rem; border-radius: 50%; display: grid; place-items: center; margin-top: 0.05rem;
      font-size: 0.72rem; font-weight: 800; border: 1.5px solid currentColor; }
    .gn-banner.ok .gn-mark { color: var(--success-soft); }
    .gn-banner.warn .gn-mark { color: var(--warning-soft); }
    .gn-banner.info .gn-mark { color: var(--accent-soft); }
    .gn-banner.warn { border-color: color-mix(in srgb, var(--warning-soft) 35%, var(--border)); }
    .gn-banner.wait { color: var(--text-soft); align-items: center; }
    .gn-spin { width: 0.9rem; height: 0.9rem; border-radius: 50%; border: 2px solid var(--border); border-top-color: var(--accent-soft);
      animation: gn-spin 0.8s linear infinite; flex: none; }
    @keyframes gn-spin { to { transform: rotate(360deg); } }
    .gn-group { margin-top: 1.1rem; }
    .gn-group-head { font-size: 0.7rem; font-weight: 700; letter-spacing: 0.07em; text-transform: uppercase; color: var(--text-soft);
      margin-bottom: 0.4rem; display: flex; align-items: baseline; gap: 0.6rem; flex-wrap: wrap; }
    .gn-group-head span { text-transform: none; letter-spacing: 0; font-weight: 400; color: var(--text-muted); font-size: 0.74rem; }
    .gn-row { display: flex; align-items: center; gap: 0.8rem; padding: 0.6rem 0.75rem; border: 1px solid var(--border);
      background: var(--bg); border-radius: 8px; }
    .gn-row + .gn-row { margin-top: 0.35rem; }
    .gn-row.in-use { box-shadow: inset 3px 0 0 color-mix(in srgb, var(--success) 70%, transparent); }
    .gn-row-main { flex: 1; min-width: 0; }
    .gn-row-title { display: flex; align-items: center; flex-wrap: wrap; gap: 0.35rem 0.45rem; font-size: 0.88rem; color: var(--text); }
    .gn-sid { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.76rem; color: var(--accent-soft); }
    .gn-tag { font-size: 0.66rem; font-weight: 700; padding: 0.05rem 0.42rem; border-radius: 999px; cursor: help; white-space: nowrap;
      border: 1px solid var(--border); color: var(--text-soft); }
    .gn-tag { font-weight: 600; background: transparent; }
    .gn-row-sub { font-size: 0.75rem; color: var(--text-muted); margin-top: 0.2rem; line-height: 1.45; }
    .gn-ev { font-weight: 600; }
    .gn-ex { color: var(--text-muted); }
    .gn-ev { color: var(--text-subtle); }
    .gn-sym { font-weight: 800; }
    .gn-ev.same .gn-sym { color: var(--success-soft); }
    .gn-ev.different .gn-sym, .gn-ev.mixed .gn-sym { color: var(--warning-soft); }
    .gn-ev.mixed, .gn-ev.similar { color: var(--text-soft); }
    .gn-ev.none, .gn-ev.wait { color: var(--text-dim); font-weight: 400; font-style: italic; }
    .gn-more { background: none; border: none; padding: 0; margin-left: 0.3rem; color: var(--accent-soft); font-size: 0.74rem; cursor: pointer; }
    .gn-more::after { content: " ▸"; }
    .gn-more.open::after { content: " ▾"; }
    .gn-more:hover { text-decoration: underline; }
    .gn-sched .xg-sched { margin-top: 0.4rem; }
    .gn-row-act { flex: none; }
    .gn-row .btn-apply-gn { background: transparent; color: var(--accent-soft); border: 1px solid color-mix(in srgb, var(--accent-soft) 45%, var(--border)); }
    .gn-row .btn-apply-gn:hover { background: color-mix(in srgb, var(--accent-bg) 60%, transparent); color: var(--text); }
    .gn-row .btn-apply-gn.gn-quiet, .gn-banner .btn-apply-gn.gn-quiet { color: var(--text-soft); background: transparent; border: 1px solid var(--border); }
    .gn-row .btn-apply-gn.gn-quiet:hover, .gn-banner .btn-apply-gn.gn-quiet:hover { background: transparent; color: var(--text); border-color: var(--text-muted); }
    .gn-inuse { cursor: help; font-size: 0.74rem; font-weight: 700; color: var(--text-soft); white-space: nowrap; }
    .gn-evnote { display: block; margin-top: 0.3rem; color: var(--text-muted); font-size: 0.78rem; }
    .gn-foot { color: var(--text-dim); font-size: 0.72rem; line-height: 1.45; margin: 1rem 0 0; }
    .xg-flow { display: flex; align-items: center; gap: 0.6rem; flex-wrap: wrap; margin: 0.9rem 0 0.3rem;
      background: var(--bg); border: 1px solid var(--border); border-radius: 10px; padding: 0.7rem 0.85rem; }
    .xg-flow-label { color: var(--text-soft); font-size: 0.72rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.06em; width: 100%; }
    .xg-node { display: flex; flex-direction: column; min-width: 0; padding: 0.4rem 0.65rem; border-radius: 8px;
      border: 1px solid var(--border); background: var(--surface); }
    .xg-node.active { border-color: var(--success-border, var(--success-bg-2)); background: color-mix(in srgb, var(--success-bg) 60%, var(--surface)); }
    .xg-node.warn { border-color: var(--warning-bg-2); background: color-mix(in srgb, var(--warning-bg) 55%, var(--surface)); }
    .xg-node-k { color: var(--text-soft); font-size: 0.68rem; text-transform: uppercase; letter-spacing: 0.05em; }
    .xg-node-v { color: var(--text); font-size: 0.86rem; font-weight: 600; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .xg-arrow { color: var(--text-dim); font-size: 1.1rem; }
    .xg-flow-actions { margin-left: auto; display: flex; gap: 0.4rem; align-items: center; }
    .xg-note { color: var(--text-soft); font-size: 0.78rem; line-height: 1.45; margin: 0.45rem 0 0; }
    .xg-note.warn { color: var(--warning-soft); }
    .xg-scopes { display: flex; flex-wrap: wrap; gap: 0.35rem; margin: -0.25rem 0 0.75rem; }
    .xg-scope { background: transparent; color: var(--text-soft); border: 1px solid var(--border); border-radius: 999px;
      padding: 0.22rem 0.7rem; font: inherit; font-size: 0.76rem; cursor: pointer; }
    .xg-scope span { color: var(--text-dim); font-size: 0.7rem; }
    .xg-scope:hover { border-color: var(--accent-soft); color: var(--text); }
    .xg-scope.on { background: color-mix(in srgb, var(--accent) 16%, transparent); border-color: var(--accent-soft); color: var(--text); font-weight: 600; }
    .xg-scope.on span { color: var(--text-soft); }
    .xg-main-tag, .xg-own { font-size: 0.66rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; border-radius: 4px; padding: 0.05rem 0.35rem; vertical-align: 1px; }
    .xg-main-tag { color: var(--text-soft); border: 1px solid var(--border); }
    .xg-own { color: var(--accent-soft); border: 1px solid color-mix(in srgb, var(--accent) 40%, transparent); }
    .xg-search { display: flex; align-items: center; gap: 0.5rem; margin: 0.9rem 0 0.6rem; position: relative; }
    .xg-search input { flex: 1; background: var(--bg); color: var(--text); border: 1px solid var(--border); border-radius: 8px;
      padding: 0.5rem 0.7rem 0.5rem 2rem; font-size: 0.85rem; }
    .xg-search input:focus { outline: none; border-color: var(--accent-soft); }
    .xg-search::before { content: "⌕"; position: absolute; left: 0.65rem; color: var(--text-dim); font-size: 1rem; }
    .xg-airing { display: inline-flex; align-items: center; gap: 0.3rem; font-size: 0.72rem; font-weight: 600;
      padding: 0.12rem 0.5rem; border-radius: 999px; margin-top: 0.35rem; }
    .xg-airing.same { background: var(--success-bg-2); color: var(--success-soft); }
    .xg-airing.different { background: color-mix(in srgb, var(--warning-bg) 70%, var(--surface)); color: var(--warning-soft); }
    .xg-airing.mixed { background: var(--surface); color: var(--text-soft); border: 1px solid var(--border); }
    .xg-airing.similar { background: color-mix(in srgb, var(--accent-bg) 80%, var(--surface)); color: var(--accent-soft); }
    /* The channel's own coming programmes, above the tabs: what every candidate is compared with. */
    .gs-now-playing.gs-now-sched { display: block; }
    .gs-now-playing.gs-now-sched .xg-airing { margin-top: 0; margin-bottom: 0.1rem; }
    .gs-current-card { background: var(--bg); border: 1px solid var(--border); border-radius: 8px; padding: 0.7rem 0.9rem; margin: 0.75rem 0 0.2rem; }
    .gs-current-card .gs-current { margin: 0; }
    .gs-mine { margin-top: 0.85rem; border: 1px solid var(--border); border-radius: 10px; background: var(--bg); padding: 0.65rem 0.85rem 0.7rem; }
    .gs-mine-head { display: flex; align-items: baseline; gap: 0.5rem; margin-bottom: 0.4rem; }
    .gs-mine-label { color: var(--text-soft); font-size: 0.68rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.06em; }
    .gs-mine-src { color: var(--text-muted); font-size: 0.72rem; margin-left: auto; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .gs-mine-rows { display: grid; grid-template-columns: auto minmax(0, 1fr); column-gap: 0.8rem; row-gap: 0.28rem; align-items: baseline; }
    .gs-mine-t { color: var(--text-muted); font-size: 0.74rem; white-space: nowrap; font-variant-numeric: tabular-nums; }
    .gs-mine-p { color: var(--text-subtle); font-size: 0.82rem; min-width: 0; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .gs-mine-p .sub { color: var(--text-muted); }
    .gs-mine-t.now { color: var(--success-soft); font-weight: 700; }
    .gs-mine-p.now { color: var(--text); font-weight: 600; }
    .gs-mine-left { color: var(--text-muted); font-weight: 400; font-size: 0.72rem; margin-left: 0.4rem; }
    .gs-mine-bar { grid-column: 2; height: 3px; border-radius: 999px; background: var(--surface); overflow: hidden; margin: -0.05rem 0 0.15rem; }
    .gs-mine-bar i { display: block; height: 100%; background: var(--success); border-radius: inherit; }
    .gs-mine-empty { color: var(--text-muted); font-size: 0.8rem; }
    .xg-sched { margin-top: 0.5rem; display: grid; grid-template-columns: auto 1fr; column-gap: 0.65rem; row-gap: 0.2rem;
      border-top: 1px solid var(--surface); padding-top: 0.45rem; }
    .xg-sched-t { color: var(--text-muted); font-size: 0.72rem; white-space: nowrap; font-variant-numeric: tabular-nums; }
    .xg-sched-p { color: var(--text-subtle); font-size: 0.77rem; min-width: 0; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .xg-sched-p .sub { color: var(--text-muted); }
    .xg-sched-t.now, .xg-sched-p.now { color: var(--accent-soft); font-weight: 600; }
    .xg-sched-p.now .sub { color: var(--accent-soft); font-weight: 400; opacity: 0.85; }
    .xg-empty-sched { color: var(--text-dim); font-size: 0.75rem; margin-top: 0.45rem; }
    .xg-inuse { font-size: 0.72rem; font-weight: 700; color: var(--success-soft); }
    .xg-link { background: none; border: none; color: var(--accent-soft); cursor: pointer; font-size: 0.8rem; padding: 0; }
    .xg-link:hover { text-decoration: underline; }
    .xg-btn-ghost { background: var(--surface); color: var(--text-subtle); border: 1px solid var(--border);
      padding: 0.28rem 0.6rem; border-radius: 5px; cursor: pointer; font-size: 0.75rem; font-weight: 600; }
    .xg-btn-ghost:hover { border-color: var(--text-muted); color: var(--text); }
    .xg-btn-ghost:disabled { opacity: 0.5; cursor: not-allowed; }
    .xg-bulk-intro { color: var(--text-soft); font-size: 0.8rem; line-height: 1.5; margin: 0.6rem 0 0.8rem; }
    .xg-bulk-tools { display: flex; gap: 0.8rem; align-items: center; margin-bottom: 0.5rem; font-size: 0.78rem; color: var(--text-soft); }
    .xg-bulk-list { display: flex; flex-direction: column; gap: 0.4rem; }
    .xg-bulk-row { display: grid; grid-template-columns: auto minmax(0, 1fr) auto minmax(0, 1fr); gap: 0.6rem; align-items: center;
      background: var(--bg); border: 1px solid var(--border); border-radius: 8px; padding: 0.55rem 0.7rem; cursor: pointer; }
    .xg-bulk-row.done { opacity: 0.65; cursor: default; }
    .xg-bulk-row:has(input:checked) { border-color: var(--accent-soft); }
    .xg-bulk-name { color: var(--text); font-size: 0.84rem; font-weight: 600; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .xg-bulk-sub { color: var(--text-muted); font-size: 0.72rem; margin-top: 0.1rem; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .xg-bulk-sub .ok { color: var(--success-soft); } .xg-bulk-sub .bad { color: var(--warning-soft); }
    .xg-gn { font-size: 0.64rem; font-weight: 700; padding: 0.04rem 0.35rem; border-radius: 4px; margin-left: 0.35rem;
      background: var(--accent-bg); color: var(--accent-soft); vertical-align: middle; }
    .xg-footer { display: flex; justify-content: space-between; align-items: center; gap: 0.6rem; margin-top: 1rem; flex-wrap: wrap; }
    .xg-toast { background: var(--success-bg-2); color: var(--success-soft); border-radius: 8px; padding: 0.6rem 0.8rem;
      font-size: 0.8rem; margin-top: 0.8rem; line-height: 1.45; }
    .xg-hint { background: var(--bg); border: 1px dashed var(--border); border-radius: 10px; padding: 1rem 1.1rem; margin-top: 0.9rem;
      color: var(--text-soft); font-size: 0.83rem; line-height: 1.55; }
    .xg-hint strong { color: var(--text); }
    .xg-hint ol { margin: 0.5rem 0 0 1.1rem; padding: 0; }
    #gs-suggest-modal .preview-actions .btn-cancel-modal { background: var(--surface); color: var(--text-subtle);
      border: 1px solid var(--border); border-radius: 6px; padding: 0.4rem 1rem; font-size: 0.85rem; cursor: pointer; }
    #gs-suggest-modal .preview-actions .btn-cancel-modal:hover { border-color: var(--text-muted); color: var(--text); }
    @media (max-width: 640px) {
      .xg-bulk-row { grid-template-columns: auto minmax(0, 1fr); }
      .xg-bulk-row .xg-arrow { display: none; }
      .xg-bulk-row > :last-child { grid-column: 2; }
      .xg-flow-actions { margin-left: 0; width: 100%; }
    }`;

  function xgInjectStyles() {
    if (document.getElementById('xg-styles')) return;
    const el = document.createElement('style');
    el.id = 'xg-styles';
    el.textContent = XG_STYLE;
    document.head.appendChild(el);
  }

  const xg = { channelId: null, data: null, gn: null, preview: null, opts: null, searchTimer: null, seq: 0 };

  function sameDay(a, b) { return a.toDateString() === b.toDateString(); }

  function fmtClock(d) { return d.toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' }); }

  function fmtSlot(p, now) {
    const start = new Date(p.start);
    const stop = p.stop ? new Date(p.stop) : null;
    const day = sameDay(start, now) ? '' : start.toLocaleDateString([], { weekday: 'short' }) + ' ';
    return day + fmtClock(start) + (stop ? ' – ' + fmtClock(stop) : '');
  }

  function renderSchedule(upcoming) {
    const now = new Date();
    const items = (upcoming || []).filter(p => !p.stop || new Date(p.stop) > now).slice(0, 4);
    if (!items.length) return '<div class="xg-empty-sched">No upcoming listings in this guide at the last import.</div>';
    return '<div class="xg-sched">' + items.map(p => {
      const isNow = new Date(p.start) <= now && (!p.stop || new Date(p.stop) > now);
      const sub = p.subtitle ? ` <span class="sub">— ${escHtml(p.subtitle)}</span>` : '';
      return `<div class="xg-sched-t${isNow ? ' now' : ''}">${isNow ? 'On now' : escHtml(fmtSlot(p, now))}</div>` +
             `<div class="xg-sched-p${isNow ? ' now' : ''}" title="${escHtml(p.title + (p.subtitle ? ' — ' + p.subtitle : ''))}">${escHtml(p.title)}${sub}</div>`;
    }).join('') + '</div>';
  }

  // "now", "at 7:00 PM", "Tue 7:00 PM": when a compared slot is.
  function fmtWhen(ex) {
    if (!ex) return '';
    if (ex.on_now) return 'now';
    const d = new Date(ex.at), now = new Date();
    return sameDay(d, now) ? `at ${fmtClock(d)}` : `${d.toLocaleDateString([], { weekday: 'short' })} ${fmtClock(d)}`;
  }

  function quote(t) { return `“${escHtml(t || '')}”`; }

  // What comparing this channel's coming programmes with a guide channel's
  // found (app/guide_match.py schedule_check), as {cls, text, title}.
  function scheduleSummary(sc, short) {
    if (!sc) return null;
    const ex = sc.example || {};
    const when = fmtWhen(ex);
    const n = `${sc.matched} of the next ${sc.compared}`;
    const detail = ex.mine ? `This channel ${when === 'now' ? 'now' : when}: ${quote(ex.mine)} · this guide channel: ${quote(ex.theirs)}` : '';
    switch (sc.verdict) {
      case 'same':
        return { cls: 'same', title: detail,
          text: sc.compared === 1 ? `✓ Same programme ${when}` : (short ? `✓ same schedule (${sc.matched}/${sc.compared})` : `✓ Same schedule: ${n} programmes match`) };
      case 'mixed':
        return { cls: 'mixed', title: 'Some programmes line up and some don\'t: a related feed, or a coincidence.',
          text: short ? `~ ${sc.matched}/${sc.compared} match` : `~ Only ${n} programmes match` };
      case 'similar':
        return { cls: 'similar', title: `The guide channel's listing doesn't name the game, but it's the same kind of programme. ${detail}`,
          text: `≈ Shows ${quote(ex.theirs)} ${when}` };
      case 'source':
        return { cls: 'mixed', title: 'This channel\'s listings are filled from this Gracenote station, so they always match it. That confirms where they come from, not that the station is right.',
          text: short ? '= listings from this station' : '= This channel\'s listings come from this station' };
      default:
        return { cls: 'different', title: detail,
          text: sc.compared === 1
            ? `≠ ${when === 'now' ? 'Now' : when.charAt(0).toUpperCase() + when.slice(1)} it shows ${quote(ex.theirs)}`
            : (short ? '≠ different schedule' : `≠ Different schedule: none of the next ${sc.compared} programmes match`) };
    }
  }

  // A name match whose schedule doesn't argue against it: the same schedule,
  // or nothing to compare. "Only some match" is not good enough to recommend.
  function scheduleOk(s) {
    const v = s && s.schedule && s.schedule.verdict;
    return !v || v === 'same' || v === 'similar';
  }

  function airingBadge(sc) {
    const sum = scheduleSummary(sc);
    return sum ? `<div class="xg-airing ${sum.cls}" title="${escHtml(sum.title)}">${sum.text}</div>` : '';
  }

  // The channel's own next programmes, shown above the tabs so every
  // candidate on either tab can be read against it.
  function renderChannelSchedule(preview, sourceLabel) {
    let items = Array.isArray(preview?.upcoming) ? preview.upcoming : [];
    if (!items.length) {
      items = [preview?.current_program, preview?.next_program].filter(p => p && p.title)
        .map(p => ({ title: p.title, subtitle: p.episode_title, start: p.start_time, stop: p.end_time }));
    }
    const now = new Date();
    items = items.filter(p => !p.stop || new Date(p.stop) > now).slice(0, 4);
    const head = `<div class="gs-mine-head"><span class="gs-mine-label">This channel · coming up</span>${
      sourceLabel ? `<span class="gs-mine-src">${escHtml(sourceLabel)}</span>` : ''}</div>`;
    if (!items.length) return `<div class="gs-mine">${head}<div class="gs-mine-empty">No listings for the next 48 hours.</div></div>`;
    const nothingNow = !items.some(p => new Date(p.start) <= now);
    const span = mins => mins < 60 ? `${mins}m` : `${Math.floor(mins / 60)}h${mins % 60 ? ` ${mins % 60}m` : ''}`;
    const rows = items.map((p, i) => {
      const start = new Date(p.start), stop = p.stop ? new Date(p.stop) : null;
      const isNow = start <= now && (!stop || stop > now);
      const sub = p.subtitle ? ` <span class="sub">— ${escHtml(p.subtitle)}</span>` : '';
      let left = '', bar = '';
      // Nothing on yet (an event before its game): say how soon the first one starts.
      if (nothingNow && i === 0) left = `<span class="gs-mine-left">starts in ${span(Math.max(1, Math.round((start - now) / 60000)))}</span>`;
      if (isNow && stop) {
        const mins = Math.max(1, Math.round((stop - now) / 60000));
        left = `<span class="gs-mine-left">${span(mins)} left</span>`;
        const pct = Math.min(100, Math.max(0, (now - start) / (stop - start) * 100));
        bar = `<div class="gs-mine-bar"><i style="width:${pct.toFixed(0)}%"></i></div>`;
      }
      return `<div class="gs-mine-t${isNow ? ' now' : ''}">${isNow ? 'On now' : escHtml(fmtSlot(p, now))}</div>` +
             `<div class="gs-mine-p${isNow ? ' now' : ''}" title="${escHtml(p.title + (p.subtitle ? ' — ' + p.subtitle : ''))}">${escHtml(p.title)}${sub}${left}</div>` + (bar ? `<span></span>${bar}` : '');
    }).join('');
    return `<div class="gs-mine">${head}<div class="gs-mine-rows">${rows}</div></div>`;
  }

  function confPill(conf) {
    // .high/.medium/.weak are the pill colours the admin pages define.
    const cls = { strong: 'high', likely: 'medium' }[conf] || 'weak';
    return `<span class="preview-conf ${escHtml(cls)}">${escHtml(conf || 'weak')}</span>`;
  }

  function guideCountLabel(guides, only) {
    const imported = guides.filter(g => g.imported && (only == null || g.index === only));
    const total = imported.reduce((n, g) => n + g.channel_count, 0);
    const where = imported.length === 1 ? imported[0].label : `${imported.length} guides`;
    return `Search ${total} channel${total === 1 ? '' : 's'} in ${where}…`;
  }

  // Which guides to search: all, or one. The playlist's own guide is one of
  // them, for a channel whose tvg-id points at the wrong channel (or none).
  function renderGuideScope(d) {
    const imported = d.guides.filter(g => g.imported);
    if (imported.length < 2) return '';
    const chip = (idx, label, sub) => `<button class="xg-scope${d.guide === idx ? ' on' : ''}" data-xg="scope" data-guide="${idx === null ? '' : idx}">${escHtml(label)}${sub ? ` <span>${escHtml(sub)}</span>` : ''}</button>`;
    return `<div class="xg-scopes" role="group" aria-label="Guides to search">
        ${chip(null, 'All guides', '')}
        ${imported.map(g => chip(g.index, g.label, g.main ? 'playlist guide' : `${g.channel_count} ch`)).join('')}
      </div>`;
  }

  function renderFlow(d) {
    const cur = d.current;
    const mainLabel = d.main_guide ? `Playlist guide · ${d.main_guide}` : 'Playlist guide (none set)';
    const ownId = d.channel.guide_key;
    let from, note = '';
    if (cur) {
      const warn = cur.found === false;
      from = `<div class="xg-node ${warn ? 'warn' : 'active'}">
          <span class="xg-node-k">${cur.main ? 'Playlist guide · ' : ''}${escHtml(cur.guide_label)} · id ${escHtml(cur.id)}</span>
          <span class="xg-node-v">${warn ? '⚠ ' : ''}${escHtml(cur.name)}</span></div>`;
      if (warn) note = `<p class="xg-note warn">This guide had no listings for id <strong>${escHtml(cur.id)}</strong> at the last import, so the channel shows placeholder blocks. Pick another channel below, or switch back to ${ownId ? 'its own tvg-id' : 'the playlist guide'}.</p>`;
      else if (cur.main) note = `<p class="xg-note">Listings come from the playlist's own guide, but from channel <strong>${escHtml(cur.id)}</strong> instead of ${ownId ? `its tvg-id <strong>${escHtml(ownId)}</strong>` : 'matching it by name'}.</p>`;
    } else {
      from = `<div class="xg-node active"><span class="xg-node-k">Main guide${ownId ? ` · tvg-id ${escHtml(ownId)}` : ' · by name'}</span><span class="xg-node-v">${escHtml(mainLabel)}</span></div>`;
    }
    const back = cur ? `<button class="xg-btn-ghost" data-xg="use-main">${cur.main && ownId ? `Use its tvg-id (${escHtml(ownId)}) instead` : 'Use the playlist guide instead'}</button>` : '';
    const gn = d.channel.gracenote_id
      ? `<p class="xg-note">This channel also has Gracenote ID <strong>${escHtml(d.channel.gracenote_id)}</strong>. Your Gracenote playlist keeps using that; this choice sets the listings in FastChannels' own guide.</p>` : '';
    const ev = d.channel.is_event
      ? `<p class="xg-note">${cur
          ? 'This is an event channel using a guide you picked, so it shows that channel\'s whole schedule instead of the game listing. Switch back to the playlist guide to get the game listing again.'
          : `This is an event channel: its guide entry is the game itself, marked live, with its sport and league. Picking a guide replaces that with the guide channel's whole schedule${d.channel.network ? `. Matches below are for <strong>${escHtml(d.channel.network)}</strong>, the network it airs on` : ''}.`}</p>` : '';
    return `<div class="xg-flow">
        <span class="xg-flow-label">Where this channel's listings come from</span>
        ${from}<span class="xg-arrow">→</span>
        <div class="xg-node"><span class="xg-node-k">Channel</span><span class="xg-node-v">${escHtml(d.channel.name)}</span></div>
        <div class="xg-flow-actions">${back}</div>
      </div>${note}${ev}${gn}`;
  }

  function renderSuggestionCards(d) {
    let list = d.suggestions || [];
    let lead = '';
    if (!d.query) {
      // Weak name matches are only worth showing when nothing better exists,
      // and then as a hint rather than a recommendation.
      const good = list.filter(s => s.confidence !== 'weak' || s.current);
      if (good.length) list = good;
      else if (list.length) lead = `<div class="gs-suggest-empty" style="margin-bottom:0.7rem">No channel in these guides has a name like this one. The closest names are below, but they're probably different channels: search above if you know what it's called there.</div>`;
    }
    if (!list.length) {
      const where = d.guides.filter(g => g.imported && (d.guide == null || g.index === d.guide)).map(g => g.label).join(', ');
      return `<div class="gs-suggest-empty">${d.query
        ? `Nothing in ${escHtml(where)} matches “${escHtml(d.query)}”.`
        : `No channel in ${escHtml(where)} has a name like this one. Search for it above.`}</div>`;
    }
    return lead + '<div class="gs-suggest-list">' + list.map(s => `
      <div class="gs-suggest-item">
        <div class="gs-suggest-main">
          <div class="gs-suggest-title">${escHtml(s.name)}</div>
          <div class="gs-suggest-station">${s.main ? '<span class="xg-main-tag">playlist guide</span> ' : ''}${escHtml(s.guide_label)} · id ${escHtml(s.id)}${s.own ? ' <span class="xg-own">its tvg-id</span>' : ''}</div>
          ${s.reasons && s.reasons.length ? `<div class="gs-suggest-reasons">${escHtml(s.reasons.join(' · '))}</div>` : ''}
          ${airingBadge(s.schedule)}
          ${s.has_programmes ? renderSchedule(s.upcoming) : '<div class="xg-empty-sched">This guide lists the channel but has no programmes for it.</div>'}
        </div>
        <div class="gs-suggest-actions">
          ${d.query ? '' : confPill(s.confidence)}
          ${s.current
            ? '<span class="xg-inuse">✓ In use</span>'
            : `<button class="btn-apply-gn" data-xg="use" data-guide="${Number(s.guide)}" data-id="${escHtml(s.id)}">${s.own ? 'Use its tvg-id' : s.main ? 'Use this channel' : 'Use this guide'}</button>`}
        </div>
      </div>`).join('') + '</div>';
  }

  function renderGuideTab(d) {
    if (!d.guides.length) {
      return `<div class="xg-hint">
          <strong>Take this channel's listings from another XMLTV guide.</strong><br>
          If its playlist guide is thin or missing, add a fuller guide to the playlist and point this channel at it:
          <ol><li>Open <a href="/admin/sources" class="xg-link">Sources</a> and edit the <strong>${escHtml(d.channel.source_label)}</strong> playlist.</li>
          <li>Add the guide's URL under <strong>Additional guides</strong> and save.</li>
          <li>After the next import, come back here and pick the matching channel.</li></ol>
        </div>`;
    }
    if (!d.guides.some(g => g.imported)) {
      const names = d.guides.map(g => g.label).join(', ');
      return `<div class="xg-hint">
          <strong>${escHtml(names)}</strong> hasn't been read yet. It's read on the playlist's next import, then its channels show up here.
          <div style="margin-top:0.7rem"><button class="btn-apply-gn" data-xg="import" data-source="${Number(d.channel.source_id)}">Import ${escHtml(d.channel.source_label)} now</button></div>
        </div>`;
    }
    const pending = d.guides.filter(g => !g.imported).map(g => g.label);
    return `
      ${renderFlow(d)}
      <div class="xg-search"><input type="search" id="xg-q" autocomplete="off" spellcheck="false"
        placeholder="${escHtml(guideCountLabel(d.guides, d.guide))}" value="${escHtml(d.query || '')}"></div>
      ${renderGuideScope(d)}
      ${pending.length ? `<p class="xg-note">Not read yet: ${escHtml(pending.join(', '))}. Its channels appear after the next import.</p>` : ''}
      <div class="gs-dvr-label" style="margin-top:0.2rem">${d.query ? 'Search results' : 'Best matches'}</div>
      <div id="xg-results">${renderSuggestionCards(d)}</div>
      <div class="xg-footer">
        <button class="xg-link" data-xg="bulk">Match all of ${escHtml(d.channel.source_label)}'s channels at once →</button>
      </div>`;
  }

  async function xgFetch(channelId, query, guide) {
    const p = new URLSearchParams();
    if (query) p.set('q', query);
    if (guide != null) p.set('guide', guide);
    const qs = p.toString() ? `?${p}` : '';
    const r = await fetch(`/api/channels/${channelId}/guide-suggestions${qs}`);
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    return r.json();
  }

  async function xgRefresh(query) {
    const seq = ++xg.seq;
    try {
      const d = await xgFetch(xg.channelId, query, xg.guide);
      if (seq !== xg.seq) return;   // a newer search is on its way
      xg.data = d;
      if (query === undefined) {
        const pane = document.getElementById('gs-pane-xml');
        if (pane) pane.innerHTML = renderGuideTab(d);
        updateTabPill();
      } else {
        const res = document.getElementById('xg-results');
        if (res) res.innerHTML = renderSuggestionCards(d);
        document.querySelectorAll('#gs-pane-xml .xg-scope').forEach(b =>
          b.classList.toggle('on', (b.dataset.guide === '' ? null : Number(b.dataset.guide)) === d.guide));
        const q = document.getElementById('xg-q');
        if (q) q.placeholder = guideCountLabel(d.guides, d.guide);
        const label = res?.previousElementSibling;
        if (label) label.textContent = d.query ? 'Search results' : 'Best matches';
      }
    } catch (e) {
      const res = document.getElementById('xg-results') || document.getElementById('gs-pane-xml');
      if (res) res.innerHTML = `<div class="gs-suggest-error">${escHtml(e.message)}</div>`;
    }
  }

  function updateTabPill() {
    const pill = document.getElementById('gs-tab-xml-pill');
    const d = xg.data;
    if (!pill || !d) return;
    if (d.current) {
      pill.className = 'gs-tab-pill ' + (d.current.found === false ? 'warn' : 'on');
      pill.textContent = d.current.found === false ? 'not found' : 'in use';
      pill.style.display = '';
    } else {
      const top = (d.suggestions || []).find(s => !s.main);
      pill.className = 'gs-tab-pill';
      pill.textContent = top && !top.main && !d.channel.is_event && top.confidence === 'strong' && scheduleOk(top) ? 'match found' : '';
      pill.style.display = pill.textContent ? '' : 'none';
    }
  }

  async function xgSetOverride(guide, id, btn) {
    const orig = btn ? btn.textContent : '';
    if (btn) { btn.disabled = true; btn.textContent = 'Saving…'; }
    try {
      const r = await fetch(`/api/channels/${xg.channelId}/guide-override`, {
        method: 'PUT', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(guide != null ? { guide, channel_id: id } : { guide: null }),
      });
      const body = await r.json().catch(() => ({}));
      if (!r.ok) throw new Error(body.error || `HTTP ${r.status}`);
      await xgRefresh();
      const pane = document.getElementById('gs-pane-xml');
      pane?.insertAdjacentHTML('beforeend', `<div class="xg-toast">${xg.data.current
        ? `Saved. <strong>${escHtml(xg.data.channel.name)}</strong> now takes its listings from <strong>${escHtml(xg.data.current?.guide_label || '')}</strong>. They fill in after the import that just started.`
        : 'Saved. The channel is back on its playlist guide; its listings fill in after the import that just started.'}</div>`);
      notifyGuideApplied(xg.channelId, xg.data.current);
    } catch (e) {
      if (btn) { btn.disabled = false; btn.textContent = orig; }
      alert(`Couldn't save: ${e.message}`);
    }
  }

  function notifyGuideApplied(channelId, current) {
    if (typeof global.channelsGuideOnApplied === 'function') global.channelsGuideOnApplied(channelId, current);
  }

  // ── Match many channels at once ────────────────────────────────────────────

  async function xgOpenBulk() {
    const pane = document.getElementById('gs-pane-xml');
    const sourceId = xg.data.channel.source_id;
    pane.innerHTML = '<div class="modal-loading">Matching channels…</div>';
    try {
      const r = await fetch(`/api/playlists/${sourceId}/guide-matches`);
      const d = await r.json();
      if (!r.ok) throw new Error(d.error || `HTTP ${r.status}`);
      xg.bulk = d;
      pane.innerHTML = renderBulk(d);
      updateBulkCount();
    } catch (e) {
      pane.innerHTML = `<div class="gs-suggest-error">${escHtml(e.message)}</div>`;
    }
  }

  function renderBulk(d) {
    const guides = d.guides.filter(g => g.imported).map(g => g.label).join(', ');
    if (!d.rows.length) {
      return `<button class="xg-link" data-xg="back">← Back</button>
        <div class="gs-suggest-empty" style="margin-top:0.8rem">No other ${escHtml(d.source_label)} channel has a name like any channel in ${escHtml(guides)}.</div>`;
    }
    const rows = d.rows.map((r, i) => {
      const m = r.match;
      if (r.current) {
        return `<div class="xg-bulk-row done">
          <span>✓</span>
          <div><div class="xg-bulk-name">${escHtml(r.name)}</div><div class="xg-bulk-sub">Already uses this guide</div></div>
          <span class="xg-arrow">→</span>
          <div><div class="xg-bulk-name">${escHtml(r.current.name)}</div><div class="xg-bulk-sub">${escHtml(r.current.guide_label)} · id ${escHtml(r.current.id)}</div></div>
        </div>`;
      }
      let evidence = '';
      const sum = scheduleSummary(m.schedule, true);
      if (sum) evidence = `<span class="${sum.cls === 'same' ? 'ok' : sum.cls === 'different' ? 'bad' : ''}" title="${escHtml(sum.title)}">${sum.text}</span>`;
      else if (m.now) evidence = `now: ${escHtml(m.now.title)}`;
      return `<label class="xg-bulk-row">
        <input type="checkbox" data-row="${i}" ${r.suggested ? 'checked' : ''}>
        <div><div class="xg-bulk-name">${escHtml(r.name)}${r.gracenote_id ? `<span class="xg-gn" title="Has Gracenote ID ${escHtml(r.gracenote_id)}: your Gracenote playlist already has proper listings for it.">GN</span>` : ''}</div>
             <div class="xg-bulk-sub">${r.group ? escHtml(r.group) : '&nbsp;'}</div></div>
        <span class="xg-arrow">→</span>
        <div><div class="xg-bulk-name">${escHtml(m.name)} ${confPill(m.confidence)}</div>
             <div class="xg-bulk-sub">${escHtml(m.guide_label)} · id ${escHtml(m.id)}${evidence ? ' · ' + evidence : ''}</div></div>
      </label>`;
    }).join('');
    return `<button class="xg-link" data-xg="back">← Back to ${escHtml(xg.data.channel.name)}</button>
      <div class="gs-title" style="margin-top:0.6rem">Match ${escHtml(d.source_label)}'s channels to ${escHtml(guides)}</div>
      <p class="xg-bulk-intro">Each channel is paired with its closest name in the additional guide, and their next few programmes are
        compared. Ticked for you: strong matches that aren't on a different schedule, on channels without a Gracenote ID. Like-named
        channels from another country (a US channel and its NZ namesake) usually show <span style="color:var(--warning-soft)">≠ different schedule</span>;
        leave those unticked.</p>
      <div class="xg-bulk-tools"><span id="xg-bulk-count"></span>
        <button class="xg-link" data-xg="bulk-none">Untick all</button></div>
      <div class="xg-bulk-list" id="xg-bulk-list">${rows}</div>
      <div class="xg-footer"><span class="xg-note" style="margin:0">Each ticked channel's listings are replaced on the next import.</span>
        <button class="btn-apply-gn" data-xg="bulk-apply" id="xg-bulk-apply">Apply</button></div>`;
  }

  function bulkChecked() {
    return Array.from(document.querySelectorAll('#xg-bulk-list input[type=checkbox]:checked'))
      .map(cb => xg.bulk.rows[Number(cb.dataset.row)]);
  }

  function updateBulkCount() {
    const n = bulkChecked().length;
    const el = document.getElementById('xg-bulk-count');
    if (el) el.textContent = `${n} ticked`;
    const btn = document.getElementById('xg-bulk-apply');
    if (btn) { btn.disabled = !n; btn.textContent = n ? `Apply ${n} match${n === 1 ? '' : 'es'}` : 'Apply'; }
  }

  async function xgApplyBulk(btn) {
    const rows = bulkChecked();
    if (!rows.length) return;
    btn.disabled = true; btn.textContent = 'Saving…';
    try {
      const r = await fetch(`/api/playlists/${xg.data.channel.source_id}/guide-overrides`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ items: rows.map(row => ({ channel_id: row.channel_id, guide: row.match.guide, id: row.match.id })) }),
      });
      const body = await r.json().catch(() => ({}));
      if (!r.ok) throw new Error(body.error || `HTTP ${r.status}`);
      rows.forEach(row => notifyGuideApplied(row.channel_id, {
        guide: row.match.guide, guide_label: row.match.guide_label, id: row.match.id, name: row.match.name, found: true,
      }));
      await xgOpenBulk();
      document.getElementById('gs-pane-xml')?.insertAdjacentHTML('afterbegin',
        `<div class="xg-toast" style="margin:0 0 0.8rem">Saved ${body.changed} channel${body.changed === 1 ? '' : 's'}. Their new listings fill in after the import that just started.</div>`);
    } catch (e) {
      btn.disabled = false; updateBulkCount();
      alert(`Couldn't save: ${e.message}`);
    }
  }

  async function xgImportNow(sourceId, btn) {
    btn.disabled = true; btn.textContent = 'Starting…';
    try {
      const r = await fetch(`/api/sources/${sourceId}/run`, { method: 'POST' });
      const body = await r.json().catch(() => ({}));
      if (!r.ok) throw new Error(body.error || `HTTP ${r.status}`);
      btn.textContent = 'Import started';
      btn.insertAdjacentHTML('afterend', '<div class="xg-note">Give it a minute, then open this window again.</div>');
    } catch (e) {
      btn.disabled = false; btn.textContent = 'Try again';
      alert(`Couldn't start the import: ${e.message}`);
    }
  }

  function onModalClick(ev) {
    const el = ev.target.closest('[data-xg], [data-gs-tab], [data-gn]');
    if (!el) return;
    if (el.dataset.gsTab) { switchTab(el.dataset.gsTab); return; }
    if (el.dataset.gn === 'use') { gnUse(el.dataset.sid, el); return; }
    if (el.dataset.gn === 'sched') {
      const box = el.closest('.gn-row')?.querySelector('.gn-sched');
      if (box) { box.hidden = !box.hidden; el.classList.toggle('open', !box.hidden); }
      return;
    }
    const action = el.dataset.xg;
    if (action === 'use') xgSetOverride(Number(el.dataset.guide), el.dataset.id, el);
    else if (action === 'scope') {
      xg.guide = el.dataset.guide === '' ? null : Number(el.dataset.guide);
      xgRefresh(document.getElementById('xg-q')?.value.trim() || '');
      document.getElementById('xg-q')?.focus({ preventScroll: true });
    }
    else if (action === 'use-main') xgSetOverride(null, null, el);
    else if (action === 'bulk') xgOpenBulk();
    else if (action === 'back') xgRefresh();
    else if (action === 'bulk-apply') xgApplyBulk(el);
    else if (action === 'bulk-none') {
      document.querySelectorAll('#xg-bulk-list input[type=checkbox]').forEach(cb => { cb.checked = false; });
      updateBulkCount();
    } else if (action === 'import') xgImportNow(Number(el.dataset.source), el);
  }

  function onModalInput(ev) {
    if (ev.target.id === 'xg-q') {
      clearTimeout(xg.searchTimer);
      const q = ev.target.value.trim();
      xg.searchTimer = setTimeout(() => xgRefresh(q), 180);
    }
  }

  function onModalChange(ev) {
    if (ev.target.closest('#xg-bulk-list')) updateBulkCount();
  }

  function switchTab(tab) {
    document.querySelectorAll('#gs-suggest-modal-content .gs-tab').forEach(b =>
      b.classList.toggle('active', b.dataset.gsTab === tab));
    const gn = document.getElementById('gs-pane-gn');
    const xml = document.getElementById('gs-pane-xml');
    if (gn) gn.style.display = tab === 'gn' ? '' : 'none';
    if (xml) xml.style.display = tab === 'xml' ? '' : 'none';
    if (tab === 'xml') setTimeout(() => document.getElementById('xg-q')?.focus({ preventScroll: true }), 0);
  }

  // ── Open / close modal ────────────────────────────────────────────────────────

  // Counts opens and closes: responses for a window since closed or reopened
  // on another channel must not fill it, or a pick would go to that channel.
  let openSeq = 0;

  async function openGracenoteSuggestModal(channelId, opts) {
    const opened = ++openSeq;
    const modal   = document.getElementById('gs-suggest-modal');
    const content = document.getElementById('gs-suggest-modal-content');
    xgInjectStyles();
    if (!content.dataset.xgWired) {
      content.addEventListener('click', onModalClick);
      content.addEventListener('input', onModalInput);
      content.addEventListener('change', onModalChange);
      content.dataset.xgWired = '1';
    }
    content.innerHTML = '<div class="modal-loading">Loading suggestions…</div>';
    modal.classList.add('open');
    // Freeze any underlying scroll container (e.g. community map overlay) so
    // touch scroll doesn't bleed through on mobile.
    document.getElementById('cm-overlay')?.classList.add('gs-open');
    xg.channelId = channelId; xg.data = null; xg.bulk = null; xg.guide = null; xg.seq++;

    try {
      const [suggestResp, previewResp, guideData] = await Promise.all([
        fetch(`/api/channels/${channelId}/gracenote-suggestions?limit=5`),
        fetch(`/api/channels/${channelId}/preview`),
        xgFetch(channelId).catch(() => ({ available: false })),
      ]);
      const data = await suggestResp.json();
      if (!suggestResp.ok) throw new Error(data.error || `HTTP ${suggestResp.status}`);
      const previewData = previewResp.ok ? await previewResp.json() : null;
      if (opened !== openSeq) return;
      const ch = data.channel || {};
      xg.data = guideData.available ? guideData : null;

      // Playlist channels get a second tab for their playlist's additional
      // XMLTV guides. It opens first when it's already in use, or when the
      // channel has no Gracenote ID and a guide has a strong match.
      const hasXml = !!xg.data;
      const topXml = hasXml ? (xg.data.suggestions || []).find(s => !s.main) : null;
      const tab = opts?.tab || (hasXml && (xg.data.current ||
        (!xg.data.channel.is_event && !ch.gracenote_id && topXml && topXml.confidence === 'strong' && scheduleOk(topXml))) ? 'xml' : 'gn');

      Object.assign(gn, { channelId, currentId: String(ch.gracenote_id || '').trim(), gnSource: ch.gracenote_source || null,
        stations: gnBuildStations(ch, data), dvrMissing: !!data.dvr_missing, loaded: false,
        mineCount: Array.isArray(previewData?.upcoming) ? previewData.upcoming.length : 0,
        isEvent: !!(ch.is_event || xg.data?.channel?.is_event),
        game: (Array.isArray(previewData?.upcoming) && previewData.upcoming[0]) || null });

      // Where the listings under "This channel" come from.
      const mineLabel = hasXml
        ? `from ${xg.data.current ? xg.data.current.guide_label : (xg.data.main_guide || 'the playlist guide')}`
        : (previewData?.channel?.source_display_name ? `from ${previewData.channel.source_display_name}` : '');
      content.innerHTML = `
        <div class="gs-header">
          <div class="gs-title">${hasXml ? 'Find a guide' : 'Gracenote station'}</div>
          <div class="gs-meta">
            ${escHtml(ch.name || '')}
            ${ch.source_name ? ` · ${escHtml(ch.source_name)}` : ''}
            ${ch.category    ? ` · ${escHtml(ch.category)}`    : ''}
            ${ch.language    ? ` · ${escHtml(ch.language)}`    : ''}
          </div>
          ${renderChannelSchedule(previewData, mineLabel)}
          ${hasXml ? `<div class="gs-tabs" role="tablist">
              <button class="gs-tab" data-gs-tab="gn" role="tab">Gracenote</button>
              <button class="gs-tab" data-gs-tab="xml" role="tab">XMLTV guides <span class="gs-tab-pill" id="gs-tab-xml-pill" style="display:none"></span></button>
            </div>` : ''}
        </div>
        <div id="gs-pane-gn">${gnRenderPane()}</div>
        ${hasXml ? `<div id="gs-pane-xml" style="display:none">${renderGuideTab(xg.data)}</div>` : ''}
        <div class="preview-actions" style="margin-top:1rem;margin-bottom:0">
          <button class="btn-cancel-modal" onclick="closeGracenoteSuggestModal()">Close</button>
        </div>`;
      if (hasXml) { switchTab(tab); updateTabPill(); }

      gnLoad(channelId);

      if (opts?.onApplied) { global._gsOnApplied = opts.onApplied; }

    } catch (err) {
      if (opened !== openSeq) return;
      content.innerHTML = `
        <div class="gs-header"><div class="gs-title">Gracenote Suggestions</div></div>
        <div class="gs-suggest-error">${escHtml(String(err.message || err))}</div>
        <div class="preview-actions" style="margin-top:1rem;margin-bottom:0">
          <button class="btn-cancel-modal" onclick="closeGracenoteSuggestModal()">Close</button>
        </div>`;
    }
  }

  function closeGracenoteSuggestModal() {
    openSeq++;
    document.getElementById('gs-suggest-modal')?.classList.remove('open');
    document.getElementById('cm-overlay')?.classList.remove('gs-open');
    global._gsOnApplied = null;
  }

  // ── Apply a suggestion ────────────────────────────────────────────────────────

  async function gsApplySuggestion(channelId, stationId, btn) {
    if (!stationId) return;
    const orig = btn.textContent;
    btn.disabled = true;
    btn.textContent = 'Saving…';
    try {
      const r = await fetch(`/api/channels/${channelId}`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ gracenote_id: stationId, gracenote_mode: 'manual' }),
      });
      const data = await r.json().catch(() => ({}));
      if (!r.ok) throw new Error(data.error || `HTTP ${r.status}`);
      btn.textContent = 'Applied';
      // Update other buttons in the modal
      const content = document.getElementById('gs-suggest-modal-content');
      content?.querySelector('.gs-current') && (
        content.querySelector('.gs-current').innerHTML =
          `Current Gracenote ID: <strong>${escHtml(stationId)}</strong><span class="gs-source-badge manual">manual</span>`
      );
      content?.querySelectorAll('.btn-apply-gn').forEach(el => {
        if (el !== btn) { el.textContent = 'Apply'; el.disabled = false; }
      });
      if (global._gsOnApplied) global._gsOnApplied(channelId, stationId);
    } catch (e) {
      btn.disabled = false;
      btn.textContent = orig;
      alert(`Failed to apply: ${e.message}`);
    }
  }

  // ── Exports ───────────────────────────────────────────────────────────────────

  global.openGracenoteSuggestModal  = openGracenoteSuggestModal;
  global.closeGracenoteSuggestModal = closeGracenoteSuggestModal;
  global.gsApplySuggestion          = gsApplySuggestion;
  global.renderNowPlayingInto       = renderNowPlayingInto; // used by channels.html inline fetch loop

})(window);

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
    if (!data.now && !data.next) {
      el.innerHTML = '<div class="gs-now-missing">No guide data available</div>';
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

  function renderGracenoteSuggestions(ch, payload, previewData) {
    const results    = Array.isArray(payload?.results) ? payload.results : [];
    const dvrMissing = !!payload?.dvr_missing;
    const currentId  = String(ch?.gracenote_id || '').trim();
    const gnSource   = ch?.gracenote_source || null;
    const csvSuggestion = ch?.csv_suggestion || null;

    // Channel's own now/next from scraper preview
    let channelNowHtml = '';
    const cur = previewData?.current_program;
    const nxt = previewData?.next_program;
    if (cur?.title || nxt?.title) {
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
      currentLine = `<div class="gs-current">Current Gracenote ID: <strong>${escHtml(currentId)}</strong>${badge}</div>`;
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
    .xg-search { display: flex; align-items: center; gap: 0.5rem; margin: 0.9rem 0 0.6rem; position: relative; }
    .xg-search input { flex: 1; background: var(--bg); color: var(--text); border: 1px solid var(--border); border-radius: 8px;
      padding: 0.5rem 0.7rem 0.5rem 2rem; font-size: 0.85rem; }
    .xg-search input:focus { outline: none; border-color: var(--accent-soft); }
    .xg-search::before { content: "⌕"; position: absolute; left: 0.65rem; color: var(--text-dim); font-size: 1rem; }
    .xg-airing { display: inline-flex; align-items: center; gap: 0.3rem; font-size: 0.72rem; font-weight: 600;
      padding: 0.12rem 0.5rem; border-radius: 999px; margin-top: 0.35rem; }
    .xg-airing.same { background: var(--success-bg-2); color: var(--success-soft); }
    .xg-airing.different { background: color-mix(in srgb, var(--warning-bg) 70%, var(--surface)); color: var(--warning-soft); }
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
    const items = (upcoming || []).filter(p => !p.stop || new Date(p.stop) > now).slice(0, 3);
    if (!items.length) return '<div class="xg-empty-sched">No upcoming listings in this guide at the last import.</div>';
    return '<div class="xg-sched">' + items.map(p => {
      const isNow = new Date(p.start) <= now && (!p.stop || new Date(p.stop) > now);
      const sub = p.subtitle ? ` <span class="sub">— ${escHtml(p.subtitle)}</span>` : '';
      return `<div class="xg-sched-t${isNow ? ' now' : ''}">${isNow ? 'On now' : escHtml(fmtSlot(p, now))}</div>` +
             `<div class="xg-sched-p${isNow ? ' now' : ''}" title="${escHtml(p.title + (p.subtitle ? ' — ' + p.subtitle : ''))}">${escHtml(p.title)}${sub}</div>`;
    }).join('') + '</div>';
  }

  function airingBadge(airing) {
    if (airing === 'same') return '<div class="xg-airing same" title="What this guide shows on now matches this channel\'s current listing.">✓ Airing the same thing right now</div>';
    if (airing === 'different') return '<div class="xg-airing different" title="This guide channel shows something else right now: probably a different feed of a like-named channel.">≠ Showing something else right now</div>';
    return '';
  }

  function confPill(conf) {
    // .high/.medium/.weak are the pill colours the admin pages define.
    const cls = { strong: 'high', likely: 'medium' }[conf] || 'weak';
    return `<span class="preview-conf ${escHtml(cls)}">${escHtml(conf || 'weak')}</span>`;
  }

  function guideCountLabel(guides) {
    const imported = guides.filter(g => g.imported);
    const total = imported.reduce((n, g) => n + g.channel_count, 0);
    const where = imported.length === 1 ? imported[0].label : `${imported.length} guides`;
    return `Search ${total} channel${total === 1 ? '' : 's'} in ${where}…`;
  }

  function renderFlow(d) {
    const cur = d.current;
    const mainLabel = d.main_guide ? `Playlist guide · ${d.main_guide}` : 'Playlist guide (none set)';
    let from, note = '';
    if (cur) {
      const warn = cur.found === false;
      from = `<div class="xg-node ${warn ? 'warn' : 'active'}">
          <span class="xg-node-k">${escHtml(cur.guide_label)} · id ${escHtml(cur.id)}</span>
          <span class="xg-node-v">${warn ? '⚠ ' : ''}${escHtml(cur.name)}</span></div>`;
      if (warn) note = `<p class="xg-note warn">This guide had no listings for id <strong>${escHtml(cur.id)}</strong> at the last import, so the channel shows placeholder blocks. Pick another channel below, or switch back to the playlist guide.</p>`;
    } else {
      from = `<div class="xg-node active"><span class="xg-node-k">Main guide</span><span class="xg-node-v">${escHtml(mainLabel)}</span></div>`;
    }
    const back = cur ? `<button class="xg-btn-ghost" data-xg="use-main">Use the playlist guide instead</button>` : '';
    const gn = d.channel.gracenote_id
      ? `<p class="xg-note">This channel also has Gracenote ID <strong>${escHtml(d.channel.gracenote_id)}</strong>. Your Gracenote playlist keeps using that; this choice sets the listings in FastChannels' own guide.</p>` : '';
    return `<div class="xg-flow">
        <span class="xg-flow-label">Where this channel's listings come from</span>
        ${from}<span class="xg-arrow">→</span>
        <div class="xg-node"><span class="xg-node-k">Channel</span><span class="xg-node-v">${escHtml(d.channel.name)}</span></div>
        <div class="xg-flow-actions">${back}</div>
      </div>${note}${gn}`;
  }

  function renderSuggestionCards(d) {
    let list = d.suggestions || [];
    let lead = '';
    if (!d.query) {
      // Weak name matches are only worth showing when nothing better exists,
      // and then as a hint rather than a recommendation.
      const good = list.filter(s => s.confidence !== 'weak' || s.current);
      if (good.length) list = good;
      else if (list.length) lead = `<div class="gs-suggest-empty" style="margin-bottom:0.7rem">No channel in the additional guides has a name like this one. The closest names are below, but they're probably different channels: search above if you know what it's called there.</div>`;
    }
    if (!list.length) {
      return `<div class="gs-suggest-empty">${d.query
        ? `Nothing in ${escHtml(d.guides.filter(g => g.imported).map(g => g.label).join(', '))} matches “${escHtml(d.query)}”.`
        : 'No channel in the additional guides has a name like this one. Search for it above.'}</div>`;
    }
    return lead + '<div class="gs-suggest-list">' + list.map(s => `
      <div class="gs-suggest-item">
        <div class="gs-suggest-main">
          <div class="gs-suggest-title">${escHtml(s.name)}</div>
          <div class="gs-suggest-station">${escHtml(s.guide_label)} · id ${escHtml(s.id)}</div>
          ${s.reasons && s.reasons.length ? `<div class="gs-suggest-reasons">${escHtml(s.reasons.join(' · '))}</div>` : ''}
          ${airingBadge(s.airing)}
          ${s.has_programmes ? renderSchedule(s.upcoming) : '<div class="xg-empty-sched">This guide lists the channel but has no programmes for it.</div>'}
        </div>
        <div class="gs-suggest-actions">
          ${d.query ? '' : confPill(s.confidence)}
          ${s.current
            ? '<span class="xg-inuse">✓ In use</span>'
            : `<button class="btn-apply-gn" data-xg="use" data-guide="${Number(s.guide)}" data-id="${escHtml(s.id)}">Use this guide</button>`}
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
        placeholder="${escHtml(guideCountLabel(d.guides))}" value="${escHtml(d.query || '')}"></div>
      ${pending.length ? `<p class="xg-note">Not read yet: ${escHtml(pending.join(', '))}. Its channels appear after the next import.</p>` : ''}
      <div class="gs-dvr-label" style="margin-top:0.2rem">${d.query ? 'Search results' : 'Best matches'}</div>
      <div id="xg-results">${renderSuggestionCards(d)}</div>
      <div class="xg-footer">
        <button class="xg-link" data-xg="bulk">Match all of ${escHtml(d.channel.source_label)}'s channels at once →</button>
      </div>`;
  }

  async function xgFetch(channelId, query) {
    const qs = query ? `?q=${encodeURIComponent(query)}` : '';
    const r = await fetch(`/api/channels/${channelId}/guide-suggestions${qs}`);
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    return r.json();
  }

  async function xgRefresh(query) {
    const seq = ++xg.seq;
    try {
      const d = await xgFetch(xg.channelId, query);
      if (seq !== xg.seq) return;   // a newer search is on its way
      xg.data = d;
      if (query === undefined) {
        const pane = document.getElementById('gs-pane-xml');
        if (pane) pane.innerHTML = renderGuideTab(d);
        updateTabPill();
      } else {
        const res = document.getElementById('xg-results');
        if (res) res.innerHTML = renderSuggestionCards(d);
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
      const top = (d.suggestions || [])[0];
      pill.className = 'gs-tab-pill';
      pill.textContent = top && top.confidence === 'strong' && top.airing !== 'different' ? 'match found' : '';
      pill.style.display = pill.textContent ? '' : 'none';
    }
  }

  async function xgSetOverride(guide, id, btn) {
    const orig = btn ? btn.textContent : '';
    if (btn) { btn.disabled = true; btn.textContent = 'Saving…'; }
    try {
      const r = await fetch(`/api/channels/${xg.channelId}/guide-override`, {
        method: 'PUT', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(guide ? { guide, channel_id: id } : { guide: null }),
      });
      const body = await r.json().catch(() => ({}));
      if (!r.ok) throw new Error(body.error || `HTTP ${r.status}`);
      await xgRefresh();
      const pane = document.getElementById('gs-pane-xml');
      pane?.insertAdjacentHTML('beforeend', `<div class="xg-toast">${guide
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
      if (m.airing === 'same') evidence = `<span class="ok">✓ same programme on now</span>`;
      else if (m.airing === 'different') evidence = `<span class="bad">≠ now: “${escHtml((r.now || {}).title || '')}” vs “${escHtml((m.now || {}).title || '')}”</span>`;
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
      <p class="xg-bulk-intro">Each channel is paired with its closest name in the additional guide. Ticked for you: strong matches that aren't
        showing something else right now, on channels without a Gracenote ID. Like-named channels from another country (a US channel and
        its NZ namesake) usually show <span style="color:var(--warning-soft)">≠ something else</span>; leave those unticked.</p>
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
    const el = ev.target.closest('[data-xg], [data-gs-tab]');
    if (!el) return;
    if (el.dataset.gsTab) { switchTab(el.dataset.gsTab); return; }
    const action = el.dataset.xg;
    if (action === 'use') xgSetOverride(Number(el.dataset.guide), el.dataset.id, el);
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

  async function openGracenoteSuggestModal(channelId, opts) {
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
    xg.channelId = channelId; xg.data = null; xg.bulk = null; xg.seq++;

    try {
      const [suggestResp, previewResp, guideData] = await Promise.all([
        fetch(`/api/channels/${channelId}/gracenote-suggestions?limit=5`),
        fetch(`/api/channels/${channelId}/preview`),
        xgFetch(channelId).catch(() => ({ available: false })),
      ]);
      const data = await suggestResp.json();
      if (!suggestResp.ok) throw new Error(data.error || `HTTP ${suggestResp.status}`);
      const previewData = previewResp.ok ? await previewResp.json() : null;
      const ch = data.channel || {};
      xg.data = guideData.available ? guideData : null;

      // Playlist channels get a second tab for their playlist's additional
      // XMLTV guides. It opens first when it's already in use, or when the
      // channel has no Gracenote ID and a guide has a strong match.
      const hasXml = !!xg.data;
      const topXml = hasXml ? (xg.data.suggestions || [])[0] : null;
      const tab = opts?.tab || (hasXml && (xg.data.current ||
        (!ch.gracenote_id && topXml && topXml.confidence === 'strong' && topXml.airing !== 'different')) ? 'xml' : 'gn');

      content.innerHTML = `
        <div class="gs-header">
          <div class="gs-title">${hasXml ? 'Find a guide' : 'Gracenote Suggestions'}</div>
          <div class="gs-meta">
            ${escHtml(ch.name || '')}
            ${ch.source_name ? ` · ${escHtml(ch.source_name)}` : ''}
            ${ch.category    ? ` · ${escHtml(ch.category)}`    : ''}
            ${ch.language    ? ` · ${escHtml(ch.language)}`    : ''}
          </div>
          ${hasXml ? `<div class="gs-tabs" role="tablist">
              <button class="gs-tab" data-gs-tab="gn" role="tab">Gracenote</button>
              <button class="gs-tab" data-gs-tab="xml" role="tab">XMLTV guides <span class="gs-tab-pill" id="gs-tab-xml-pill" style="display:none"></span></button>
            </div>` : ''}
        </div>
        <div id="gs-pane-gn">${renderGracenoteSuggestions(ch, data, previewData)}</div>
        ${hasXml ? `<div id="gs-pane-xml" style="display:none">${renderGuideTab(xg.data)}</div>` : ''}
        <div class="preview-actions" style="margin-top:1rem;margin-bottom:0">
          <button class="btn-cancel-modal" onclick="closeGracenoteSuggestModal()">Close</button>
        </div>`;
      if (hasXml) { switchTab(tab); updateTabPill(); }

      // Fire tvtv now-playing lookups — use unique element IDs to avoid duplicate-ID conflicts
      // when the same station appears in both the community map and DVR results.
      const lookups = [
        ...(data.channel?.csv_suggestion?.tmsid
          ? [{ sid: String(data.channel.csv_suggestion.tmsid), eid: `gs-now-csv-${data.channel.csv_suggestion.tmsid}` }]
          : []),
        ...(Array.isArray(data.results)
          ? data.results
              .map((r, i) => ({ sid: String(r.station_id || ''), eid: `gs-now-dvr-${i}-${r.station_id}` }))
              .filter(x => x.sid)
          : []),
      ];
      lookups.forEach(async ({ sid, eid }) => {
        try {
          const r = await fetch(`/api/stations/${encodeURIComponent(sid)}/now-playing`);
          const d = await r.json();
          const el = document.getElementById(eid);
          if (el) renderNowPlayingInto(el, d);
        } catch {
          const el = document.getElementById(eid);
          if (el) el.innerHTML = '<div class="gs-now-missing">Guide lookup failed</div>';
        }
      });

      if (opts?.onApplied) { global._gsOnApplied = opts.onApplied; }

    } catch (err) {
      content.innerHTML = `
        <div class="gs-header"><div class="gs-title">Gracenote Suggestions</div></div>
        <div class="gs-suggest-error">${escHtml(String(err.message || err))}</div>
        <div class="preview-actions" style="margin-top:1rem;margin-bottom:0">
          <button class="btn-cancel-modal" onclick="closeGracenoteSuggestModal()">Close</button>
        </div>`;
    }
  }

  function closeGracenoteSuggestModal() {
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

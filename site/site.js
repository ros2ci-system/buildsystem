// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

// The site reads what the coordinator publishes and nothing else: every
// address below is relative to this file, so the site works from any
// folder of any static host. Everything read is shown as text, never as
// markup, because job logs and names come from outside.

'use strict';

const REFRESH_SECONDS = 15;
// The page of a job that is running looks more often, to follow its log.
const RUNNING_JOB_REFRESH_SECONDS = 5;
// The pages that show whether something is wrong are also read more often.
const HEALTH_REFRESH_SECONDS = 5;
const STALE_SECONDS = 120;
const SHOWN_PACKAGES = 300;
const FIRST_LOG_SEGMENTS = 8;

const main = document.getElementById('main');
const query = new URLSearchParams(location.search);

// ---------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------

/** Makes an element. `attributes` may hold `text`, `class`, `on` and any
 * attribute; `children` are elements or strings. */
function el(tag, attributes, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes || {})) {
    if (value === null || value === undefined || value === false) continue;
    if (name === 'text') node.textContent = value;
    else if (name === 'class') node.className = value;
    else if (name === 'on') for (const [event, handler] of Object.entries(value)) node.addEventListener(event, handler);
    else node.setAttribute(name, value === true ? '' : value);
  }
  for (const child of children.flat(Infinity)) {
    if (child === null || child === undefined || child === false) continue;
    node.append(child);
  }
  return node;
}

/** Fetches a published document. Returns null when there is none. */
async function fetchJson(path) {
  const response = await fetch(path, { cache: 'no-store' });
  if (response.status === 404) return null;
  if (!response.ok) throw new Error(`${path}: the server answered ${response.status}`);
  return { value: await response.json(), response };
}

function count(n) {
  return Number(n || 0).toLocaleString('en-US');
}

function plural(n, one, many) {
  return `${count(n)} ${n === 1 ? one : many}`;
}

/** A length of time in words, from seconds. */
function span(seconds) {
  seconds = Math.max(0, Math.round(seconds));
  if (seconds < 60) return `${seconds} s`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)} min`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)} h ${Math.floor((seconds % 3600) / 60)} min`;
  return plural(Math.floor(seconds / 86400), 'day', 'days');
}

/** A time for a table: the time of day, with the date when it is not today. */
function when(iso) {
  if (!iso) return el('span', { class: 'quiet', text: '' });
  const date = new Date(iso);
  const today = new Date().toDateString() === date.toDateString();
  const time = date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
  const text = today ? time : `${date.toLocaleDateString([], { month: 'short', day: 'numeric' })} ${time}`;
  return el('time', { datetime: iso, title: iso, text });
}

function pill(text, kind) {
  return el('span', { class: `pill ${kind}`, text });
}

const STATE_KINDS = {
  up_to_date: 'ok', succeeded: 'ok', success: 'ok', idle: 'ok',
  building: 'busy', running: 'busy', queued: 'idle', draining: 'idle',
  blocked: 'idle', cancelled: 'idle',
  failed: 'bad', silent: 'bad', disconnected: 'idle', timeout: 'bad', infrastructure_failure: 'bad', build_failure: 'bad',
};

function words(state) {
  return String(state).replaceAll('_', ' ');
}

function statePill(state) {
  return pill(words(state), STATE_KINDS[state] || 'idle');
}

/** What a job's state is called: its outcome once it has finished. */
function jobState(job) {
  return job.state === 'finished' ? (job.outcome || 'finished') : job.state;
}

/** The kind of a job, from the summary of its description: what its
 * parameters call it, and otherwise what can be told from them. */
function jobKind(summary) {
  if (!summary) return 'other';
  const parameters = summary.parameters || {};
  if (typeof parameters.job === 'string') return words(parameters.job);
  if (parameters.package) return 'package build';
  if (summary.kind === 'image_build') return 'image build';
  return 'other';
}

/** What a job is, in a few words. */
function jobTitle(summary) {
  if (!summary) return '';
  const parameters = summary.parameters || {};
  const kind = jobKind(summary);
  if (kind === 'other') return (summary.command || []).join(' ');
  const subject = parameters.package
    || (parameters.repository ? `${parameters.repository} ${parameters.version || ''}`.trim() : '');
  const distro = parameters.rosdistro ? ` (${parameters.rosdistro})` : '';
  return subject ? `${kind}: ${subject}${distro}` : `${kind}${distro}`;
}

function table(headings, rows) {
  return el('div', { class: 'scroll' },
    el('table', {},
      el('thead', {}, el('tr', {}, headings.map((heading) =>
        typeof heading === 'string' ? el('th', { scope: 'col', text: heading }) : heading))),
      el('tbody', {}, rows)));
}

function filterButtons(label, options, picked, pick) {
  return el('div', { class: 'filters', role: 'group', 'aria-label': label },
    el('span', { class: 'label', text: label }),
    options.map(([value, text]) => el('button', {
      type: 'button', class: 'round', 'aria-pressed': String(value === picked), text,
      on: { click: () => pick(value) },
    })));
}

function jobLink(id) {
  return id ? el('a', { class: 'mono', href: `job.html?id=${encodeURIComponent(id)}`, text: String(id) }) : '';
}

// ---------------------------------------------------------------------
// The heartbeat: how old what is shown is
// ---------------------------------------------------------------------

async function heartbeat() {
  const updated = document.getElementById('updated');
  const stale = document.getElementById('stale');
  try {
    const beat = await fetchJson('data/heartbeat.json');
    if (!beat) {
      updated.textContent = 'Nothing is published yet';
      return;
    }
    // The server's clock, not this computer's, says what time it is.
    const stated = Date.parse(beat.response.headers.get('Date') || '');
    const held = Number(beat.response.headers.get('Age') || 0) * 1000;
    const now = Number.isNaN(stated) ? Date.now() : stated + held;
    const age = (now - Date.parse(beat.value.written_at)) / 1000;
    const time = new Date(beat.value.written_at).toLocaleTimeString([], { hour12: false });
    updated.textContent = `Updated ${time}, ${span(age)} ago`;
    stale.hidden = age < STALE_SECONDS;
    stale.textContent = `What is shown is ${span(age)} old. Nothing has been published since, so the coordinator may be stopped. This is the last state it published.`;
  } catch (error) {
    updated.textContent = 'The published data cannot be read';
  }
}

// ---------------------------------------------------------------------
// Pages. Each returns a function that draws the page again.
// ---------------------------------------------------------------------

function jobRows(jobs) {
  return jobs.map((job) => el('tr', {},
    el('td', {}, jobLink(job.job_id)),
    el('td', { class: 'wrap', text: jobTitle(job.summary) }),
    el('td', { text: `${job.os}/${job.arch}` }),
    el('td', { text: job.pool }),
    el('td', {}, statePill(jobState(job))),
    el('td', { text: job.worker || '' }),
    el('td', {}, when(job.started_at || job.created_at)),
    el('td', { text: job.started_at && job.finished_at ? span((Date.parse(job.finished_at) - Date.parse(job.started_at)) / 1000) : '' })));
}

const JOB_HEADINGS = ['Job', 'What', 'Platform', 'Pool', 'State', 'Worker', 'Started', 'Took'];

function targetRows(distribution) {
  return distribution.targets.map((target) => {
    const counts = target.counts || {};
    const number = (state, kind) => el('td', { class: `n ${counts[state] ? kind : ''}`, text: count(counts[state]) });
    return el('tr', {},
      el('td', {}, el('a', { href: `distribution.html?name=${encodeURIComponent(distribution.name)}`, text: target.name })),
      number('up_to_date', ''), number('building', 'busy'), number('queued', ''), number('failed', 'bad'), number('blocked', ''),
      el('td', { class: 'wrap', text: target.testing.status || 'not promoted yet' }));
  });
}

const TARGET_HEADINGS = ['Target',
  ...['Up to date', 'Building', 'Queued', 'Failed', 'Blocked'].map((text) => el('th', { scope: 'col', class: 'n', text })),
  'Testing stage'];

function distributionHead(distribution, title) {
  const main = distribution.main;
  return el('div', { class: 'head' },
    title,
    el('span', { class: 'quiet' }, 'built from rosdistro ',
      el('span', { class: 'mono', text: (distribution.built_from_commit || 'nothing yet').slice(0, 12) })),
    distribution.intake && distribution.intake.state !== 'done'
      ? el('span', { class: 'quiet', text: `taking in ${String(distribution.intake.commit).slice(0, 12)}: ${distribution.intake.state}` }) : null,
    el('span', { class: 'quiet right' }, 'main: ', main
      ? [`record ${main.record}, `, when(main.at), ` by ${main.by}`] : 'not promoted yet'));
}

async function home() {
  const [overview, jobs] = await Promise.all([fetchJson('data/overview.json'), fetchJson('data/jobs.json')]);
  if (!overview) return [el('h1', { text: 'Overview' }), el('p', { class: 'note', text: 'Nothing is published yet.' })];
  const o = overview.value;
  const tile = (href, label, value, detail, bad) => el('a', { class: 'panel tile', href },
    el('span', { class: 'label', text: label }),
    el('span', { class: 'value', text: value }),
    el('span', { class: bad ? 'bad' : 'quiet', text: detail }));
  const parts = [
    el('h1', { text: 'Overview' }),
    el('section', { class: 'tiles', 'aria-label': 'Summary' },
      tile('jobs.html?state=queued', 'Queue', plural(o.jobs.queued, 'job', 'jobs'),
        o.jobs.oldest_queued_at ? `oldest waiting ${span((Date.now() - Date.parse(o.jobs.oldest_queued_at)) / 1000)}` : 'nothing waits'),
      tile('jobs.html?state=running', 'Running', plural(o.jobs.running, 'job', 'jobs'),
        `${count(o.jobs.finished_last_day)} finished in the last day`),
      tile('workers.html', 'Workers', `${count(o.workers.online)} online`,
        o.workers.silent ? `${count(o.workers.silent)} silent` : 'none silent', o.workers.silent > 0),
      tile('system.html', 'System', o.problems ? plural(o.problems, 'problem', 'problems') : 'No problems',
        o.problems ? 'see what is wrong' : 'coordinator, database and workers', o.problems > 0)),
  ];
  for (const distribution of o.distributions) {
    parts.push(el('section', { class: 'panel' },
      distributionHead(distribution, el('h2', {},
        el('a', { href: `distribution.html?name=${encodeURIComponent(distribution.name)}`, text: distribution.name }))),
      table(TARGET_HEADINGS, targetRows(distribution))));
  }
  if (jobs) {
    const recent = [...jobs.value.running, ...jobs.value.finished]
      .filter((job) => jobKind(job.summary) !== 'package build').slice(0, 10);
    parts.push(el('section', { class: 'panel' },
      el('div', { class: 'head' }, el('h2', { text: 'Recent jobs other than package builds' }),
        el('a', { class: 'right', href: 'jobs.html', text: 'All jobs' })),
      recent.length ? table(JOB_HEADINGS, jobRows(recent)) : el('p', { class: 'note', text: 'None.' })));
  }
  return parts;
}

// What the distribution page remembers between refreshes.
const distributionView = { filter: 'all', search: '', picked: null, written: null, parts: null };

async function distribution() {
  let name = query.get('name');
  if (!name) {
    const overview = await fetchJson('data/overview.json');
    name = overview && overview.value.distributions.length ? overview.value.distributions[0].name : null;
    if (!name) return [el('h1', { text: 'Distributions' }), el('p', { class: 'note', text: 'No distribution is being built.' })];
  }
  const fetched = await fetchJson(`data/distributions/${encodeURIComponent(name)}.json`);
  if (!fetched) return [el('h1', { text: name }), el('p', { class: 'note', text: 'Nothing is published about this distribution.' })];
  const d = fetched.value;
  const view = distributionView;
  // Thousands of rows are not drawn again unless something changed.
  if (view.parts && view.written === d.written_at) return null;
  view.written = d.written_at;

  const redraw = () => { view.written = null; refresh(); };
  const states = new Map();
  for (const [, entries] of d.packages) for (const entry of entries) if (entry) states.set(entry[0], (states.get(entry[0]) || 0) + 1);
  const wanted = d.packages.filter(([packageName, entries]) =>
    (view.filter === 'all' || entries.some((entry) => entry && entry[0] === view.filter)) &&
    packageName.includes(view.search));
  const shown = wanted.slice(0, SHOWN_PACKAGES);
  const picked = d.packages.find(([packageName]) => packageName === view.picked);

  const search = el('input', {
    type: 'search', value: view.search, placeholder: 'part of a package name', 'aria-label': 'Find a package',
    on: { change: (event) => { view.search = event.target.value.trim(); redraw(); } },
  });
  const rows = shown.map(([packageName, entries]) => el('tr', { class: packageName === view.picked ? 'picked' : '' },
    el('td', {}, el('button', {
      type: 'button', class: 'link', text: packageName,
      on: { click: () => { view.picked = packageName; redraw(); } },
    })),
    entries.map((entry) => el('td', {}, entry ? statePill(entry[0]) : ''))));

  const parts = [
    distributionHead(d, el('h1', { text: d.name })),
    el('section', { class: 'panel' }, el('h2', { text: 'Targets' }), table(TARGET_HEADINGS, targetRows(d))),
  ];
  if (picked) {
    const stage = (value, before) => (value === 1 ? before : value);
    parts.push(el('section', { class: 'panel' },
      el('div', { class: 'head' }, el('h2', { text: picked[0] }),
        el('button', { type: 'button', class: 'right', text: 'Close', on: { click: () => { view.picked = null; redraw(); } } })),
      table(['Target', 'State', 'Release', 'In building', 'In testing', 'In main', 'Why', 'Last job'],
        picked[1].map((entry, index) => {
          if (!entry) return el('tr', {}, el('td', { text: d.targets[index].name }), el('td', { class: 'quiet', colspan: '7', text: 'not built for this target' }));
          const [state, version, revision, job, message, building, testing, main] = entry;
          const inTesting = stage(testing, building);
          const inMain = stage(main, inTesting || building);
          return el('tr', {},
            el('td', { text: d.targets[index].name }),
            el('td', {}, statePill(state)),
            el('td', { class: 'mono', text: version ? `${version}-${revision}` : '' }),
            el('td', { class: 'mono', text: building || '' }),
            el('td', { class: 'mono', text: inTesting || '' }),
            el('td', { class: 'mono', text: inMain || '' }),
            el('td', { class: 'wrap', text: message }),
            el('td', {}, jobLink(job)));
        }))));
  }
  parts.push(el('section', { class: 'panel' },
    el('div', { class: 'head' }, el('h2', { text: 'Packages' }),
      el('span', { class: 'quiet right', text: wanted.length > shown.length
        ? `showing the first ${count(shown.length)} of ${count(wanted.length)}; narrow the list to see others`
        : `showing ${count(shown.length)} of ${count(d.packages.length)}` })),
    el('div', { class: 'filters' },
      filterButtons('State', [['all', `all ${count(d.packages.length)}`],
        ...[...states.keys()].sort().map((state) => [state, words(state)])],
      view.filter, (value) => { view.filter = value; redraw(); }),
      search),
    table(['Package', ...d.targets.map((target) => target.name)], rows)));
  view.parts = parts;
  return parts;
}

const jobsView = { state: query.get('state') || 'all', kind: 'all' };

async function jobs() {
  const fetched = await fetchJson('data/jobs.json');
  if (!fetched) return [el('h1', { text: 'Jobs' }), el('p', { class: 'note', text: 'Nothing is published yet.' })];
  const j = fetched.value;
  const view = jobsView;
  const all = [...j.running, ...j.queued, ...j.finished];
  const shown = all.filter((job) =>
    (view.state === 'all' || job.state === view.state) &&
    (view.kind === 'all' || jobKind(job.summary) === view.kind));
  const more = j.queued_count - j.queued.length;
  return [
    el('div', { class: 'head' }, el('h1', { text: 'Jobs' }),
      el('span', { class: 'quiet', text: `${count(j.queued_count)} queued, ${count(j.running_count)} running, ${count(j.finished_last_day)} finished in the last day` })),
    el('section', { class: 'panel' },
      el('div', { class: 'filters' },
        filterButtons('State', [['all', 'all'], ['running', 'running'], ['queued', 'queued'], ['finished', 'finished']],
          view.state, (value) => { view.state = value; refresh(); }),
        filterButtons('Kind', [['all', 'all'], ...[...new Set(all.map((job) => jobKind(job.summary)))].sort().map((kind) => [kind, kind])],
          view.kind, (value) => { view.kind = value; refresh(); })),
      shown.length ? table(JOB_HEADINGS, jobRows(shown)) : el('p', { class: 'note', text: 'No job in the list matches.' }),
      el('p', { class: 'note', text: `The list holds every running job, the next ${count(j.queued.length)} queued jobs${more > 0 ? ` of ${count(j.queued_count)}` : ''} and the last ${count(j.finished.length)} finished ones. Any job that has started has its own page, by its number.` })),
  ];
}

// The log of the job page: what has been fetched so far.
const log = { key: null, full: 0, tail: new Uint8Array(0), partial: null, skipped: 0, all: false, follow: true };

/** Splits bytes into what is whole UTF-8 and an unfinished character at
 * the end, which belongs with the bytes that follow. */
function wholeCharacters(bytes) {
  let end = bytes.length;
  for (let back = 1; back <= Math.min(3, bytes.length); back++) {
    const byte = bytes[bytes.length - back];
    if ((byte & 0xc0) === 0x80) continue;
    const needs = byte >= 0xf0 ? 4 : byte >= 0xe0 ? 3 : byte >= 0xc0 ? 2 : 1;
    if (needs > back) end = bytes.length - back;
    break;
  }
  return [bytes.subarray(0, end), bytes.subarray(end)];
}

function joined(first, second) {
  const bytes = new Uint8Array(first.length + second.length);
  bytes.set(first);
  bytes.set(second, first.length);
  return bytes;
}

async function fetchSegment(job, attempt, index, changing) {
  const response = await fetch(`logs/${job}/${attempt}/${index}.txt`, changing ? { cache: 'no-store' } : {});
  if (!response.ok) throw new Error(`a piece of the log is missing (${response.status})`);
  return new Uint8Array(await response.arrayBuffer());
}

/** Brings the shown log up to what the job's record says is published. */
async function updateLog(record, pre) {
  const { attempt, bytes, segment_bytes: size } = record.log;
  const key = `${record.job_id}/${attempt}`;
  const decoder = new TextDecoder();
  if (log.key !== key) {
    Object.assign(log, { key, full: 0, tail: new Uint8Array(0), skipped: 0 });
    pre.textContent = '';
    log.partial = null;
    const fullSegments = Math.floor(bytes / size);
    // A long log starts at its end; the rest is fetched when asked for.
    if (!log.all && fullSegments > FIRST_LOG_SEGMENTS) log.full = log.skipped = fullSegments - FIRST_LOG_SEGMENTS;
  }
  const fullSegments = Math.floor(bytes / size);
  for (; log.full < fullSegments; log.full++) {
    const [whole, tail] = wholeCharacters(joined(log.tail, await fetchSegment(record.job_id, attempt, log.full, false)));
    log.tail = tail.slice();
    if (log.partial) { log.partial.remove(); log.partial = null; }
    pre.append(decoder.decode(whole));
  }
  if (bytes > fullSegments * size) {
    const piece = joined(log.tail, await fetchSegment(record.job_id, attempt, fullSegments, true));
    const text = document.createTextNode(decoder.decode(piece));
    if (log.partial) log.partial.replaceWith(text); else pre.append(text);
    log.partial = text;
  }
}

async function wholeLog(record) {
  const { attempt, bytes, segment_bytes: size } = record.log;
  const pieces = [];
  for (let index = 0; index * size < bytes; index++) pieces.push(await fetchSegment(record.job_id, attempt, index, true));
  const link = el('a', { href: URL.createObjectURL(new Blob(pieces, { type: 'text/plain' })), download: `job-${record.job_id}-attempt-${attempt}.txt` });
  link.click();
  URL.revokeObjectURL(link.href);
}

const jobView = { pre: null };

async function job() {
  const id = query.get('id');
  if (!id || !/^[0-9]+$/.test(id)) return [el('h1', { text: 'Job' }), el('p', { class: 'note', text: 'The address names no job.' })];
  const fetched = await fetchJson(`data/jobs/${id}.json`);
  if (!fetched) {
    const list = await fetchJson('data/jobs.json');
    const queued = list && list.value.queued.find((entry) => String(entry.job_id) === id);
    return [el('h1', { text: `Job ${id}` }), el('p', { class: 'note', text: queued
      ? `This job is queued: ${jobTitle(queued.summary)}. Its page appears when a worker takes it.`
      : 'Nothing is published about this job. It may be queued and not started, or it may not exist.' })];
  }
  const r = fetched.value;
  document.title = `Job ${r.job_id}`;
  refreshSeconds = r.state === 'running' ? RUNNING_JOB_REFRESH_SECONDS : REFRESH_SECONDS;
  const view = jobView;
  if (!view.pre) {
    view.pre = el('pre', { class: 'console', tabindex: '0', 'aria-label': 'Console output' });
  }
  const scrolled = view.pre.scrollTop;
  if (!r.log.withheld) {
    try {
      await updateLog(r, view.pre);
    } catch (error) {
      view.pre.append(`\n[${error.message}]\n`);
    }
  }
  // Drawing the page again puts the console back at its top.
  setTimeout(() => { view.pre.scrollTop = log.follow ? view.pre.scrollHeight : scrolled; }, 0);
  const parameters = Object.entries((r.summary && r.summary.parameters) || {});
  const detail = (name, value) => [el('dt', { text: name }), el('dd', {}, value)];
  const followButton = el('button', {
    type: 'button', 'aria-pressed': String(log.follow), text: 'Follow',
    on: { click: () => { log.follow = !log.follow; refresh(); } },
  });
  const parts = [
    el('div', { class: 'head' }, el('h1', { text: `Job ${r.job_id}` }), statePill(jobState(r)),
      el('span', { class: 'quiet', text: `${jobTitle(r.summary)} on ${r.os}/${r.arch}` })),
    el('div', { class: 'columns' },
      el('div', { class: 'side' },
        el('section', { class: 'panel' }, el('h2', { text: 'Details' }), el('dl', {},
          detail('Pool', r.pool),
          detail('Worker', r.worker || 'none yet'),
          detail('Attempt', `${r.attempt}${r.infrastructure_failures ? `, after ${plural(r.infrastructure_failures, 'infrastructure failure', 'infrastructure failures')}` : ''}`),
          detail('Queued', when(r.created_at)),
          detail('Started', r.started_at ? when(r.started_at) : 'not yet'),
          detail('Finished', r.finished_at ? when(r.finished_at) : 'not yet'),
          r.exit_code !== null ? detail('Exit status', String(r.exit_code)) : null,
          r.message ? detail('Message', r.message) : null,
          r.cancel_requested ? detail('Cancellation', 'asked for') : null,
          r.summary && r.summary.command && r.summary.command.length ? detail('Command', el('span', { class: 'mono', text: r.summary.command.join(' ') })) : null)),
        parameters.length ? el('section', { class: 'panel' }, el('h2', { text: 'Parameters' }), el('dl', {},
          parameters.map(([name, value]) => detail(name, el('span', { class: 'mono', text: String(value) }))))) : null,
        el('section', { class: 'panel' }, el('h2', { text: 'Artifacts' }),
          r.artifacts.length ? table(['File', el('th', { scope: 'col', class: 'n', text: 'Bytes' })],
            r.artifacts.map((a) => el('tr', {}, el('td', { class: 'mono wrap', text: a.path }), el('td', { class: 'n', text: count(a.size) }))))
            : el('p', { class: 'note', text: r.state === 'finished' ? 'None.' : 'Listed when the job finishes.' }))),
      el('section', { class: 'panel wide' },
        el('div', { class: 'head' }, el('h2', { text: 'Console output' }),
          el('span', { class: 'quiet', text: r.log.withheld ? 'not published: the job reads a private file'
            : `${count(r.log.bytes)} bytes${r.state === 'running' ? ', following the job' : ''}` }),
          el('div', { class: 'filters right' },
            followButton,
            r.log.bytes ? el('button', { type: 'button', text: 'Save the whole log', on: { click: () => wholeLog(r) } }) : null)),
        log.skipped ? el('button', {
          type: 'button', text: `Show the ${count(log.skipped * r.log.segment_bytes)} bytes before this`,
          on: { click: () => { log.all = true; log.key = null; log.follow = false; refresh(); } },
        }) : null,
        view.pre)),
  ];
  return parts;
}

/** A number of bytes in words, in units of 1000. */
function bytes(n) {
  if (n === null || n === undefined) return '';
  const units = ['bytes', 'kB', 'MB', 'GB', 'TB'];
  let value = Number(n);
  let unit = 0;
  while (value >= 1000 && unit + 1 < units.length) { value /= 1000; unit += 1; }
  return `${unit === 0 || value >= 10 ? Math.round(value) : value.toFixed(1)} ${units[unit]}`;
}

/** How full a disk is, in percent, rounded down so that 100 means full. */
function fullPercent(disk) {
  return disk.total_bytes > 0 ? 100 - Math.floor((disk.free_bytes * 100) / disk.total_bytes) : 0;
}

async function workers() {
  const fetched = await fetchJson('data/workers.json');
  if (!fetched) return [el('h1', { text: 'Workers' }), el('p', { class: 'note', text: 'Nothing is published yet.' })];
  const list = fetched.value.workers;
  const written = Date.parse(fetched.value.written_at);
  const rows = list.map((worker) => {
    const health = worker.health || {};
    const disks = (health.disks || []).slice().sort((a, b) => fullPercent(b) - fullPercent(a));
    const busy = health.load1 !== null && health.load1 !== undefined
      ? `${health.load1.toFixed(2)}${health.cpus ? ` on ${health.cpus}` : ''}`
      : (health.cpu_percent !== null && health.cpu_percent !== undefined ? `${Math.round(health.cpu_percent)}%` : '');
    const problems = worker.problems || [];
    return el('tr', {},
      el('td', {}, worker.machine
        ? el('a', { href: `worker.html?machine=${encodeURIComponent(worker.machine)}`, text: worker.name })
        : worker.name),
      el('td', { class: 'n', text: String(worker.worker_id) }),
      el('td', { text: worker.pool }),
      el('td', { text: `${worker.os}/${worker.arch}` }),
      el('td', {}, statePill(worker.state)),
      el('td', {}, jobLink(worker.job_id)),
      el('td', { class: 'n', text: busy }),
      el('td', { class: 'n', text: health.memory_total_bytes ? `${bytes(health.memory_available_bytes)} of ${bytes(health.memory_total_bytes)}` : '' }),
      el('td', { class: 'wrap' }, disks.map((disk) => el('div', {},
        el('span', { class: 'mono', text: disk.path }), ` ${fullPercent(disk)}% full, ${bytes(disk.free_bytes)} left`))),
      el('td', { class: worker.state === 'silent' ? 'bad' : '', text: `${span((written - Date.parse(worker.last_seen_at)) / 1000)} before` }),
      el('td', { class: problems.length ? 'bad wrap' : 'wrap', text: problems.join('; ') }));
  });
  const silentAfter = fetched.value.silent_after_seconds || 30;
  return [
    el('div', { class: 'head' }, el('h1', { text: 'Workers' }),
      el('span', { class: 'quiet', text: plural(list.length, 'worker', 'workers') })),
    el('section', { class: 'panel' },
      rows.length ? table(['Name', el('th', { scope: 'col', class: 'n', text: 'Number' }), 'Pool', 'Platform', 'State', 'Job',
        el('th', { scope: 'col', class: 'n', text: 'Load' }), el('th', { scope: 'col', class: 'n', text: 'Memory available' }),
        'Disks', 'Last call', 'Problems'], rows)
        : el('p', { class: 'note', text: 'No worker has called in the last hour.' }),
      el('p', { class: 'note', text: `A worker is shown as silent when it has not called for ${silentAfter} seconds, and stays in the list, as a problem, until it calls again, is drained, or its token is revoked. A worker that starts again takes the place of its earlier entry. Load is the load average over a minute beside the number of processors, or the share of the processors in use where the system has no load average. The name of a worker leads to the history of its machine.` })),
  ];
}

// ---------------------------------------------------------------------
// The System page
// ---------------------------------------------------------------------

const SVG = 'http://www.w3.org/2000/svg';

function svg(tag, attributes) {
  const node = document.createElementNS(SVG, tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  return node;
}

function clock(seconds) {
  return new Date(seconds * 1000).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
}

/** A time some days back: the date and the hour. */
function dayClock(seconds) {
  return new Date(seconds * 1000).toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false });
}

/** One measure over time: a line from zero, the newest value in words,
 * and the value under the pointer. `points` are [time, value] pairs. A
 * value may also be the lowest, the mean and the highest of a stretch
 * of time: the line is then the mean, over a band from lowest to highest.
 * `time` puts a time in words. */
function chart(title, points, format, interval, time = clock) {
  const W = 300;
  const H = 72;
  const known = points
    .filter((point) => point[1] !== null && point[1] !== undefined)
    .map(([at, value]) => (Array.isArray(value)
      ? { at, value: value[1], low: value[0], high: value[2], band: true }
      : { at, value, low: value, high: value, band: false }));
  const told = (point) => (point.band && point.low !== point.high
    ? `${format(point.value)} (${format(point.low)} to ${format(point.high)})` : format(point.value));
  const figure = el('figure', { class: 'panel chart' });
  const latest = known.length ? known[known.length - 1] : null;
  figure.append(el('figcaption', {},
    el('span', { class: 'label', text: title }),
    el('span', { class: 'value', text: latest ? format(latest.value) : 'no samples' })));
  if (known.length < 2) return figure;
  const first = known[0].at;
  const last = Math.max(latest.at, first + 1);
  const top = Math.max(...known.map((point) => point.high)) || 1;
  const x = (at) => ((at - first) / (last - first)) * W;
  const y = (value) => H - 1 - (value / top) * (H - 6);
  // A gap in the samples, when the coordinator was stopped, is a gap in the line.
  const runs = [];
  let before = null;
  for (const point of known) {
    if (before === null || point.at - before > interval * 3) runs.push([]);
    runs[runs.length - 1].push(point);
    before = point.at;
  }
  const spot = (at, value) => `${x(at).toFixed(1)} ${y(value).toFixed(1)}`;
  const plot = svg('svg', { viewBox: `0 0 ${W} ${H}`, preserveAspectRatio: 'none', role: 'img',
    'aria-label': `${title}: now ${format(latest.value)}, at most ${format(top)} since ${time(first)}` });
  plot.append(svg('line', { class: 'base', x1: 0, x2: W, y1: H - 1, y2: H - 1 }));
  if (known.some((point) => point.band)) {
    plot.append(svg('path', { class: 'band', d: runs.map((run) =>
      `M${run.map((point) => spot(point.at, point.high)).join('L')}L${run.slice().reverse().map((point) => spot(point.at, point.low)).join('L')}Z`).join('') }));
  }
  plot.append(svg('path', { class: 'line', d: runs.map((run) => `M${run.map((point) => spot(point.at, point.value)).join('L')}`).join('') }));
  const cross = svg('line', { class: 'cross', y1: 0, y2: H, x1: 0, x2: 0, visibility: 'hidden' });
  plot.append(cross);
  const under = el('span', { class: 'told quiet', text: `0 to ${format(top)}` });
  const rest = under.textContent;
  const point = (event) => {
    const box = plot.getBoundingClientRect();
    const at = first + ((event.clientX - box.left) / box.width) * (last - first);
    let near = known[0];
    for (const candidate of known) if (Math.abs(candidate.at - at) < Math.abs(near.at - at)) near = candidate;
    cross.setAttribute('x1', x(near.at));
    cross.setAttribute('x2', x(near.at));
    cross.setAttribute('visibility', 'visible');
    under.textContent = `${time(near.at)}: ${told(near)}`;
  };
  plot.addEventListener('pointermove', point);
  plot.addEventListener('pointerdown', point);
  plot.addEventListener('pointerleave', () => { cross.setAttribute('visibility', 'hidden'); under.textContent = rest; });
  figure.append(plot, el('div', { class: 'axis quiet' },
    el('span', { text: time(first) }), under, el('span', { text: time(latest.at) })));
  return figure;
}

/** The choice between the last day and the last 30 days. */
function rangeButtons(view) {
  return filterButtons('History', [['day', 'Last day'], ['month', 'Last 30 days']],
    view.range, (value) => { view.range = value; refresh(); });
}

/** The mean of what a cell of history holds: a number, or the lowest,
 * the mean and the highest. */
function middle(value) {
  return Array.isArray(value) ? value[1] : value;
}

/** The numbers of a history as a table, newest first: one row for each
 * hour of a day of samples, or the mean of each day of 30 days of hours.
 * `measures` are [title, index of the column, format]. */
function historyTable(view, rows, measures, month) {
  const groups = new Map();
  for (const row of rows) {
    const date = new Date(row[0] * 1000);
    const key = month ? date.toDateString() : Math.floor(row[0] / 3600);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(row);
  }
  const lines = [...groups.values()].reverse().map((group) => el('tr', {},
    el('td', {}, month
      ? new Date(group[0][0] * 1000).toLocaleDateString([], { month: 'short', day: 'numeric' })
      : when(new Date(group[group.length - 1][0] * 1000).toISOString())),
    measures.map(([, index, format]) => {
      // A day is the mean of its hours; an hour is its newest sample.
      const values = (month ? group : group.slice(-1)).map((row) => middle(row[index]))
        .filter((value) => value !== null && value !== undefined);
      return el('td', { class: 'n', text: values.length ? format(values.reduce((a, b) => a + b, 0) / values.length) : '' });
    })));
  const details = el('details', { class: 'panel', open: view.numbers },
    el('summary', { text: month ? 'The numbers, the mean of each day' : 'The numbers, one row for each hour' }),
    table(['Time', ...measures.map(([title]) => el('th', { scope: 'col', class: 'n', text: title }))], lines));
  details.addEventListener('toggle', () => { view.numbers = details.open; });
  return details;
}

const systemView = { numbers: false, range: 'day' };

async function system() {
  const fetched = await fetchJson('data/health.json');
  if (!fetched) return [el('h1', { text: 'System' }), el('p', { class: 'note', text: 'Nothing is published yet.' })];
  const { problems, current } = fetched.value;
  const month = systemView.range === 'month';
  const monthly = month ? await fetchJson('data/health-month.json') : null;
  const history = monthly ? monthly.value : fetched.value.history;
  const parts = [el('h1', { text: 'System' })];
  parts.push(el('section', { class: 'panel', 'aria-label': 'Problems' },
    el('div', { class: 'head' }, el('h2', { text: 'Problems' }),
      problems.length ? pill(plural(problems.length, 'problem', 'problems'), 'bad') : pill('None', 'ok')),
    problems.length
      ? el('ul', { class: 'problems' }, problems.map((problem) => el('li', {},
        problem.text, problem.worker_id ? [' ', el('a', { href: 'workers.html', text: 'Workers' })] : null)))
      : el('p', { class: 'note', text: 'Nothing is wrong with the coordinator, the database, the queue or the workers, as far as they are measured.' })));
  if (!current) {
    parts.push(el('p', { class: 'note', text: 'The coordinator has not sampled itself yet.' }));
    return parts;
  }
  const machine = current.coordinator.machine || {};
  const disk = (machine.disks || [])[0];
  const fact = (label, value) => [el('dt', { text: label }), el('dd', { text: value })];
  parts.push(el('section', { class: 'tiles', 'aria-label': 'Now' },
    el('div', { class: 'panel' }, el('h2', { text: 'Coordinator' }), el('dl', {},
      fact('Running for', span(current.coordinator.uptime_seconds)),
      fact('Memory it holds', bytes(current.coordinator.memory_rss_bytes) || 'not known'),
      fact('Last reconciler step', `${count(current.coordinator.reconcile_ms)} ms`))),
    el('div', { class: 'panel' }, el('h2', { text: 'Its machine' }), el('dl', {},
      fact('Load', machine.load1 !== null && machine.load1 !== undefined ? `${machine.load1.toFixed(2)} on ${machine.cpus} processors` : 'not known'),
      fact('Memory available', machine.memory_total_bytes ? `${bytes(machine.memory_available_bytes)} of ${bytes(machine.memory_total_bytes)}` : 'not known'),
      fact('Disk of the data directory', disk ? `${fullPercent(disk)}% full, ${bytes(disk.free_bytes)} left` : 'not known'))),
    el('div', { class: 'panel' }, el('h2', { text: 'Database' }), el('dl', {},
      fact('Size', bytes(current.database.size_bytes)),
      fact('Connections', `${count(current.database.connections)} of ${count(current.database.max_connections)}`),
      fact('Answer time', `${current.database.round_trip_ms.toFixed(1)} ms`))),
    el('div', { class: 'panel' }, el('h2', { text: 'Work' }), el('dl', {},
      fact('Jobs', `${count(current.jobs.queued)} queued, ${count(current.jobs.running)} running`),
      fact('Workers', `${count(current.workers.online)} online, ${count(current.workers.silent)} silent`),
      fact('Jobs waiting to be published', count(current.publisher.jobs_waiting))))));
  parts.push(el('p', { class: 'note' }, 'Sampled ', when(new Date(current.at * 1000).toISOString()),
    `, and every ${span(fetched.value.history.interval_seconds)}. The problems above are worked out each time the state is published.`));

  const column = (name) => history.columns.indexOf(name);
  const series = (name) => history.rows.map((row) => [row[0], row[column(name)]]);
  const whole = (n) => count(Math.round(n));
  const charts = [
    ['Jobs queued', 'jobs_queued', whole],
    ['Jobs running', 'jobs_running', whole],
    ['Workers online', 'workers_online', whole],
    ['Workers silent', 'workers_silent', whole],
    ['Load of the coordinator’s machine', 'load1', (n) => n.toFixed(2)],
    ['Memory available on it', 'memory_available_bytes', bytes],
    ['Disk left for the data directory', 'disk_free_bytes', bytes],
    ['Memory the coordinator holds', 'memory_rss_bytes', bytes],
    ['Size of the database', 'database_size_bytes', bytes],
    ['Database connections', 'database_connections', whole],
    ['Database answer time', 'database_round_trip_ms', (n) => `${n.toFixed(1)} ms`],
    ['Jobs waiting to be published', 'jobs_waiting_to_publish', whole],
  ];
  parts.push(el('div', { class: 'head' }, el('h2', { text: month ? 'The last 30 days' : 'The last day' }),
    el('div', { class: 'right' }, rangeButtons(systemView))));
  if (month) {
    parts.push(el('p', { class: 'note', text: history.rows.length
      ? 'Each point is an hour: the line is the mean of the hour, over a band from its lowest to its highest sample.'
      : 'No hour has been summarized yet. The first appears when the hour the coordinator started in is over.' }));
  }
  parts.push(el('section', { class: 'charts', 'aria-label': month ? 'The last 30 days' : 'The last day' },
    charts.map(([title, name, format]) => chart(title, series(name), format, history.interval_seconds, month ? dayClock : clock))));
  parts.push(historyTable(systemView, history.rows,
    charts.map(([title, name, format]) => [title, column(name), format]), month));
  return parts;
}

// ---------------------------------------------------------------------
// The page of one worker's machine
// ---------------------------------------------------------------------

const workerView = { numbers: false, range: 'day' };

async function worker() {
  const machine = query.get('machine');
  if (!machine || !/^[0-9a-f]{16}$/.test(machine)) {
    return [el('h1', { text: 'Worker' }), el('p', { class: 'note', text: 'The address names no worker.' })];
  }
  const month = workerView.range === 'month';
  const [list, fetched] = await Promise.all([
    fetchJson('data/workers.json'),
    fetchJson(`data/machines/${machine}/${month ? 'month' : 'day'}.json`),
  ]);
  const now = list ? list.value.workers.find((entry) => entry.machine === machine) : null;
  if (!fetched && !now) {
    return [el('h1', { text: 'Worker' }), el('p', { class: 'note', text: 'Nothing is published about this worker.' })];
  }
  const about = now || fetched.value;
  document.title = `Worker ${about.name}`;
  const parts = [el('div', { class: 'head' }, el('h1', { text: about.name }),
    now ? statePill(now.state) : pill('not listed', 'idle'),
    el('span', { class: 'quiet', text: `pool ${about.pool}, ${about.os}/${about.arch}${now ? `, worker ${now.worker_id}` : ''}` }),
    el('a', { class: 'right', href: 'workers.html', text: 'All workers' }))];
  if (now) {
    const health = now.health || {};
    const fact = (label, value) => [el('dt', { text: label }), el('dd', {}, value)];
    const problems = now.problems || [];
    parts.push(el('section', { class: 'tiles', 'aria-label': 'Now' },
      el('div', { class: 'panel' }, el('h2', { text: 'Now' }), el('dl', {},
        fact('Job', now.job_id ? jobLink(now.job_id) : 'none'),
        fact('Last call', when(now.last_seen_at)),
        fact('Registered', when(now.registered_at)))),
      el('div', { class: 'panel' }, el('h2', { text: 'Its machine' }), el('dl', {},
        fact('Load', health.load1 !== null && health.load1 !== undefined ? `${health.load1.toFixed(2)}${health.cpus ? ` on ${health.cpus} processors` : ''}`
          : (health.cpu_percent !== null && health.cpu_percent !== undefined ? `${Math.round(health.cpu_percent)}% of the processors` : 'not known')),
        fact('Memory available', health.memory_total_bytes ? `${bytes(health.memory_available_bytes)} of ${bytes(health.memory_total_bytes)}` : 'not known'),
        fact('Disks', (health.disks || []).length ? (health.disks || []).map((disk) => el('div', {},
          el('span', { class: 'mono', text: disk.path }), ` ${fullPercent(disk)}% full, ${bytes(disk.free_bytes)} left`)) : 'not known'))),
      el('div', { class: 'panel', 'aria-label': 'Problems' },
        el('div', { class: 'head' }, el('h2', { text: 'Problems' }),
          problems.length ? pill(plural(problems.length, 'problem', 'problems'), 'bad') : pill('None', 'ok')),
        problems.length ? el('ul', { class: 'problems' }, problems.map((text) => el('li', { text })))
          : el('p', { class: 'note', text: 'Nothing is wrong with this worker, as far as it is measured.' }))));
  } else {
    parts.push(el('p', { class: 'note', text: 'This worker is not in the list of workers: it was stopped, or its token was revoked. What follows is the last history published for it.' }));
  }
  parts.push(el('div', { class: 'head' }, el('h2', { text: month ? 'The last 30 days' : 'The last day' }),
    el('div', { class: 'right' }, rangeButtons(workerView))));
  if (!fetched || !fetched.value.rows.length) {
    parts.push(el('p', { class: 'note', text: month
      ? 'No hour has been summarized for this worker yet. The first appears when an hour in which it called is over.'
      : 'No history is published for this worker yet.' }));
    return parts;
  }
  const history = fetched.value;
  const measures = [];
  history.columns.forEach((name, index) => {
    if (name === 'load1') measures.push(['Load', index, (n) => n.toFixed(2)]);
    else if (name === 'cpu_percent') measures.push(['Processors in use', index, (n) => `${Math.round(n)}%`]);
    else if (name === 'memory_available_bytes') measures.push(['Memory available', index, bytes]);
    else if (name.startsWith('disk_free_bytes:')) measures.push([`Disk left on ${name.slice('disk_free_bytes:'.length)}`, index, bytes]);
  });
  // A measure this machine never gave has no chart.
  const given = measures.filter(([, index]) => history.rows.some((row) => row[index] !== null && row[index] !== undefined));
  parts.push(el('p', { class: 'note' }, month
    ? 'Each point is an hour: the line is the mean of the hour, over a band from its lowest to its highest sample. '
    : `One sample every ${span(history.interval_seconds)}. `,
  'Written ', when(history.written_at), '; the history is written every few minutes, so it is behind what is shown above.'));
  parts.push(el('section', { class: 'charts', 'aria-label': month ? 'The last 30 days' : 'The last day' },
    given.map(([title, index, format]) => chart(title, history.rows.map((row) => [row[0], row[index]]), format,
      history.interval_seconds, month ? dayClock : clock))));
  parts.push(historyTable(workerView, history.rows, given, month));
  return parts;
}

// ---------------------------------------------------------------------
// Drawing and refreshing
// ---------------------------------------------------------------------

const pages = { index: home, distribution, jobs, job, workers, system, worker };
let drawing = false;
let refreshSeconds = ['system', 'workers'].includes(document.body.dataset.page) ? HEALTH_REFRESH_SECONDS : REFRESH_SECONDS;
let timer = null;

async function refresh() {
  if (drawing) return;
  drawing = true;
  try {
    const parts = await pages[document.body.dataset.page]();
    if (parts) main.replaceChildren(...parts.flat().filter(Boolean));
  } catch (error) {
    main.replaceChildren(el('p', { class: 'note', text: `The published data cannot be read: ${error.message}` }));
  } finally {
    drawing = false;
  }
  heartbeat();
  clearTimeout(timer);
  timer = setTimeout(refresh, refreshSeconds * 1000);
}

for (const link of document.querySelectorAll('.top nav a')) {
  if (link.dataset.nav === document.body.dataset.nav) link.setAttribute('aria-current', 'page');
}
refresh();

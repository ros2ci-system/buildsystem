// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

// The site reads what the coordinator publishes: every address it reads
// is relative to this file, so the site works from any folder of any
// static host. Everything read is shown as text, never as markup, because
// job logs and names come from outside.
//
// The controls are the one exception to reading only. They call the
// coordinator's admin API, at the address the coordinator publishes in
// data/site.json, with a token the visitor pastes. The token is kept in
// this browser tab and is sent to that address and nowhere else: see
// call() below, which is the only place it is used.

'use strict';

const REFRESH_SECONDS = 15;
// The page of a job that is running looks more often, to follow its log.
const RUNNING_JOB_REFRESH_SECONDS = 5;
// The pages that show whether something is wrong are also read more often.
const HEALTH_REFRESH_SECONDS = 5;
const STALE_SECONDS = 120;
// How many packages a distribution's list shows at a time.
const PACKAGES_PER_PAGE = 100;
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
  blocked: 'idle', cancelled: 'idle', unsupported: 'idle',
  passed: 'ok', failed: 'bad', silent: 'bad', disconnected: 'idle', timeout: 'bad', infrastructure_failure: 'bad', build_failure: 'bad',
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
  if (parameters.project) return 'tool build';
  if (summary.kind === 'image_build') return 'image build';
  return 'other';
}

/** What a job is, in a few words. */
function jobTitle(summary) {
  if (!summary) return '';
  const parameters = summary.parameters || {};
  const kind = jobKind(summary);
  if (kind === 'other') return (summary.command || []).join(' ');
  // A package build names its package; a tool build its project; a
  // source archive job its repository; a tool archive job its tool.
  const named = parameters.package ? '' : (parameters.project || parameters.repository || parameters.name);
  const subject = parameters.package
    || (typeof named === 'string' && named ? `${named} ${parameters.version || ''}`.trim() : '');
  const distro = parameters.rosdistro ? ` (${parameters.rosdistro})` : '';
  return subject ? `${kind}: ${subject}${distro}` : `${kind}${distro}`;
}

/** The target a job builds for, when its description names one. */
function jobTarget(summary) {
  const target = summary && summary.parameters && summary.parameters.target;
  return typeof target === 'string' ? target : '';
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
// Control: calls to the coordinator with a token
// ---------------------------------------------------------------------

const TOKEN_KEY = 'ros2ci-token';
const ME_KEY = 'ros2ci-me';
const CLASSES = ['submitter', 'operator', 'admin'];
const ARTICLES = { submitter: 'a submitter', operator: 'an operator', admin: 'an admin' };
const TOKEN_NOTE = 'The token stays in this browser tab and is sent only to the coordinator.';

// `api` is where the coordinator takes calls, or null when the site has
// no controls. `panel` is what is being asked, `node` its element, which
// outlives each redrawing of the page, and `done` what was done last.
const control = { api: undefined, panel: null, node: null, done: null };

/** What the tab remembers; nothing when the browser keeps no storage. */
function remembered(key) {
  try { return sessionStorage.getItem(key) || ''; } catch (error) { return ''; }
}

function remember(key, value) {
  try {
    if (value) sessionStorage.setItem(key, value); else sessionStorage.removeItem(key);
  } catch (error) { /* The token is then asked for each time. */ }
}

/** Who the held token is, as the coordinator said: null when none is held. */
function me() {
  try { return JSON.parse(remembered(ME_KEY)) || null; } catch (error) { return null; }
}

function forgetToken() {
  remember(TOKEN_KEY, '');
  remember(ME_KEY, '');
  showToken();
}

/** Shows in the top bar whether this tab holds a token. */
function showToken() {
  const top = document.querySelector('.top');
  let chip = document.getElementById('token');
  const who = me();
  if (!who) {
    if (chip) chip.remove();
    return;
  }
  if (!chip) {
    chip = el('span', { id: 'token', class: 'token' });
    top.insertBefore(chip, document.getElementById('updated'));
  }
  chip.replaceChildren(
    el('span', { text: `Token ${who.name}, ${who.class}` }),
    el('button', { type: 'button', class: 'small', text: 'Forget token', on: { click: () => { forgetToken(); redrawAll(); } } }));
}

/** Calls the coordinator. This is the only place the token is used, and
 * the coordinator's address the only place it is sent. */
async function call(token, method, path, body) {
  let response;
  try {
    response = await fetch(control.api + path, {
      method,
      cache: 'no-store',
      credentials: 'omit',
      referrerPolicy: 'no-referrer',
      headers: body === undefined
        ? { Authorization: `Bearer ${token}` }
        : { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (error) {
    throw new Error('The coordinator could not be reached. After several calls from one address without a valid token, it does not answer that address for a minute.');
  }
  let value = null;
  try { value = await response.json(); } catch (error) { /* No JSON: the status says enough. */ }
  if (response.status === 401) {
    forgetToken();
    throw new Error('The coordinator does not know this token.');
  }
  if (!response.ok) throw new Error((value && value.error) || `The coordinator answered ${response.status}.`);
  return value;
}

/** Asks the coordinator whose token this is, and keeps both in the tab. */
async function checkToken(token) {
  if (!token) throw new Error('Paste a token.');
  const who = await call(token, 'GET', '/admin/v1/whoami');
  remember(TOKEN_KEY, token);
  remember(ME_KEY, JSON.stringify(who));
  showToken();
  return who;
}

/** Draws every page again, also the ones that keep what they drew. */
function redrawAll() {
  distributionView.written = null;
  submitView.drawn = false;
  refresh();
}

function button(text, kind, click) {
  return el('button', { type: 'button', class: kind, text, on: { click } });
}

/** A labelled field of a form. `field` has name, label, type (text,
 * number, bool or choice), value, choices and help. Returns the element
 * and a function that reads it. */
function formField(field, id) {
  let input;
  if (field.type === 'bool') {
    input = el('input', { id, type: 'checkbox', checked: field.value === true });
  } else if (field.type === 'choice') {
    input = el('select', { id }, field.choices.map((choice) =>
      el('option', { value: choice, selected: choice === field.value, text: choice })));
  } else {
    input = el('input', {
      id, type: field.type === 'number' ? 'number' : (field.type === 'secret' ? 'password' : 'text'),
      autocomplete: 'off', value: field.value === undefined || field.value === null ? '' : String(field.value),
    });
  }
  const read = () => {
    if (field.type === 'bool') return input.checked;
    if (field.type === 'number') return input.value.trim() === '' ? null : Number(input.value);
    return input.value;
  };
  const node = el('div', { class: field.type === 'bool' ? 'field check' : 'field' },
    el('label', { for: id, text: field.label }), input,
    field.help ? el('span', { class: 'quiet', text: field.help }) : null);
  return { node, read, input };
}

/** Opens the panel that asks before something is done. `ask` has:
 * title, text, need (the class of token it takes), confirm (the words
 * on the button), fields, and run(token, values), which makes the call
 * and returns what to say when it is done: text or an element. run may
 * instead return { more, confirm, run } to show something first and ask
 * once more. */
function ask(spec) {
  control.done = null;
  control.panel = spec;
  const who = me();
  const fields = (spec.fields || []).map((field, index) => ({ field, ...formField(field, `ask-${index}`) }));
  const tokenField = who ? null : formField({ type: 'secret', label: `${spec.need[0].toUpperCase()}${spec.need.slice(1)} token` }, 'ask-token');
  const more = el('div', {});
  const trouble = el('p', { class: 'trouble', role: 'alert', hidden: true });
  let run = spec.run;
  const confirm = button(spec.confirm, 'primary', async () => {
    trouble.hidden = true;
    confirm.disabled = true;
    try {
      const token = who ? remembered(TOKEN_KEY) : tokenField.read().trim();
      const caller = who || await checkToken(token);
      if (CLASSES.indexOf(caller.class) < CLASSES.indexOf(spec.need)) {
        throw new Error(`This needs ${ARTICLES[spec.need]} token; this is ${ARTICLES[caller.class]} token.`);
      }
      const values = {};
      for (const { field, read } of fields) values[field.name] = read();
      const result = await run(token, values);
      if (result && result.run) {
        // Something to look at first, and one more question.
        more.replaceChildren(result.more);
        confirm.textContent = result.confirm;
        run = result.run;
        for (const { input } of fields) input.disabled = true;
        if (tokenField) tokenField.node.hidden = true;
        return;
      }
      control.done = result || 'Done.';
      control.panel = null;
      control.node = null;
      redrawAll();
    } catch (error) {
      trouble.textContent = error.message;
      trouble.hidden = false;
      // A token the coordinator does not know is asked for again.
      if (!me() && who) { control.node = null; ask(spec); control.node.querySelector('.trouble').textContent = error.message; control.node.querySelector('.trouble').hidden = false; }
    } finally {
      confirm.disabled = false;
    }
  });
  control.node = el('section', { class: 'panel confirm', 'aria-label': 'Confirm' },
    el('h2', { text: spec.title }),
    spec.text ? el('p', { class: 'note-plain', text: spec.text }) : null,
    more,
    el('div', { class: 'form' }, fields.map(({ node }) => node), tokenField ? tokenField.node : null),
    who ? el('p', { class: 'quiet', text: `With token ${who.name}, ${who.class}.` }) : null,
    el('div', { class: 'filters' }, confirm,
      button('Never mind', '', () => { control.panel = null; control.node = null; redrawAll(); })),
    trouble,
    el('p', { class: 'quiet', text: `${TOKEN_NOTE} Without a valid token the coordinator answers 401.` }));
  redrawAll();
  setTimeout(() => {
    const first = control.node && control.node.querySelector('input:not([disabled]), select');
    (first || confirm).focus();
  }, 0);
}

/** The panel that asks, or what was done last: for each page to show
 * below its heading. */
function controlParts() {
  if (control.node) return [control.node];
  if (control.done) {
    return [el('p', { class: 'done', role: 'status' }, control.done,
      ' The pages show it within 15 seconds.')];
  }
  return [];
}

/** Text with each job it names made a link. */
function withJobLinks(text) {
  return String(text).split(/(\bjob \d+)/).map((part) => {
    const found = /^job (\d+)$/.exec(part);
    return found ? ['job ', jobLink(found[1])] : part;
  });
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
    el('td', { text: jobTarget(job.summary) }),
    el('td', { text: `${job.os}/${job.arch}` }),
    el('td', { text: job.pool }),
    el('td', {}, statePill(jobState(job))),
    el('td', { text: job.worker || '' }),
    el('td', {}, when(job.started_at || job.created_at)),
    el('td', { text: job.started_at && job.finished_at ? span((Date.parse(job.finished_at) - Date.parse(job.started_at)) / 1000) : '' })));
}

const JOB_HEADINGS = ['Job', 'What', 'Target', 'Platform', 'Pool', 'State', 'Worker', 'Started', 'Took'];

function targetRows(distribution, controls) {
  return distribution.targets.map((target) => {
    const counts = target.counts || {};
    const number = (state, kind) => el('td', { class: `n ${counts[state] ? kind : ''}`, text: count(counts[state]) });
    return el('tr', {},
      el('td', {}, el('a', { href: distribution.name === 'tools' ? 'tools.html' : `distribution.html?name=${encodeURIComponent(distribution.name)}`, text: target.name })),
      number('up_to_date', ''), number('building', 'busy'), number('queued', ''), number('failed', 'bad'), number('blocked', ''), number('unsupported', ''),
      el('td', { class: 'wrap', text: target.testing.status || 'not promoted yet' }),
      controls ? el('td', {}, target.testing.held
        ? button('Release testing', 'small', () => ask({
          title: `Release testing on ${target.name} of ${distribution.name}`,
          text: 'Testing follows the builds of this target again.',
          need: 'operator', confirm: 'Release testing',
          run: async (token) => {
            await call(token, 'POST', `/admin/v1/reconciler/targets/${encodeURIComponent(target.name)}/hold`, { held: false });
            return `Testing on ${target.name} of ${distribution.name} is released.`;
          },
        }))
        : button('Hold testing', 'small', () => ask({
          title: `Hold testing on ${target.name} of ${distribution.name}`,
          text: 'Nothing is promoted to the testing stage of this target until it is released. Builds go on.',
          need: 'operator', confirm: 'Hold testing',
          fields: [{ name: 'reason', label: 'Why', type: 'text', help: 'Shown beside the target.' }],
          run: async (token, values) => {
            await call(token, 'POST', `/admin/v1/reconciler/targets/${encodeURIComponent(target.name)}/hold`,
              { held: true, reason: values.reason.trim() });
            return `Testing on ${target.name} of ${distribution.name} is held.`;
          },
        }))) : null);
  });
}

// How a client is set up to read the repository of each target from
// where the site is. The stage is the one the visitor last chose.
const reading = { stage: null };
function readingPanel(distribution, redraw) {
  const targets = distribution.targets.filter((target) => target.read_as);
  if (!targets.length) return null;
  const stages = targets[0].read_as.stages;
  // What users install first, then testing; building is for builds.
  const stage = stages.includes(reading.stage) ? reading.stage
    : ['main', 'testing', 'building'].find((name) => stages.includes(name));
  const seen = new Set();
  const blocks = [];
  for (const target of targets) {
    if (seen.has(target.repository)) continue;
    seen.add(target.repository);
    const served = `repos/${target.read_as.served_as || target.repository}/${stage}${target.read_as.release ? `/${target.read_as.release}` : ''}`;
    const address = new URL(served, document.baseURI).href;
    const name = target.repository;
    const text = target.read_as.format === 'apt'
      ? `sudo curl -fsSL -o /usr/share/keyrings/${name}.asc ${address}/key.asc\n`
        + `echo "deb [signed-by=/usr/share/keyrings/${name}.asc] ${address} ${target.read_as.suite} main" \\\n`
        + `    | sudo tee /etc/apt/sources.list.d/${name}.list\nsudo apt-get update`
      : `sudo tee /etc/yum.repos.d/${name}.repo <<EOF\n[${name}]\nname=${name}\nbaseurl=${address}/\\$basearch\n`
        + `repo_gpgcheck=1\ngpgcheck=0\ngpgkey=${address}/key.asc\nEOF`;
    blocks.push(el('div', { class: 'reading-block' },
      el('p', { class: 'note-plain' }, el('span', { class: 'mono', text: name }),
        ` (${target.read_as.format === 'apt' ? 'apt' : 'dnf'})`),
      el('pre', { class: 'console short', text })));
  }
  return el('details', { class: 'panel', open: reading.open ? '' : null,
    on: { toggle: (event) => { reading.open = event.target.open; } } },
  el('summary', { text: 'Read these repositories with apt or dnf' }),
  el('div', { class: 'reading' }, el('div', { class: 'filters' }, el('span', { class: 'label', text: 'Stage' }),
    stages.map((name) => el('button', {
      type: 'button', class: 'round', 'aria-pressed': String(name === stage), text: name,
      on: { click: () => { reading.stage = name; reading.open = true; redraw(); } },
    }))),
  el('p', { class: 'note', text: stage === 'main' ? 'Main is what users install.'
    : stage === 'testing' ? 'Testing lists the last consistent set of builds that passed the health gate.'
      : 'Building lists every build as soon as it is published. It is for package builds; sets of packages in it need not fit together.' }),
  blocks,
  el('p', { class: 'note', text: 'The index of each repository is signed; the packages are not signed one by one. dnf is set up accordingly.' })));
}

// Made anew for each table: a heading cell is in one table only.
const targetHeadings = () => ['Target',
  ...['Up to date', 'Building', 'Queued', 'Failed', 'Blocked', 'Not built here'].map((text) => el('th', { scope: 'col', class: 'n', text })),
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
        o.problems ? 'see what is wrong' : 'coordinator, database and workers', o.problems > 0),
      o.ci ? tile('ci.html', 'CI', plural(o.ci.running, 'run', 'runs'), 'going now', false) : null),
  ];
  parts.push(...distributionPanels(o.distributions));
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

// Every distribution, each with its targets and a way to its own page.
function distributionPanels(distributions) {
  return distributions.map((distribution) => el('section', { class: 'panel' },
    distributionHead(distribution, el('h2', {},
      el('a', { href: `distribution.html?name=${encodeURIComponent(distribution.name)}`, text: distribution.name }),
      distribution.enabled === false ? el('span', { class: 'quiet', text: ' (switched off)' }) : null)),
    table(targetHeadings(), targetRows(distribution))));
}

async function distributions() {
  const overview = await fetchJson('data/overview.json');
  const listed = overview ? overview.value.distributions : [];
  if (!listed.length) return [el('h1', { text: 'Distributions' }), el('p', { class: 'note', text: 'No distribution is being built.' })];
  return [
    el('h1', { text: 'Distributions' }),
    el('p', { class: 'quiet', text: `${plural(listed.length, 'distribution is', 'distributions are')} built here. Each has its own rosdistro, targets and main. A repository holds the packages of every distribution built for its platform.` }),
    ...distributionPanels(listed),
  ];
}

/** The controls of a distribution, or of the tools: taking the
 * rosdistro in again, and promoting main or setting it back. `of` is
 * what the texts call it. */
function unitControls(d, of) {
  const difference = (reply) => el('div', {},
    table(['Target', ...['Added', 'Updated', 'Removed'].map((text) => el('th', { scope: 'col', class: 'n', text }))],
      reply.targets.map((target) => el('tr', {}, el('td', { text: target.target }),
        [target.added, target.updated, target.removed].map((lines) => el('td', { class: 'n', text: count(lines.length) }))))),
    el('p', { class: 'note-plain', text: reply.changes
      ? `Main of ${of} changes on every target of ${of} together, and nothing else in the repositories changes. If testing or main changes before you confirm, the request is refused and the difference must be looked at again.`
      : `Nothing would change: main of ${of} already lists exactly that.` }));
  const promote = (title, text, fields, to) => ask({
    title, text, need: 'admin', confirm: 'Show what would change', fields,
    run: async (token, values) => {
      const target = to ? { rosdistro: d.name, to: values.record } : { rosdistro: d.name };
      if (to && !Number.isInteger(values.record)) throw new Error('Give the number of a record of main.');
      const shown = await call(token, 'POST', '/admin/v1/promotions', target);
      return {
        more: difference(shown),
        confirm: to ? `Set main of ${of} back` : `Promote main of ${of}`,
        run: async () => {
          const reply = await call(token, 'POST', '/admin/v1/promotions', { ...target, mark: shown.mark });
          return `Main of ${of} ${to ? `set back to record ${values.record}` : 'promoted'}: record ${reply.record}.`;
        },
      };
    },
  });
  return control.api ? el('div', { class: 'filters' },
    button('Take rosdistro in again', '', () => ask({
      title: `Take the rosdistro of ${of} in again now`,
      text: `The reconciler reads the rosdistro of ${of} again, even if its commit has not changed, and builds what is missing. Nothing else is touched.`,
      need: 'operator', confirm: 'Take in',
      run: async (token) => {
        await call(token, 'POST', '/admin/v1/reconciler/intake', { rosdistro: d.name });
        return `The reconciler is taking the rosdistro of ${of} in again.`;
      },
    })),
    button('Set main back', '', () => promote(`Set main of ${of} back to an earlier record`,
      `Main of ${of} lists again what it listed at that record, on every target of ${of}. The builds of the last records of main are kept for this.`,
      [{ name: 'record', label: `Record of main of ${of}`, type: 'number', help: d.main ? `Main of ${of} is at record ${d.main.record} now.` : '' }], true)),
    button('Promote testing to main', 'primary', () => promote(`Promote testing to main of ${of}`,
      `Main of ${of} will list what testing lists now, on every target of ${of}. The difference is shown before anything changes.`, [], false))) : null;
}

/** The tools of the build system: what the jobs run with. They are
 * no distribution's: they are taken in and built by themselves, for
 * targets of their own, and promoted by themselves. */
async function tools() {
  const fetched = await fetchJson('data/tools.json');
  const unit = fetched ? fetched.value.unit : null;
  const listed = fetched ? fetched.value.tools : [];
  if (!unit && !listed.length) return [el('h1', { text: 'Tools' }), el('p', { class: 'note', text: 'No tool is built here.' })];
  const stage = (value, before) => (value === 1 ? before : value);
  const rows = listed.flatMap(([toolName, builds]) => builds.map(([, targetName, entry], index) => {
    const [state, version, revision, job, message, building, testing, main] = entry;
    const inTesting = stage(testing, building);
    const inMain = stage(main, inTesting || building);
    return el('tr', {},
      index === 0 ? el('th', { scope: 'rowgroup', rowspan: String(builds.length), text: toolName }) : null,
      el('td', { text: targetName }),
      el('td', {}, statePill(state)),
      el('td', { class: 'mono', text: version ? `${version}-${revision}` : '' }),
      el('td', { class: 'mono', text: building || '' }),
      el('td', { class: 'mono', text: inTesting || '' }),
      el('td', { class: 'mono', text: inMain || '' }),
      el('td', { class: 'wrap', text: message }),
      el('td', {}, jobLink(job)),
      control.api && index === 0 ? el('td', { rowspan: String(builds.length) }, button('Rebuild', 'small', () => ask({
        title: `Rebuild the tool ${toolName} for every target`,
        text: `One new job builds ${toolName} again, and its packages are published for every target that takes them. The tools that are built against it are then built again too.`,
        need: 'operator', confirm: 'Rebuild',
        run: async (token) => {
          const reply = await call(token, 'POST', '/admin/v1/reconciler/tools/rebuild', { tool: toolName });
          return `Rebuild of the tool ${toolName} asked for on ${plural(reply.targets, 'target', 'targets')}.`;
        },
      }))) : null);
  }));
  const headings = ['Tool', 'Target', 'State', 'Release', 'In building', 'In testing', 'In main', 'Why', 'Last job'];
  // A target of the tools counts tools where a distribution's counts packages.
  const shown = unit ? { ...unit, targets: unit.targets.map((target) => ({ ...target, counts: target.tool_counts })) } : null;
  return [
    shown
      ? distributionHead(shown, el('h1', {}, 'Tools', shown.enabled === false ? el('span', { class: 'quiet', text: ' (switched off)' }) : null))
      : el('h1', { text: 'Tools' }),
    el('p', { class: 'quiet', text: 'The jobs run with these. They are part of the build system and of no distribution: they are taken in from the rosdistro, built and promoted by themselves, and are in the same repositories as the distributions\' packages.' }),
    shown ? unitControls(shown, 'the tools') : null,
    ...controlParts(),
    shown ? el('section', { class: 'panel' }, el('h2', { text: 'Targets' }),
      table(control.api ? [...targetHeadings(), 'Control'] : targetHeadings(), targetRows(shown, control.api))) : null,
    listed.length ? el('section', { class: 'panel' },
      el('div', { class: 'head' }, el('h2', { text: 'Tools' }),
        el('span', { class: 'quiet right', text: plural(listed.length, 'tool', 'tools') })),
      table(control.api ? [...headings, 'Control'] : headings, rows)) : null,
  ];
}

// What the distribution page remembers between refreshes.
const distributionView = { filter: 'all', search: '', page: 0, picked: null, written: null, parts: null };

async function distribution() {
  // Without a name there is nothing to say which one: the list.
  const name = query.get('name');
  if (!name) return distributions();
  const fetched = await fetchJson(`data/distributions/${encodeURIComponent(name)}.json`);
  if (!fetched) return [el('h1', { text: name }), el('p', { class: 'note', text: 'Nothing is published about this distribution.' })];
  const d = fetched.value;
  const view = distributionView;
  // Which packages have documentation, and where it is read.
  const docs = await fetchJson('data/docs.json').catch(() => null);
  const documented = docs && docs.value.docs_url ? (docs.value.rosdistros[d.name] || {}) : {};
  const docsWritten = docs ? docs.value.written_at : '';
  // Thousands of rows are not drawn again unless something changed.
  if (view.parts && view.written === d.written_at + docsWritten) return null;
  view.written = d.written_at + docsWritten;

  const redraw = () => { view.written = null; refresh(); };
  const states = new Map();
  for (const [, entries] of d.packages) for (const entry of entries) if (entry) states.set(entry[0], (states.get(entry[0]) || 0) + 1);
  const wanted = d.packages.filter(([packageName, entries]) =>
    (view.filter === 'all' || entries.some((entry) => entry && entry[0] === view.filter)) &&
    packageName.includes(view.search));
  // The list is shown a page at a time. A list that got shorter since
  // the page was picked ends on its last page.
  const pages = Math.max(1, Math.ceil(wanted.length / PACKAGES_PER_PAGE));
  view.page = Math.min(view.page, pages - 1);
  const first = view.page * PACKAGES_PER_PAGE;
  const shown = wanted.slice(first, first + PACKAGES_PER_PAGE);
  const turn = (by) => { view.page += by; redraw(); };
  const pager = () => (pages > 1 ? el('nav', { class: 'filters', 'aria-label': 'Pages of the package list' },
    el('button', { type: 'button', text: 'Previous', disabled: view.page === 0 ? '' : null, on: { click: () => turn(-1) } }),
    el('span', { class: 'quiet', text: `${count(first + 1)}–${count(first + shown.length)} of ${count(wanted.length)}, page ${count(view.page + 1)} of ${count(pages)}` }),
    el('button', { type: 'button', text: 'Next', disabled: view.page === pages - 1 ? '' : null, on: { click: () => turn(1) } })) : null);
  const picked = d.packages.find(([packageName]) => packageName === view.picked);

  const search = el('input', {
    type: 'search', value: view.search, placeholder: 'part of a package name', 'aria-label': 'Find a package',
    on: { change: (event) => { view.search = event.target.value.trim(); view.page = 0; redraw(); } },
  });
  const rows = shown.map(([packageName, entries]) => el('tr', { class: packageName === view.picked ? 'picked' : '' },
    el('td', {}, el('button', {
      type: 'button', class: 'link', text: packageName,
      on: { click: () => { view.picked = packageName; redraw(); } },
    })),
    entries.map((entry) => el('td', {}, entry ? statePill(entry[0]) : ''))));

  const controls = unitControls(d, d.name);
  const parts = [
    distributionHead(d, el('h1', { text: d.name })),
    controls,
    ...controlParts(),
    el('section', { class: 'panel' }, el('h2', { text: 'Targets' }),
      table(control.api ? [...targetHeadings(), 'Control'] : targetHeadings(), targetRows(d, control.api))),
    readingPanel(d, redraw),
  ];
  if (picked) {
    const stage = (value, before) => (value === 1 ? before : value);
    parts.push(el('section', { class: 'panel' },
      el('div', { class: 'head' }, el('h2', { text: picked[0] }),
        el('div', { class: 'filters right' },
          documented[picked[0]] ? el('a', {
            href: `${docs.value.docs_url}/${encodeURIComponent(d.name)}/${encodeURIComponent(picked[0])}/index.html`,
            text: `Documentation of ${documented[picked[0]]}`,
          }) : null,
          control.api ? button('Rebuild this package', '', () => ask({
            title: `Rebuild ${picked[0]} of ${d.name} and everything that depends on it, on all targets of ${d.name}`,
            text: `The package is built again on every target of ${d.name}, and then each package that depends on it, in order. Other distributions are left alone.`,
            need: 'operator', confirm: 'Rebuild',
            run: async (token) => {
              const reply = await call(token, 'POST', '/admin/v1/reconciler/rebuild', { package: picked[0], rosdistro: d.name });
              return `Rebuild of ${picked[0]} of ${d.name} asked for on ${plural(reply.targets, 'target', 'targets')}.`;
            },
          })) : null,
          button('Close', '', () => { view.picked = null; redraw(); }))),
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
      el('span', { class: 'quiet right', text: wanted.length === d.packages.length
        ? plural(wanted.length, 'package', 'packages')
        : `${count(wanted.length)} of ${plural(d.packages.length, 'package', 'packages')}` })),
    el('div', { class: 'filters' },
      filterButtons('State', [['all', `all ${count(d.packages.length)}`],
        ...[...states.keys()].sort().map((state) => [state, words(state)])],
      view.filter, (value) => { view.filter = value; view.page = 0; redraw(); }),
      search),
    pager(),
    table(['Package', ...d.targets.map((target) => target.name)], rows),
    pager()));
  // The build system's own tools are built for the targets too, and
  // are not packages of the distribution: they have a page of their own.
  parts.push(el('p', { class: 'quiet' }, 'The tools the jobs run with are not packages of this distribution. They are on the ',
    el('a', { href: 'tools.html', text: 'Tools page' }), '.'));
  view.parts = parts;
  return parts;
}

// ---------------------------------------------------------------------
// CI: changes and the runs that test them
// ---------------------------------------------------------------------

/** How a change is named where it is shown: its repository's last two
 * path parts, and its pull request's number or the ref it is read from. */
function changeName(member) {
  const repository = String(member.repository).replace(/\.git$/, '').split('/').slice(-2).join('/');
  if (member.pull) return `${repository} #${member.pull}`;
  return `${repository} ${String(member.ref).replace(/^refs\/heads\//, '')}`;
}

/** Where a change stands, in words: why it is not run, or what it waits for. */
function changeStanding(change) {
  if (change.blocked) return `not run: ${change.blocked}`;
  if (change.draft) return 'a draft, which is not run until it is ready';
  if (change.waiting) return 'waits for its settling time';
  return '';
}

function changeLink(member) {
  return el('a', { href: `change.html?id=${encodeURIComponent(member.change || member.id)}`, text: changeName(member) });
}

function runLink(run) {
  return el('a', { class: 'mono', href: `run.html?id=${encodeURIComponent(run.id)}`, text: String(run.id) });
}

/** A run's platforms, each with the state of its job and a link to it. */
function runPlatforms(run) {
  return run.jobs.map((job) => el('span', { class: 'platform' },
    el('a', { href: `job.html?id=${encodeURIComponent(job.job_id)}`, text: job.platform }), ' ',
    statePill(job.state === 'finished' ? (job.outcome || 'finished') : (job.state || 'queued')), ' '));
}

const RUN_HEADINGS = ['Run', 'State', 'Changes', 'Platforms', 'Why', 'By', 'Started', 'Took'];

function runRows(runs) {
  return runs.map((run) => el('tr', {},
    el('td', {}, runLink(run)),
    el('td', {}, statePill(run.state)),
    el('td', { class: 'wrap' }, run.members.map((member, index) => [index ? ', ' : '', changeLink(member)])),
    el('td', { class: 'wrap' }, runPlatforms(run)),
    el('td', { class: 'wrap', text: run.reason }),
    el('td', { text: run.requested_by }),
    el('td', {}, when(run.created_at)),
    el('td', { text: run.finished_at ? span((Date.parse(run.finished_at) - Date.parse(run.created_at)) / 1000) : '' })));
}

/** The buttons that act on a run: again, and cancel while it is going. */
function runControls(run) {
  if (!control.api) return null;
  return el('div', { class: 'filters' },
    run.state === 'running' ? button('Cancel', '', () => ask({
      title: `Cancel run ${run.id}`,
      text: 'The run is over and its jobs are cancelled. The changes it tested stay as they are.',
      need: 'submitter', confirm: 'Cancel the run',
      run: async (token) => {
        await call(token, 'POST', `/admin/v1/ci/runs/${run.id}/cancel`);
        return `Run ${run.id} is cancelled.`;
      },
    })) : null,
    button('Run again', '', () => ask({
      title: `Run the changes of run ${run.id} again`,
      text: 'A new run tests the same changes on every platform, each at the commit its pull request or branch is at now.',
      need: 'submitter', confirm: 'Run again',
      run: async (token) => {
        const again = await call(token, 'POST', `/admin/v1/ci/runs/${run.id}/rerun`);
        return el('span', {}, 'Started run ', runLink(again), '.');
      },
    })));
}

/** Reads what a person typed for a run: a change on each line, as
 * ci-admin takes it. */
function typedChanges(text) {
  const changes = [];
  for (const line of String(text).split(/\s+/).filter(Boolean)) {
    const at = Math.max(line.lastIndexOf('#'), line.lastIndexOf('@'));
    if (at <= 0 || at === line.length - 1) throw new Error(`${line}: a change is a repository's address and #<pull request>, @<branch> or @<commit>.`);
    const repository = line.slice(0, at);
    const which = line.slice(at + 1);
    if (line[at] === '#') {
      if (!/^[1-9][0-9]*$/.test(which)) throw new Error(`${line}: after # comes a pull request's number.`);
      changes.push({ repository, pull: Number(which) });
    } else if (/^[0-9a-fA-F]{40}$/.test(which)) {
      changes.push({ repository, commit: which });
    } else {
      changes.push({ repository, branch: which });
    }
  }
  if (!changes.length) throw new Error('Name at least one change.');
  return changes;
}

async function ci() {
  const fetched = await fetchJson('data/ci.json');
  if (!fetched) return [el('h1', { text: 'CI' }), el('p', { class: 'note', text: 'CI is not set up here.' })];
  const c = fetched.value;
  const going = c.runs.filter((run) => run.state === 'running');
  const over = c.runs.filter((run) => run.state !== 'running');
  const start = control.api ? el('div', { class: 'filters' }, c.definitions.map((definition) =>
    button(`Start a run of ${definition.name}`, 'primary', () => ask({
      title: `Start a run of ${definition.name}`,
      text: `The changes are tested together on ${definition.platforms.join(', ')}, each at the commit it is at now. A change is a repository's address followed by #<pull request>, @<branch> or @<commit>; give one or several, with a space between them. The repositories of ${definition.name}: ${definition.repositories.join(', ')}.`,
      need: 'submitter', confirm: 'Start the run',
      fields: [{ name: 'changes', label: 'Changes', type: 'text', help: 'For example https://github.com/ros2/rcl#1234' }],
      run: async (token, values) => {
        const started = await call(token, 'POST', '/admin/v1/ci/runs', { definition: definition.name, changes: typedChanges(values.changes) });
        return el('span', {}, 'Started run ', runLink(started), '.');
      },
    })))) : null;
  return [
    el('div', { class: 'head' }, el('h1', { text: 'CI' }),
      el('span', { class: 'quiet', text: `${plural(going.length, 'run', 'runs')} going` })),
    start,
    ...controlParts(),
    el('section', { class: 'panel' }, el('h2', { text: 'Going now' }),
      going.length ? table(RUN_HEADINGS, runRows(going)) : el('p', { class: 'note', text: 'No run is going.' })),
    (c.changes || []).length ? el('section', { class: 'panel' },
      el('div', { class: 'head' }, el('h2', { text: 'Open pull requests' }),
        el('span', { class: 'quiet right', text: 'found on the forges, and run when they are opened or changed' })),
      table(['Pull request', 'Title', 'By', 'For', 'Latest run', 'Standing'], c.changes.map((change) => {
        const latest = c.runs.find((run) => run.members.some((member) => member.change === change.id && member.reports));
        return el('tr', {},
          el('td', {}, changeLink(change)),
          el('td', { class: 'wrap', text: change.title }),
          el('td', { text: change.author }),
          el('td', { text: change.base }),
          el('td', {}, latest ? [runLink(latest), ' ', statePill(latest.state)] : ''),
          el('td', { class: 'wrap', text: changeStanding(change) }));
      }))) : null,
    el('section', { class: 'panel' }, el('h2', { text: 'Latest runs' }),
      over.length ? table(RUN_HEADINGS, runRows(over)) : el('p', { class: 'note', text: 'No run has ended yet.' })),
    (c.watched || []).length ? el('section', { class: 'panel' }, el('h2', { text: 'Watched repositories' }),
      table(['Repository', 'Last looked at', 'Trouble'], c.watched.map((watched) => el('tr', {},
        el('td', {}, el('a', { href: watched.repository, text: watched.repository.split('/').slice(-2).join('/') })),
        el('td', {}, watched.looked_at ? when(watched.looked_at) : 'not yet'),
        el('td', { class: watched.trouble ? 'wrap bad' : 'wrap quiet', text: watched.trouble || 'none' }))))) : null,
    el('section', { class: 'panel' }, el('h2', { text: 'What is tested' }),
      table(['Definition', 'Platforms', 'Workspace', 'Repositories'], c.definitions.map((definition) => el('tr', {},
        el('td', { text: definition.name }),
        el('td', { text: definition.platforms.join(', ') }),
        el('td', { class: 'wrap' }, el('a', { href: definition.repos_file, text: definition.repos_file })),
        el('td', { class: 'wrap' }, definition.repositories.map((url, index) => [index ? ', ' : '', el('a', { href: url, text: url.split('/').slice(-2).join('/') })])))))),
  ];
}

async function run() {
  const id = query.get('id');
  const fetched = id ? await fetchJson(`data/ci/runs/${encodeURIComponent(id)}.json`) : null;
  if (!fetched) return [el('h1', { text: `Run ${id || ''}` }), el('p', { class: 'note', text: 'Nothing is published about this run.' })];
  const r = fetched.value;
  return [
    el('div', { class: 'head' }, el('h1', { text: `Run ${r.id}` }), statePill(r.state),
      el('span', { class: 'quiet', text: `of ${r.definition}; ${r.reason}; by ${r.requested_by}` }),
      el('span', { class: 'quiet right' }, 'started ', when(r.created_at),
        r.finished_at ? `, took ${span((Date.parse(r.finished_at) - Date.parse(r.created_at)) / 1000)}` : '')),
    r.rerun_of ? el('p', { class: 'quiet' }, 'Run ', runLink({ id: r.rerun_of }), ' again.') : null,
    runControls(r),
    ...controlParts(),
    el('section', { class: 'panel' }, el('h2', { text: 'What was tested' }),
      table(['Change', 'Read from', 'Commit', 'Result said on it'], r.members.map((member) => el('tr', {},
        el('td', {}, changeLink(member)),
        el('td', { class: 'mono', text: member.ref }),
        el('td', { class: 'mono', text: member.commit }),
        el('td', { text: member.reports ? 'yes' : 'no' }))))),
    el('section', { class: 'panel' }, el('h2', { text: 'Platforms' }),
      table(['Platform', 'State', 'Job'], r.jobs.map((job) => el('tr', {},
        el('td', { text: job.platform }),
        el('td', {}, statePill(job.state === 'finished' ? (job.outcome || 'finished') : (job.state || 'queued'))),
        el('td', {}, jobLink(job.job_id)))))),
  ];
}

async function change() {
  const id = query.get('id');
  const fetched = id ? await fetchJson(`data/ci/changes/${encodeURIComponent(id)}.json`) : null;
  if (!fetched) return [el('h1', { text: 'Change' }), el('p', { class: 'note', text: 'Nothing is published about this change.' })];
  const c = fetched.value;
  const latest = c.runs[0];
  return [
    el('div', { class: 'head' }, el('h1', { text: changeName(c) }),
      latest ? statePill(latest.state) : null,
      el('span', { class: 'quiet' }, 'at ', el('span', { class: 'mono', text: String(c.head).slice(0, 12) }))),
    el('p', { class: 'quiet' }, el('a', { href: c.url || c.repository, text: c.url || c.repository }),
      c.title ? ` — ${c.title}` : '', c.author ? `, by ${c.author}` : '', c.base ? `, for ${c.base}` : '',
      c.state && c.state !== 'open' ? ` (${c.state})` : ''),
    changeStanding(c) ? el('p', { class: 'note', text: `This pull request is ${changeStanding(c)}.` }) : null,
    latest ? runControls(latest) : null,
    ...controlParts(),
    el('section', { class: 'panel' }, el('h2', { text: 'Runs' }),
      c.runs.length ? table(RUN_HEADINGS, runRows(c.runs)) : el('p', { class: 'note', text: 'No run has tested this change.' })),
  ];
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

const jobView = { pre: null, columns: null, wide: null };

function cancelButton(id) {
  return button('Cancel', 'danger', () => ask({
    title: `Cancel job ${id}`,
    text: 'A queued job never starts. A running job is stopped at its worker\'s next report, within seconds.',
    need: 'submitter', confirm: 'Cancel the job',
    run: async (token) => {
      await call(token, 'POST', `/admin/v1/jobs/${id}/cancel`);
      return `Cancellation of job ${id} asked for.`;
    },
  }));
}

async function job() {
  const id = query.get('id');
  if (!id || !/^[0-9]+$/.test(id)) return [el('h1', { text: 'Job' }), el('p', { class: 'note', text: 'The address names no job.' })];
  const fetched = await fetchJson(`data/jobs/${id}.json`);
  if (!fetched) {
    const list = await fetchJson('data/jobs.json');
    const queued = list && list.value.queued.find((entry) => String(entry.job_id) === id);
    return [el('div', { class: 'head' }, el('h1', { text: `Job ${id}` }),
      control.api ? el('div', { class: 'filters right' }, cancelButton(id)) : null),
    ...controlParts(),
    el('p', { class: 'note', text: queued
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
  // Drawing the page again puts the console back at its top. It is put
  // where it was before the browser paints, so that nothing jumps.
  afterDraw = () => { view.pre.scrollTop = log.follow ? view.pre.scrollHeight : scrolled; };
  const parameters = Object.entries((r.summary && r.summary.parameters) || {});
  const detail = (name, value) => [el('dt', { text: name }), el('dd', {}, value)];
  const followButton = el('button', {
    type: 'button', 'aria-pressed': String(log.follow), text: `Follow: ${log.follow ? 'on' : 'off'}`,
    title: log.follow ? 'The console stays at the end of the log as it grows.' : 'The console stays where you scrolled it.',
    on: { click: () => { log.follow = !log.follow; refresh(); } },
  });
  const top = [
    el('div', { class: 'head' }, el('h1', { text: `Job ${r.job_id}` }), statePill(jobState(r)),
      el('span', { class: 'quiet', text: `${jobTitle(r.summary)} on ${r.os}/${r.arch}` }),
      control.api ? el('div', { class: 'filters right' },
        r.state !== 'finished' && !r.cancel_requested ? cancelButton(r.job_id) : null,
        r.by_reconciler ? null : button('Run again', '', () => ask({
          title: `Run job ${r.job_id} again`,
          text: 'A new job is queued that is the same as this one. This one is not touched.',
          need: 'submitter', confirm: 'Run again',
          run: async (token) => {
            const reply = await call(token, 'POST', `/admin/v1/jobs/${r.job_id}/rerun`);
            return el('span', {}, 'Queued as job ', jobLink(reply.job_id), '.');
          },
        }))) : null),
    ...controlParts(),
  ].filter(Boolean);
  const side = el('div', { class: 'side' },
        el('section', { class: 'panel' }, el('h2', { text: 'Details' }), el('dl', {},
          jobTarget(r.summary) ? detail('Target', jobTarget(r.summary)) : null,
          detail('Platform', `${r.os}/${r.arch}`),
          detail('Pool', r.pool),
          detail('Asked for by', r.by_reconciler ? 'the reconciler'
            : (r.submitted_by_name ? `token ${r.submitted_by_name}` : 'not recorded')),
          r.template ? detail('Template', r.template) : null,
          r.rerun_of ? detail('Runs again', jobLink(r.rerun_of)) : null,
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
            : el('p', { class: 'note', text: r.state === 'finished' ? 'None.' : 'Listed when the job finishes.' })));
  const above = [
        el('div', { class: 'head' }, el('h2', { text: 'Console output' }),
          el('span', { class: 'quiet', text: r.log.withheld ? 'not published: the job reads a private file'
            : `${count(r.log.bytes)} bytes${r.state === 'running' ? ', growing while the job runs' : ''}` }),
          el('div', { class: 'filters right' },
            followButton,
            r.log.bytes ? el('button', { type: 'button', text: 'Save the whole log', on: { click: () => wholeLog(r) } }) : null)),
        log.skipped ? el('button', {
          type: 'button', text: `Show the ${count(log.skipped * r.log.segment_bytes)} bytes before this`,
          on: { click: () => { log.all = true; log.key = null; log.follow = false; refresh(); } },
        }) : null,
  ].filter(Boolean);
  const place = () => { view.pre.scrollTop = log.follow ? view.pre.scrollHeight : scrolled; };
  // Once the page is drawn the console stays where it is and the rest is
  // drawn around it: taking it out and putting it back would lose its
  // place and show as a flicker each time the page is brought up to date.
  if (view.columns && view.columns.isConnected && view.pre.parentNode === view.wide) {
    for (const node of [...main.children]) if (node !== view.columns) node.remove();
    view.columns.before(...top);
    view.columns.firstElementChild.replaceWith(side);
    for (const node of [...view.wide.children]) if (node !== view.pre) node.remove();
    view.pre.before(...above);
    place();
    return null;
  }
  view.wide = el('section', { class: 'panel wide' }, above, view.pre);
  view.columns = el('div', { class: 'columns' }, side, view.wide);
  afterDraw = place;
  return [...top, view.columns];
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

function workerControls(worker) {
  const name = `${worker.name}, number ${worker.worker_id}`;
  const path = `/admin/v1/workers/${worker.worker_id}`;
  if (worker.state === 'disconnected') {
    return [button('Reconnect', 'small', () => ask({
      title: `Reconnect ${name}`, text: 'The worker may register again and take jobs. Its program has to be started again on its machine.',
      need: 'operator', confirm: 'Reconnect',
      run: async (token) => {
        await call(token, 'POST', `${path}/reconnect`);
        return `Worker ${worker.worker_id} may register again.`;
      },
    }))];
  }
  return [
    worker.state === 'draining' ? null : button('Drain', 'small', () => ask({
      title: `Drain ${name}`, text: `It ${worker.job_id ? `finishes job ${worker.job_id}, ` : ''}takes no more jobs, and its worker program exits.`,
      need: 'operator', confirm: 'Drain',
      run: async (token) => {
        await call(token, 'POST', `${path}/drain`);
        return `Worker ${worker.worker_id} is draining.`;
      },
    })),
    button('Disconnect', 'small danger', () => ask({
      title: `Disconnect ${name}`,
      text: `It is refused on its next call${worker.job_id ? ` and job ${worker.job_id} goes back to the queue at once` : '; it is running no job'}. A worker program that is still alive stops the job and exits. Nothing else is done to the machine: if the program hangs, the build keeps running until someone deals with the machine.`,
      need: 'operator', confirm: 'Disconnect',
      run: async (token) => {
        const reply = await call(token, 'POST', `${path}/disconnect`);
        return reply.job_id ? `Worker ${worker.worker_id} disconnected; job ${reply.job_id} is back in the queue.`
          : `Worker ${worker.worker_id} disconnected.`;
      },
    })),
  ];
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
      el('td', {}, el('div', {}, worker.machine
        ? el('a', { href: `worker.html?machine=${encodeURIComponent(worker.machine)}`, text: worker.name })
        : worker.name),
      el('div', { class: 'quiet', text: `number ${worker.worker_id}` })),
      el('td', {}, el('div', { text: worker.pool }), el('div', { class: 'quiet', text: `${worker.os}/${worker.arch}` })),
      el('td', {}, statePill(worker.state)),
      el('td', {}, jobLink(worker.job_id)),
      el('td', { class: 'n' }, el('div', { text: busy }),
        el('div', { class: 'quiet', text: health.memory_total_bytes ? `${bytes(health.memory_available_bytes)} of ${bytes(health.memory_total_bytes)}` : '' })),
      el('td', { class: 'wrap' }, disks.map((disk) => el('div', {},
        el('span', { class: 'mono', text: disk.path }), ` ${fullPercent(disk)}% full, ${bytes(disk.free_bytes)} left`))),
      el('td', { class: worker.state === 'silent' ? 'bad' : '', text: `${span((written - Date.parse(worker.last_seen_at)) / 1000)} before` }),
      el('td', { class: problems.length ? 'bad wrap' : '', text: problems.join('; ') }),
      control.api ? el('td', {}, el('div', { class: 'filters together' }, workerControls(worker))) : null);
  });
  const paused = new Map((fetched.value.paused_pools || []).map((pool) => [pool.pool, pool]));
  const pools = new Map([...paused.keys()].map((pool) => [pool, []]));
  for (const worker of list) pools.set(worker.pool, [...(pools.get(worker.pool) || []), worker]);
  const cards = [...pools.keys()].sort().map((pool) => {
    const members = pools.get(pool);
    const pause = paused.get(pool);
    const running = members.filter((worker) => worker.state === 'running').length;
    return el('div', { class: 'panel' },
      el('div', { class: 'head' }, el('h2', { text: pool }), pill(pause ? 'paused' : 'open', pause ? 'idle' : 'ok')),
      el('span', { class: 'quiet', text: `${plural(members.length, 'worker', 'workers')}, ${count(running)} running${pause ? `; paused ${when(pause.at)} by ${pause.by}` : ''}` }),
      control.api ? (pause
        ? button('Resume pool', '', () => ask({
          title: `Resume pool ${pool}`, text: `Workers in ${pool} are given jobs again.`,
          need: 'operator', confirm: 'Resume pool',
          run: async (token) => {
            await call(token, 'POST', `/admin/v1/pools/${encodeURIComponent(pool)}/resume`);
            return `Pool ${pool} resumed.`;
          },
        }))
        : button('Pause pool', '', () => ask({
          title: `Pause pool ${pool}`,
          text: `Workers in ${pool} finish what they are running and are given nothing new until the pool is resumed. Queued jobs stay queued.`,
          need: 'operator', confirm: 'Pause pool',
          run: async (token) => {
            await call(token, 'POST', `/admin/v1/pools/${encodeURIComponent(pool)}/pause`);
            return `Pool ${pool} paused.`;
          },
        }))) : null);
  });
  const silentAfter = fetched.value.silent_after_seconds || 30;
  return [
    el('div', { class: 'head' }, el('h1', { text: 'Workers' }),
      el('span', { class: 'quiet', text: plural(list.length, 'worker', 'workers') })),
    cards.length ? el('section', { class: 'tiles', 'aria-label': 'Pools' }, cards) : null,
    ...controlParts(),
    el('section', { class: 'panel' },
      rows.length ? table(['Worker', 'Pool and platform', 'State', 'Job',
        el('th', { scope: 'col', class: 'n', text: 'Load, memory available' }),
        'Disks', 'Last call', 'Problems', ...(control.api ? ['Control'] : [])], rows)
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
  const calls = await fetchJson('data/calls.json');
  if (calls) {
    const sentence = (text) => text.charAt(0).toUpperCase() + text.slice(1);
    parts.push(el('section', { class: 'panel' }, el('h2', { text: 'Who did what' }),
      calls.value.calls.length ? table(['When', 'Token', 'Class', 'Action'], calls.value.calls.map((one) => el('tr', {},
        el('td', {}, when(one.at)), el('td', { text: one.token }), el('td', { text: one.class }),
        el('td', { class: 'wrap' }, withJobLinks(sentence(one.action))))))
        : el('p', { class: 'note', text: 'Nothing has been done through the coordinator\'s control address yet.' }),
      el('p', { class: 'note', text: 'The last 100 things done with a token, from this site or from a terminal. Calls that were refused are not listed here.' })));
  }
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

// ---------------------------------------------------------------------
// The Submit page
// ---------------------------------------------------------------------

// What the page holds between drawings: the templates the token may use,
// the one picked, what was typed, and what was said last.
const submitView = { drawn: false, templates: null, picked: null, values: {}, pool: null, token: '', trouble: '', sent: null, busy: false };

async function submit() {
  const view = submitView;
  // What is typed must not be wiped by the page drawing itself again.
  if (view.drawn) return null;
  view.drawn = true;
  const redraw = () => { view.drawn = false; refresh(); };
  const head = el('div', { class: 'head' }, el('h1', { text: 'Start a job' }),
    el('span', { class: 'quiet', text: 'needs a token; reading this site does not' }));
  if (!control.api) {
    return [head, el('p', { class: 'note', text: 'This site has no controls: the coordinator has published no address to send them to.' })];
  }
  const who = me();
  const attempt = async (work) => {
    view.trouble = '';
    view.busy = true;
    try { await work(); } catch (error) { view.trouble = error.message; }
    view.busy = false;
    redraw();
  };
  const load = async () => {
    view.templates = (await call(remembered(TOKEN_KEY), 'GET', '/admin/v1/templates')).templates;
    if (!view.templates.some((template) => template.name === view.picked)) view.picked = null;
  };
  if (who && view.templates === null && !view.trouble && !view.busy) {
    attempt(load);
  }
  const tokenInput = el('input', {
    id: 'submit-token', type: 'password', autocomplete: 'off', value: view.token,
    on: { input: (event) => { view.token = event.target.value; } },
  });
  const tokenSection = el('section', { class: 'panel' }, el('h2', { text: '1. Token' }),
    who
      ? [el('p', { class: 'said', role: 'status' }, `Token ${who.name}, class ${who.class}. `, who.class === 'submitter'
        ? `It may start jobs from ${who.templates.includes('*') ? 'every template' : `the templates ${who.templates.join(', ')}`} in ${who.pools.includes('*') ? 'every pool' : `the pools ${who.pools.join(', ')}`}, and cancel or run again its own jobs.`
        : 'It may start jobs from every template.'),
      el('div', { class: 'filters' }, button('Forget token', '', () => { forgetToken(); view.templates = null; view.picked = null; view.sent = null; view.trouble = ''; redrawAll(); }))]
      : el('div', { class: 'form' },
        el('div', { class: 'field' }, el('label', { for: 'submit-token', text: 'Your token' }), tokenInput),
        el('div', { class: 'filters' }, button('Check token', '', () => attempt(async () => {
          await checkToken(view.token.trim());
          view.token = '';
          await load();
        })))),
    el('p', { class: 'quiet', text: TOKEN_NOTE }));
  const parts = [head, view.trouble ? el('p', { class: 'trouble', role: 'alert', text: view.trouble }) : null];
  const sections = [tokenSection];
  const picked = (view.templates || []).find((template) => template.name === view.picked);
  if (who && view.templates) {
    sections.push(el('section', { class: 'panel' }, el('h2', { text: '2. Job template' }),
      view.templates.length
        ? el('div', { class: 'choices', role: 'group', 'aria-label': 'Job template' }, view.templates.map((template) =>
          el('button', {
            type: 'button', class: 'choice', 'aria-pressed': String(template.name === view.picked),
            on: { click: () => { view.picked = template.name; view.values = {}; view.pool = null; view.sent = null; redraw(); } },
          }, el('span', { class: 'name', text: template.name }),
          el('span', { class: 'quiet', text: `${template.description || 'No description'} (${template.os}/${template.arch})` }))))
        : el('p', { class: 'note', text: 'There is no template this token may use.' })));
  }
  if (picked) {
    const pools = picked.pools.filter((pool) => who.class !== 'submitter' || who.pools.includes('*') || who.pools.includes(pool));
    const fields = picked.parameters.map((parameter, index) => {
      const held = Object.prototype.hasOwnProperty.call(view.values, parameter.name) ? view.values[parameter.name] : parameter.default;
      const type = { text: 'text', bool: 'bool', int: 'number', choice: 'choice' }[parameter.type];
      const field = formField({
        type, label: parameter.name, value: held, choices: parameter.choices,
        help: [parameter.description, parameter.default === undefined && type !== 'bool' ? 'Required.' : ''].filter(Boolean).join(' '),
      }, `param-${index}`);
      const keep = () => { view.values[parameter.name] = field.read(); };
      field.input.addEventListener('input', keep);
      field.input.addEventListener('change', keep);
      return { parameter, type, ...field };
    });
    const poolField = pools.length > 1 ? formField({ type: 'choice', label: 'Pool', value: view.pool || pools[0], choices: pools }, 'param-pool') : null;
    if (poolField) poolField.input.addEventListener('change', () => { view.pool = poolField.read(); });
    const send = button('Send', 'primary', () => attempt(async () => {
      view.sent = null;
      const parameters = {};
      for (const { parameter, type, read } of fields) {
        const value = read();
        // What is left empty takes the template's default, or is asked for.
        if (type === 'number' && value === null) continue;
        if (type === 'text' && value === '' && parameter.default === undefined) throw new Error(`Parameter ${parameter.name} is required.`);
        if (type === 'number' && !Number.isInteger(value)) throw new Error(`Parameter ${parameter.name} must be a whole number.`);
        parameters[parameter.name] = value;
      }
      if (!pools.length) throw new Error('This token may not start jobs in any pool of this template.');
      const reply = await call(remembered(TOKEN_KEY), 'POST', `/admin/v1/templates/${encodeURIComponent(picked.name)}/jobs`,
        { pool: poolField ? poolField.read() : pools[0], parameters });
      view.sent = reply.job_id;
    }));
    send.disabled = view.busy;
    sections.push(el('section', { class: 'panel' }, el('h2', { text: `3. Parameters of ${picked.name}` }),
      fields.length || poolField ? el('div', { class: 'form grid' }, fields.map(({ node }) => node), poolField ? poolField.node : null)
        : el('p', { class: 'note', text: 'This template has no parameters.' }),
      el('div', { class: 'filters' }, send),
      view.sent ? el('p', { class: 'done', role: 'status' }, 'Queued as job ', jobLink(view.sent),
        '. Its page follows the console output once a worker takes it.') : null));
  }
  const command = picked
    ? ['ci-admin start', picked.name, ...picked.parameters.map((parameter) => `\\\n  --param ${parameter.name}=...`), '\\\n  --wait'].join(' ')
    : 'ci-admin start <template> \\\n  --param <name>=<value> \\\n  --wait';
  parts.push(el('div', { class: 'columns' },
    el('div', { class: 'wide stack' }, sections),
    el('div', { class: 'side' },
      el('section', { class: 'panel' }, el('h2', { text: 'The same from a terminal' }),
        el('p', { class: 'note-plain', text: 'This form sends one request. A script, or the automation of any forge, can send the same one.' }),
        el('pre', { class: 'console short', text: command })),
      el('section', { class: 'panel' }, el('h2', { text: 'Token classes' }),
        el('p', { class: 'note-plain' }, el('strong', { text: 'Submitter: ' }), 'starts jobs from named templates in named pools; cancels and runs again its own jobs.'),
        el('p', { class: 'note-plain' }, el('strong', { text: 'Operator: ' }), 'also cancels and runs again any job, rebuilds packages, drains and disconnects workers, pauses pools, holds testing.'),
        el('p', { class: 'note-plain' }, el('strong', { text: 'Admin: ' }), 'everything, including promoting main and issuing tokens.')))));
  return parts;
}

const pages = { index: home, distributions, distribution, tools, ci, change, run, jobs, job, workers, system, worker, submit };
let drawing = false;
let refreshSeconds = ['system', 'workers'].includes(document.body.dataset.page) ? HEALTH_REFRESH_SECONDS : REFRESH_SECONDS;
let timer = null;
// What a page wants done right after it is drawn, in the same step.
let afterDraw = null;

async function refresh() {
  if (drawing) return;
  drawing = true;
  try {
    if (control.api === undefined) {
      // Where the controls send their calls. Without it there are none.
      const site = await fetchJson('data/site.json').catch(() => null);
      const address = site && site.value.api_url;
      control.api = typeof address === 'string' && /^https?:\/\//.test(address) ? address : null;
    }
    const parts = await pages[document.body.dataset.page]();
    if (parts) main.replaceChildren(...parts.flat().filter(Boolean));
    if (afterDraw) afterDraw();
  } catch (error) {
    main.replaceChildren(el('p', { class: 'note', text: `The published data cannot be read: ${error.message}` }));
  } finally {
    afterDraw = null;
    drawing = false;
  }
  heartbeat();
  clearTimeout(timer);
  timer = setTimeout(refresh, refreshSeconds * 1000);
}

showToken();
for (const link of document.querySelectorAll('.top nav a')) {
  if (link.dataset.nav === document.body.dataset.nav) link.setAttribute('aria-current', 'page');
}
refresh();

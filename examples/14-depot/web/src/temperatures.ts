/// The trucks' temperatures: three probes each, asked from the hub every two seconds
/// (`query._default.temperatures`, ../../temperatures.py) and kept ten minutes here.
/// The readings are never in the replica; the decisions are: a shipment's target and limit
/// (`shipment_settings`) and the reasons given for a silent probe (`sensor_acks`).
import uPlot from 'uplot';
import 'uplot/dist/uPlot.min.css';
import type { ZeBridge } from '@zebridge/client';

const PROBES = ['temp-1', 'temp-2', 'temp-3'];
const PERIOD_MS = 2_000, HISTORY_S = 600, TARGET = -18;
/// A probe silent for this long has no temperature: an old value must not look like a good one.
const STALE_S = 15;
const REASONS = ['Probe disconnected', 'Probe damaged', 'Probe being replaced', 'No network in the trailer'];

type Series = { x: number[]; y: number[] };
type Answer = { error?: string; seq: number; now: number; rows: [string, string, number, number][] };
type Host = { trucks: () => { id: string; name: string }[]; selected: () => string; select: (id: string) => void };
type Setting = { id: string; truck_id: string; target: number; max_temp: number };
type Ack = { sensor_id: string; silent_since: string; reason: string };
/// `since`: the last reading of a silent probe (ms), null when it is live or never spoke.
type Probe = { name: string; value: number | null; since: number | null; reason?: string };

const series = new Map<string, Series>();   // '<truck>/<probe>'
let after = 0, skew = 0, heard = false;     // `skew`: the hub's clock minus this one's, seconds
let settings = new Map<string, Setting>();  // by truck
let acks: Ack[] = [];

const seriesOf = (id: string, p: string) => series.get(`${id}/${p}`) ?? { x: [], y: [] };
const limitOf = (id: string) => settings.get(id)?.max_temp ?? TARGET + 1;
/// The replica gives timestamps as PostgreSQL writes them ('2026-12-20 19:30:00.123+00').
const msOf = (ts: string) => Date.parse(ts.replace(' ', 'T').replace(/([+-]\d\d)$/, '$1:00'));

function probes(id: string): Probe[] {
  return PROBES.map((name) => {
    const s = seriesOf(id, name), n = s.x.length - 1;
    if (n >= 0 && Date.now() / 1000 + skew - s.x[n] < STALE_S) return { name, value: s.y[n], since: null };
    const since = n >= 0 ? Math.round(s.x[n] * 1000) : null;
    // One outage: a reason given for an earlier silence does not cover this one.
    const reason = since === null ? undefined : acks.find((a) => a.sensor_id === `${id}/${name}` && msOf(a.silent_since) === since)?.reason;
    return { name, value: null, since, reason };
  });
}

/// Why the truck is in alarm, or null. A reason quiets one silent probe, never heat, and never
/// all three: then nobody knows the temperature.
export function alarmOf(id: string): string | null {
  if (!heard) return null;
  const ps = probes(id), limit = limitOf(id);
  if (ps.some((p) => p.value !== null && p.value > limit)) return `too warm (over ${limit} °C)`;
  if (ps.every((p) => p.value === null)) return 'no temperature signal';
  const silent = ps.filter((p) => p.value === null && !p.reason).map((p) => p.name);
  return silent.length ? `${silent.join(', ')} silent` : null;
}

/// "❄️ -18.1 · – · -18.1 °C" as HTML: red in alarm, a silent probe's reason in orange.
export function temperatureText(id: string): string {
  const ps = probes(id), alarm = alarmOf(id);
  if (ps.every((p) => p.value === null)) return `<span class="hot-text">❄️ no temperature signal</span>`;
  const text = `${ps.map((p) => (p.value === null ? '–' : p.value.toFixed(2))).join(' · ')} °C`;
  const told = ps.filter((p) => p.reason).map((p) => `<br><span class="told">${p.name}: ${escape(p.reason!)}</span>`).join('');
  return (alarm ? `<span class="hot-text">🚨 ${text} · ${alarm}</span>` : `❄️ ${text}`) + told;
}

const escape = (s: string) => s.replace(/[&<>"]/g, (c) => `&#${c.charCodeAt(0)};`);

function keep(a: Answer) {
  if (a.seq < after) series.clear();   // another stream: its numbers start again
  after = a.seq;
  heard = true;
  skew = (a.now - Date.now()) / 1000;
  for (const [truck, probe, ms, value] of a.rows) {
    const key = `${truck}/${probe}`;
    const s = series.get(key) ?? { x: [], y: [] };
    series.set(key, s);
    s.x.push(ms / 1000);
    s.y.push(value);
  }
  const oldest = a.now / 1000 - HISTORY_S;
  for (const s of series.values()) {
    const n = s.x.findIndex((x) => x >= oldest);
    const drop = n < 0 ? s.x.length : n;
    s.x.splice(0, drop);
    s.y.splice(0, drop);
  }
}

export function startTemperatures(zb: ZeBridge, host: Host): void {
  const el = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;
  const view = el('temps'), charts = el('charts'), alarm = el('alarm'), now = el('tempNow'), silent = el('silent');
  const truck = el<HTMLSelectElement>('tempTruck'), target = el<HTMLInputElement>('tempTarget');
  const ink = getComputedStyle(view).color;
  const axis = { stroke: ink, grid: { stroke: '#8883' }, ticks: { stroke: '#8883' } };
  const plots: uPlot[] = [];
  let silentKey = '';

  async function read() {
    const rows = await zb.query('SELECT id, truck_id, target, max_temp FROM shipment_settings WHERE deleted_at IS NULL') as Setting[];
    settings = new Map(rows.map((r) => [r.truck_id, r]));
    acks = await zb.query('SELECT sensor_id, silent_since, reason FROM sensor_acks WHERE deleted_at IS NULL') as Ack[];
    show();
  }

  const size = () => ({ width: Math.max(280, view.clientWidth - 24), height: 200 });
  function draw() {
    const id = host.selected(), limit = limitOf(id);
    if (!plots.length) for (const p of PROBES) plots.push(new uPlot({
      ...size(), title: p,
      scales: { y: { range: (_u, lo, hi) => [Math.min(lo, -18.5) - 0.2, Math.max(hi, limitOf(host.selected())) + 0.2] } },
      axes: [axis, { ...axis, size: 60 }],
      series: [{}, { label: '°C', stroke: '#1f6feb', width: 2 }, { label: 'limit', stroke: '#e5261f', dash: [6, 4], points: { show: false } }],
    }, [[], [], []], charts));
    plots.forEach((u, i) => {
      const s = seriesOf(id, PROBES[i]);
      u.setData([s.x, s.y, s.x.map(() => limit)]);
    });
  }

  /// A form per silent probe with no reason yet. Made again only when that set changes:
  /// a reason being typed must survive the next reading.
  function askReasons(id: string) {
    const open = probes(id).filter((p) => p.value === null && p.since !== null && !p.reason);
    const key = `${id}:${open.map((p) => `${p.name}@${p.since}`).join()}`;
    if (key === silentKey) return;
    silentKey = key;
    silent.replaceChildren(...open.map((p) => {
      const f = document.createElement('form');
      f.className = 'ack';
      f.innerHTML = `<b>${p.name}</b> silent since ${new Date(p.since!).toLocaleTimeString()}
        <select required><option value="">Reason…</option>${[...REASONS, 'Other'].map((r) => `<option>${r}</option>`).join('')}</select>
        <input placeholder="other reason" minlength="3" maxlength="200" hidden /> <button>Acknowledge</button>`;
      const pick = f.querySelector('select')!, other = f.querySelector('input')!;
      pick.addEventListener('change', () => { other.hidden = pick.value !== 'Other'; other.required = !other.hidden; });
      f.addEventListener('submit', (e) => {
        e.preventDefault();
        const reason = pick.value === 'Other' ? other.value.trim() : pick.value;
        const s = settings.get(id);
        if (!s || !reason) return;
        f.querySelector('button')!.disabled = true;
        // PostgreSQL refuses an empty reason and any change to one already given (load_trucks.py).
        void zb.mutate('sensor_acks', 'INSERT', { id: crypto.randomUUID() }, {
          shipment_id: s.id, sensor_id: `${id}/${p.name}`, silent_since: new Date(p.since!).toISOString(),
          reason, acked_at: new Date().toISOString(),
        });
      });
      return f;
    }));
  }

  function show() {
    if (view.hidden) return;
    const id = host.selected(), all = host.trucks();
    if (truck.options.length !== all.length) truck.replaceChildren(...all.map((t) => new Option(t.name, t.id)));
    truck.value = id;
    // Not while someone types in it: another screen's change would erase the figure.
    if (document.activeElement !== target) target.value = String(settings.get(id)?.target ?? TARGET);
    now.innerHTML = temperatureText(id);
    const hot = all.map((t) => [t.name, alarmOf(t.id)]).filter(([, a]) => a).map(([n, a]) => `${n}: ${a}`);
    alarm.hidden = !hot.length;
    const text = `🚨 ${hot.join(' · ')}`;
    if (alarm.textContent !== text) alarm.textContent = text;   // read aloud once, not at every reading
    askReasons(id);
    draw();
  }

  const set = (v: number) => {
    const s = settings.get(host.selected());
    target.blur();
    target.value = String(v);
    if (s) void zb.mutate('shipment_settings', 'UPDATE', { id: s.id }, { target: v });
  };
  el<HTMLFormElement>('tempForm').addEventListener('submit', (e) => { e.preventDefault(); set(target.valueAsNumber); });
  el('tempReset').addEventListener('click', () => set(TARGET));
  truck.addEventListener('change', () => { host.select(truck.value); show(); });
  // The record, not this screen's ten minutes: the archive's responder (examples/16-archive)
  // answers from Parquet in the bucket plus the readings not yet archived.
  const send = el<HTMLButtonElement>('tempSend'), out = el('tempCsv');
  send.addEventListener('click', async () => {
    send.disabled = true;
    out.hidden = false;
    out.textContent = 'asking the archive…';
    try {
      const a = await zb.request('query._default.export', { sensor_id: host.selected(), hours: 1 }) as { csv?: string; error?: string };
      out.textContent = a.error ?? a.csv ?? '';
    } catch (e) {
      out.textContent = `the archive did not answer: ${e instanceof Error ? e.message : e}`;
    } finally {
      send.disabled = false;
    }
  });
  const route = () => { view.hidden = location.hash !== '#temperatures'; show(); };
  addEventListener('hashchange', route);
  new ResizeObserver(() => plots.forEach((u) => u.setSize(size()))).observe(view);
  zb.onChange('shipment_settings', () => { void read(); });
  zb.onChange('sensor_acks', () => { void read(); });

  void (async () => {
    for (;;) {
      // A hidden tab asks nothing; its next question brings what it missed.
      if (!document.hidden) {
        try {
          const a = await zb.request('query._default.temperatures', { after }) as Answer;
          if (!a.error) keep(a);
        } catch { /* the service or the link is away: the values go stale and say so */ }
        show();
      }
      await new Promise((r) => setTimeout(r, PERIOD_MS));
    }
  })();
  void read();
  route();
}

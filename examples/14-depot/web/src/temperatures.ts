/// The trucks' temperatures: three probes each, asked from the hub every two seconds
/// (`query._default.temperatures`, ../../temperatures.py) and kept ten minutes here.
/// The readings are never in the replica; the target is (`trucks.plan`, register `temp`).
import uPlot from 'uplot';
import 'uplot/dist/uPlot.min.css';

const PROBES = ['temp-1', 'temp-2', 'temp-3'];
const PERIOD_MS = 2_000, HISTORY_S = 600, TARGET = -18;
/// A probe silent for this long has no temperature: an old value must not look like a good one.
const STALE_S = 15;

type Series = { x: number[]; y: number[] };
type Answer = { error?: string; seq: number; now: number; limit: number; rows: [string, string, number, number][] };
type Host = {
  ask: (after: number) => Promise<Answer>;
  trucks: () => { id: string; name: string }[];
  selected: () => string;
  select: (id: string) => void;
  target: (id: string) => number | undefined;
  setTarget: (id: string, v: number) => void;
};

const series = new Map<string, Series>();   // '<truck>/<probe>'
let after = 0, limit = -17, skew = 0;       // `skew`: the hub's clock minus this one's, seconds

const seriesOf = (id: string, p: string) => series.get(`${id}/${p}`) ?? { x: [], y: [] };
/// The probes' last values, null for a silent one.
const latest = (id: string) => PROBES.map((p) => {
  const s = seriesOf(id, p), n = s.x.length - 1;
  return n >= 0 && Date.now() / 1000 + skew - s.x[n] < STALE_S ? s.y[n] : null;
});

export const alarmOf = (id: string) => latest(id).some((v) => v !== null && v > limit);

/// "❄️ -18.1 · -18.0 · -18.1 °C" as HTML; red over the limit.
export function temperatureText(id: string): string {
  const values = latest(id);
  if (values.every((v) => v === null)) return '❄️ no temperature signal';
  const text = `${values.map((v) => (v === null ? '–' : v.toFixed(2))).join(' · ')} °C`;
  return alarmOf(id) ? `<span class="hot-text">🚨 ${text}</span>` : `❄️ ${text}`;
}

function keep(a: Answer) {
  if (a.seq < after) series.clear();   // another stream: its numbers start again
  after = a.seq;
  limit = a.limit;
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

export function startTemperatures(host: Host): void {
  const el = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;
  const view = el('temps'), charts = el('charts'), alarm = el('alarm'), now = el('tempNow');
  const truck = el<HTMLSelectElement>('tempTruck'), target = el<HTMLInputElement>('tempTarget');
  const ink = getComputedStyle(view).color;
  const axis = { stroke: ink, grid: { stroke: '#8883' }, ticks: { stroke: '#8883' } };
  const plots: uPlot[] = [];

  const size = () => ({ width: Math.max(280, view.clientWidth - 24), height: 200 });
  function draw() {
    if (view.hidden) return;
    if (!plots.length) for (const p of PROBES) plots.push(new uPlot({
      ...size(), title: p,
      scales: { y: { range: (_u, lo, hi) => [Math.min(lo, -18.5) - 0.2, Math.max(hi, limit) + 0.2] } },
      axes: [axis, { ...axis, size: 60 }],
      series: [{}, { label: '°C', stroke: '#1f6feb', width: 2 }, { label: 'limit', stroke: '#e5261f', dash: [6, 4], points: { show: false } }],
    }, [[], [], []], charts));
    const id = host.selected();
    plots.forEach((u, i) => {
      const s = seriesOf(id, PROBES[i]);
      u.setData([s.x, s.y, s.x.map(() => limit)]);
    });
  }

  function show() {
    if (view.hidden) return;
    const id = host.selected(), all = host.trucks();
    if (truck.options.length !== all.length) truck.replaceChildren(...all.map((t) => new Option(t.name, t.id)));
    truck.value = id;
    // Not while someone types in it: another screen's change would erase the figure.
    if (document.activeElement !== target) target.value = String(host.target(id) ?? TARGET);
    now.innerHTML = temperatureText(id);
    const hot = all.filter((t) => alarmOf(t.id)).map((t) => t.name);
    alarm.hidden = !hot.length;
    const text = `🚨 Too warm (over ${limit} °C): ${hot.join(', ')}`;
    if (alarm.textContent !== text) alarm.textContent = text;   // read aloud once, not at every reading
    draw();
  }

  const set = (v: number) => { target.blur(); target.value = String(v); host.setTarget(host.selected(), v); };
  el<HTMLFormElement>('tempForm').addEventListener('submit', (e) => { e.preventDefault(); set(target.valueAsNumber); });
  el('tempReset').addEventListener('click', () => set(TARGET));
  truck.addEventListener('change', () => { host.select(truck.value); show(); });
  const route = () => { view.hidden = location.hash !== '#temperatures'; show(); };
  addEventListener('hashchange', route);
  new ResizeObserver(() => plots.forEach((u) => u.setSize(size()))).observe(view);

  void (async () => {
    for (;;) {
      // A hidden tab asks nothing; its next question brings what it missed.
      if (!document.hidden) {
        try {
          const a = await host.ask(after);
          if (!a.error) keep(a);
        } catch { /* the service or the link is away: the values go stale and say so */ }
        show();
      }
      await new Promise((r) => setTimeout(r, PERIOD_MS));
    }
  })();
  route();
}

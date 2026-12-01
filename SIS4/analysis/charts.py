import csv, json, os, glob
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt
B, O, T2, GR = '#257de0', '#f47230', '#666666', '#e5e5e5'
R = os.path.join(os.path.dirname(__file__), '..', 'results'); RAW = R + '/raw'; OUT = R + '/charts'
plt.rcParams.update({'font.size': 10, 'axes.edgecolor': GR, 'axes.labelcolor': T2, 'xtick.color': T2, 'ytick.color': T2, 'axes.spines.top': False, 'axes.spines.right': False})
J = lambda n: json.load(open(f'{RAW}/{n}'))
def ax_(w=6.4, h=3.6):
    fig, ax = plt.subplots(figsize=(w, h), dpi=160); ax.grid(axis='y', color=GR, lw=.8); ax.set_axisbelow(True); return fig, ax
def ladder(prefix, a, b, la, lb, title, fn, ycol='p99', ylabel='p99 latency of successful calls (ms)'):
    fig, ax = ax_(); rates = [1000, 2000, 3000, 4000]
    for v, c, l in ((a, O, la), (b, B, lb)):
        ys = [J(f'{prefix}_{v}_{r}.json')['latency_ms']['p99'] for r in rates]
        ax.plot(rates, ys, color=c, lw=2, marker='o', ms=6, mec='white', mew=1.5, label=l)
        for r, y in zip(rates, ys):
            e = J(f'{prefix}_{v}_{r}.json')['errors']
            if e: ax.annotate(f'{e} errors', (r, y), textcoords='offset points', xytext=(-4, 7), ha='right', fontsize=8, color=T2)
    ax.set_yscale('log'); ax.set_xlabel('offered load (requests/s)'); ax.set_ylabel(ylabel); ax.set_title(title, loc='left', fontsize=11, color='#191919'); ax.legend(frameon=False)
    ax.set_xticks(rates); fig.tight_layout(); fig.savefig(f'{OUT}/{fn}'); plt.close(fig)
ladder('e1', 'sync', 'async', 'synchronous DB write', 'queue (async)', 'Accept path: p99 vs load', 'e1_submit_p99.png')
fig, ax = ax_(); rates = [1000, 2000, 3000, 4000]
for v, c, l in (('cacheoff', O, 'cache off'), ('cacheon', B, 'cache on')):
    ys = [J(f'e2_{v}_{r}.extra.json')['db_xacts'] / 12 for r in rates]
    ax.plot(rates, ys, color=c, lw=2, marker='o', ms=6, mec='white', mew=1.5, label=l)
ax.set_xlabel('read load (requests/s)'); ax.set_ylabel('database transactions / s'); ax.set_title('Read path: database load', loc='left', fontsize=11, color='#191919'); ax.legend(frameon=False); ax.set_xticks(rates)
fig.tight_layout(); fig.savefig(f'{OUT}/e2_db_load.png'); plt.close(fig)
fig, ax = ax_()
for n, c in ((1, '#9dc8f7'), (2, B), (3, '#0f4a96')):
    r = list(csv.DictReader(open(f'{RAW}/e3_workers{n}.progress.csv')))
    ax.plot([float(x['t']) for x in r], [int(x['backlog']) for x in r], color=c, lw=2, label=f'{n} worker' + ('s' if n > 1 else ''))
ax.set_xlabel('seconds since workers started'); ax.set_ylabel('events still waiting'); ax.set_title('Draining a backlog: 1, 2, 3 workers', loc='left', fontsize=11, color='#191919'); ax.legend(frameon=False)
fig.tight_layout(); fig.savefig(f'{OUT}/e3_scaleout.png'); plt.close(fig)
fig, ax = ax_(6.4, 3.8)
for name, c, l in (('e4_s2_full', B, 'cache + stale + breaker'), ('e4_s2_nostale', '#6aabf1', 'breaker, no stale'), ('e4_s2_none', O, 'no protection')):
    r = list(csv.DictReader(open(f'{RAW}/{name}.timeline.csv')))
    ax.plot([int(x['second']) for x in r], [100 * int(x['errors']) / max(1, int(x['sent'])) for x in r], color=c, lw=2, label=l)
ax.axvspan(10, 25, color=GR, alpha=.6, lw=0); ax.text(17.5, 103, 'database frozen', ha='center', fontsize=8, color=T2)
ax.set_ylim(0, 112); ax.set_xlabel('seconds'); ax.set_ylabel('% of reads failing'); ax.set_title('Database outage: read errors per second', loc='left', fontsize=11, color='#191919'); ax.legend(frameon=False, loc='center left', fontsize=8)
fig.tight_layout(); fig.savefig(f'{OUT}/e4_s2_errors.png'); plt.close(fig)

from pathlib import Path
import argparse
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import MaxNLocator, StrMethodFormatter
from matplotlib.patches import Rectangle

MODES = {
    'FIXED': ('Fixed (25)', '#717D8B', '--'),
    'AIMD_DEMAND_AWARE': ('Demand-aware AIMD', '#3267AA', '-.'),
    'ENHANCED': ('Enhanced AIMD', '#087F75', '-'),
}
SCENARIOS = {
    'demand_growth': ('Demand growth', '500 → 1,600 → 500 requests/s', 'growth', 'Growth', 'demand-growth'),
    'congestion': ('Resource congestion', 'Simulated downstream capacity: 100 → 12 → 100', 'capacity_drop', 'Capacity drop', 'congestion'),
    'intrinsic_slowdown': ('Intrinsic operation slowdown', 'Simulated base operation time: 20 → 60 → 20 ms', 'slowdown', 'Slowdown', 'intrinsic-slowdown'),
}
INK, MUTED, GRID, PHASE = '#192D42', '#506176', '#E0E6ED', '#F3F5F8'
PHASE_MID = '#E3E7EC'
plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 11, 'axes.labelcolor': MUTED,
                     'xtick.color': MUTED, 'ytick.color': MUTED, 'text.color': INK,
                     'axes.spines.top': False, 'axes.spines.right': False,
                     'axes.edgecolor': GRID, 'savefig.facecolor': 'white',
                     'axes.facecolor': 'white', 'figure.facecolor': 'white'})


def load_data(root):
    timeline = pd.read_csv(root / 'timeline.csv')
    summary = pd.read_csv(root / 'summary.csv')
    for frame in (timeline, summary):
        if not (frame.offered == frame.successful + frame.rejected).all():
            raise ValueError('Request accounting mismatch')
    if timeline.duplicated(['scenario', 'mode', 'repeat', 'second']).any():
        raise ValueError('Duplicate timeline rows')
    return timeline, summary


def series(ax, data, metric, boundary=False, mode_filter=None, linestyle_override=None,
           linewidth_override=None, alpha_band=.12, draw_band=True, z_override=None):
    modes = [mode_filter] if mode_filter else list(MODES.keys())
    for mode in modes:
        label, color, style = MODES[mode]
        subset = data[data['mode'] == mode]
        if subset.empty:
            continue
        p = subset.pivot(index='second', columns='repeat', values=metric).sort_index()
        if not p.notna().any().any():
            continue
        x = p.index.to_numpy(dtype=float) + (1 if boundary else .5)
        avg = p.mean(axis=1).to_numpy(dtype=float)
        low = p.min(axis=1).to_numpy(dtype=float)
        high = p.max(axis=1).to_numpy(dtype=float)
        if metric == 'limit_end':
            first = subset[subset.second == subset.second.min()].limit_start.to_numpy(dtype=float)
            x = np.r_[0, x]
            avg = np.r_[first.mean(), avg]
            low = np.r_[first.min(), low]
            high = np.r_[first.max(), high]
        z = z_override if z_override is not None else (5 if mode == 'ENHANCED' else 4 if mode == 'AIMD_DEMAND_AWARE' else 3)
        if draw_band:
            ax.fill_between(x, low, high, color=color, alpha=alpha_band, linewidth=0, zorder=2,
                            step='post' if boundary else None)
        ax.plot(x, avg, color=color, linestyle=linestyle_override or style,
                linewidth=linewidth_override or (2.2 if mode == 'ENHANCED' else 1.8),
                drawstyle='steps-post' if boundary else 'default', zorder=z, solid_capstyle='round')


def style_axis(ax, title, unit, length, start, end):
    ax.set_title(title, loc='left', fontsize=13, fontweight='bold', pad=8)
    ax.set_ylabel(unit, fontsize=10)
    ax.set_xlim(0, length)
    ax.set_xticks(np.arange(0, length + 1, max(1, length // 6)))
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_locator(MaxNLocator(5))
    ax.yaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'))
    ax.axvspan(start, end, color=PHASE, zorder=0)
    for point in (start, end):
        ax.axvline(point, color='#B2BECC', lw=1, ls=(0, (3, 3)), zorder=1)
    ax.grid(axis='y', color=GRID, linewidth=.7, zorder=0)
    ax.set_axisbelow(True)
    ax.tick_params(axis='both', length=0, labelsize=10, pad=5)


def draw_phase_strip(fig, left, right, bottom, height, length, start, end, mid_label):
    ax = fig.add_axes([left, bottom, right - left, height])
    ax.set_xlim(0, length)
    ax.set_ylim(0, 1)
    ax.axis('off')
    pad = 0.6
    sections = [
        (0, start, 'Initial', PHASE),
        (start, end, mid_label, PHASE_MID),
        (end, length, 'Recovery', PHASE),
    ]
    for x0, x1, label, color in sections:
        width = max(0, x1 - x0)
        if width <= 0:
            continue
        ax.add_patch(Rectangle((x0 + pad/2, 0.18), max(width - pad, 0.1), 0.64,
                               facecolor=color, edgecolor='none'))
        ax.text((x0 + x1) / 2, 0.50, label, ha='center', va='center',
                fontsize=15, fontweight='bold' if label == mid_label else 'normal', color=INK)
    for x, label in [(0, '0s'), (start, f'{start}s'), (end, f'{end}s'), (length, f'{length}s')]:
        ha = 'center'
        if x == 0:
            ha = 'left'
        elif x == length:
            ha = 'right'
        ax.text(x, 0.02, label, ha=ha, va='top', fontsize=11, color=INK)


def make_figure(timeline, summary, scenario, output):
    title, setup, phase_key, phase_label, filename = SCENARIOS[scenario]
    data = timeline[timeline.scenario == scenario].copy()
    phase = summary[(summary.scenario == scenario) & (summary.phase == phase_key)]
    if data.empty or phase.empty:
        return
    start = int(data[data.phase == phase_key].second.min())
    end = int(data[data.phase == phase_key].second.max()) + 1
    length = int(data.second.max()) + 1
    n = data['repeat'].nunique()
    counts = data.groupby(['mode', 'repeat']).second.nunique()
    if len(counts) != len(MODES) * n or not (counts == length).all():
        raise ValueError(f'Incomplete benchmark timeline: {scenario}')
    fig, axes = plt.subplots(3, 2, figsize=(13.2, 12.0))
    # Preserve the physical size of the plots and header; reserve a separate footer.
    def header_y(y):
        return (y * 11.2 + .8) / 12.0

    fig.subplots_adjust(left=.085, right=.97, top=header_y(.71),
                        bottom=header_y(.20), hspace=.60, wspace=.23)
    fig.text(.085, header_y(.967), 'RESILIENCE4J  /  ADAPTIVE BULKHEAD BENCHMARK', fontsize=10,
             weight='bold', color=MUTED)
    fig.text(.085, header_y(.932), title, fontsize=27, weight='bold')
    fig.text(.085, header_y(.904), setup + f'   •   {n} repetitions   •   {length}s measured per run', fontsize=12, color=MUTED)

    legend_handles = [Line2D([0], [0], color=c, linestyle=ls, lw=2.4, label=l) for l, c, ls in MODES.values()]
    fig.legend(handles=legend_handles, loc='upper center', bbox_to_anchor=(.53, header_y(.883)), ncol=3,
               frameon=False, fontsize=11)

    stats = phase.groupby('mode').mean(numeric_only=True)

    draw_phase_strip(fig, .085, .97, header_y(.752), .08 * 11.2 / 12.0, length, start, end, phase_label)

    plots = [
        (axes[0, 0], 'cohort_success_per_sec', 'Successful throughput', 'Requests/s', False),
        (axes[0, 1], 'limit_end', 'Concurrency limit', 'Permits', True),
        (axes[1, 0], 'rejection_pct', 'Rejected requests', 'Percent of offered (%)', False),
        (axes[1, 1], 'mean_active_operations_sampled', 'Actual concurrency', 'Sampled mean', False),
        (axes[2, 0], 'p95_total_ms', 'P95 end-to-end latency', 'Milliseconds', False),
        (axes[2, 1], 'reference_end_ms', 'Operation latency reference (M)', 'Milliseconds', True),
    ]
    for ax, metric, panel_title, unit, boundary in plots:
        series(ax, data, metric, boundary)
        if metric == 'cohort_success_per_sec':
            offered = data.groupby('second').offered.mean().sort_index()
            x = np.r_[offered.index.to_numpy(), length]
            ax.step(x, np.r_[offered.to_numpy(), offered.iloc[-1]], where='post',
                    color='#9BA6B3', linewidth=1.1, linestyle=':', zorder=2)
            ax.text(.99, .95, 'Dotted: offered load', transform=ax.transAxes, ha='right', va='top',
                    fontsize=8.8, color=MUTED, bbox=dict(facecolor='white', alpha=.85, edgecolor='none', pad=2))
        if metric == 'reference_end_ms':
            series(ax, data, 'mean_operation_ms', boundary=False, mode_filter='ENHANCED',
                   linestyle_override=(0, (1.2, 2.2)), linewidth_override=1.6,
                   draw_band=False, z_override=6)
        style_axis(ax, panel_title, unit, length, start, end)
        if metric == 'rejection_pct':
            ax.set_ylim(0, 100)
            ax.set_yticks([0, 25, 50, 75, 100])
        if metric == 'reference_end_ms':
            ax.text(.99, .10, 'Dotted teal = Enhanced O   •   Fixed: no latency reference',
                    transform=ax.transAxes, ha='right', fontsize=8.8, color=MUTED,
                    bbox=dict(facecolor='white', alpha=.85, edgecolor='none', pad=2))
        if ax in axes[2]:
            ax.set_xlabel('Elapsed time (s)', fontsize=10)

    fig.add_artist(Line2D([.085, .97], [2.28 / 12, 2.28 / 12],
                          transform=fig.transFigure, color=GRID, lw=.9))
    fig.text(.085, 2.05 / 12, 'MIDDLE PHASE  /  MEAN OF RUNS',
             fontsize=10, weight='bold', color=MUTED)
    for x, mode in zip([.085, .39, .695], MODES):
        label, color, _ = MODES[mode]
        row = stats.loc[mode]
        fig.text(x, 1.77 / 12, label, fontsize=11, weight='bold', color=color)
        fig.text(x, 1.50 / 12, f'{row.cohort_success_per_sec:,.0f} req/s  ·  {row.rejection_pct:.1f}% rejected', fontsize=11)
        fig.text(x, 1.24 / 12, f'P95 {row.p95_total_ms:.1f} ms  /  P99 {row.p99_total_ms:.1f} ms', fontsize=10, color=MUTED)

    fig.add_artist(Line2D([.085, .97], [.98 / 12, .98 / 12],
                          transform=fig.transFigure, color=GRID, lw=.9))
    fig.text(.085, .72 / 12,
             'Lines = mean per second; colored bands = observed min–max (not confidence intervals); gray background = middle phase.',
             fontsize=10, color=MUTED)
    fig.text(.085, .46 / 12,
             'Throughput groups by scheduled arrival; P95/P99 are for successful requests only and include scheduler delay. M is the latest published reference.',
             fontsize=10, color=MUTED)
    fig.savefig(output / f'{filename}.png', dpi=180, facecolor='white')
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description='Generate README-ready adaptive bulkhead benchmark plots.')
    parser.add_argument('--data-dir', type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument('--output-dir', type=Path, default=None)
    args = parser.parse_args()
    output = args.output_dir or args.data_dir / 'plots'
    output.mkdir(parents=True, exist_ok=True)
    timeline, summary = load_data(args.data_dir)
    for scenario in SCENARIOS:
        make_figure(timeline, summary, scenario, output)


if __name__ == '__main__':
    main()

"""Compose report figures from the Grafana "System Monitoring" renders in <results root>/screenshots.

The renders are 1600 px wide with two 780 px panel columns; each panel row is 304 px tall. A figure here is a grid of
cropped panels, optionally with a label above each row."""
import sys
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(sys.argv[1] if len(sys.argv) > 1 else 'benchmark-results')
SHOTS = ROOT / 'screenshots'
OUT = Path(__file__).resolve().parents[1] / 'images'
BG = (17, 18, 23)
FONT = ImageFont.truetype('/System/Library/Fonts/Supplemental/Arial.ttf', 30)

# (left, top) of each panel in the render; every panel is 780 x 296 px.
PANELS = {'records': (16, 64), 'backlog': (804, 64), 'group_lag': (16, 368), 'backpressure': (804, 368),
          'busy': (16, 672), 'checkpoint': (804, 672), 'restarts': (16, 976), 'cpu': (804, 976),
          'clickhouse': (16, 1584), 'offsets': (804, 1584)}
W, H, GAP, LABEL = 780, 296, 8, 48


def crop(name, panel):
    x, y = PANELS[panel]
    return Image.open(SHOTS / name).convert('RGB').crop((x, y, x + W, y + H))


def grid(rows, out, labels=None):
    cols = max(len(r) for r in rows)
    lab = LABEL if labels else 0
    img = Image.new('RGB', (cols * W + (cols - 1) * GAP, len(rows) * (H + lab) + (len(rows) - 1) * GAP), BG)
    draw = ImageDraw.Draw(img)
    for i, row in enumerate(rows):
        y = i * (H + lab + GAP)
        if labels:
            draw.text((8, y + 8), labels[i], fill=(230, 230, 230), font=FONT)
        for j, (name, panel) in enumerate(row):
            img.paste(crop(name, panel), (j * (W + GAP), y + lab))
    img.save(OUT / out)


grid([[('system_scale_w1_095eee.png', 'records'), ('system_scale_w1_095eee.png', 'backlog')],
      [('system_scale_w2_r3_095eee.png', 'records'), ('system_scale_w2_r3_095eee.png', 'backlog')],
      [('system_scale_w4_r3_99075d.png', 'records'), ('system_scale_w4_r3_99075d.png', 'backlog')]],
     'shot_scale.png', labels=['1 worker', '2 worker', '4 worker'])
tm = 'system_fault_tm_in_progress_r1_b88ac0.png'
grid([[(tm, 'records'), (tm, 'restarts')], [(tm, 'busy'), (tm, 'checkpoint')]], 'shot_fault_tm.png')
ch = 'system_fault_clickhouse_r1_b88ac0.png'
grid([[(ch, 'records'), (ch, 'clickhouse')]], 'shot_fault_clickhouse.png')
print('screenshots ->', OUT)

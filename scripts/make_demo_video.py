"""Build the demo video (MP4) and a small GIF from Grafana renders taken during a replay, in a live-broadcast style.

Usage: make_demo_video.py FRAMES_DIR SUMMARY_JSON OUT_DIR

FRAMES_DIR holds <dashboard>_<n>.png renders (system, global, quant; 1600 px wide, from
deploy/k8s/scripts/record-demo.sh) and frames.tsv with one line per render: file, dashboard, unix time of the
render, latest closed news window (data time), predicted decisions so far.

The video plays System, Global News, then Quant Research. Each section crops the dashboard to its main charts, adds
a lower-third (LIVE badge, section title, data clock) and a scrolling ticker, cross-fades between renders and points
at the panel to watch with a call-out. Frames are piped to ffmpeg, so nothing large is written to disk.
"""
import json
import subprocess
import sys
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

W, H, FPS = 1920, 1080, 25
BAR = 150                      # lower-third + ticker height
RED, AMBER, INK, GREEN = (226, 35, 26), (242, 166, 0), (20, 20, 20), (0, 184, 148)
BG, PANEL, TICK = (8, 9, 12), (14, 15, 20), (28, 29, 36)
DIN = '/System/Library/Fonts/Supplemental/DIN Condensed Bold.ttf'
TICKER = ('PHÁT LẠI DỮ LIỆU THẬT GDELT + BINANCE   •   TỐC ĐỘ 120 LẦN THỜI GIAN THỰC   •   '
          'KAFKA › FLINK › CLICKHOUSE › GRAFANA   •   CỤM GKE: 1 NODE HẠ TẦNG + 1 WORKER   •   '
          'KẾT QUẢ ĐƯỢC SO KHỚP VỚI BỘ ĐỐI CHỨNG DUCKDB   •   ')

# Per dashboard: crop box in the 1600 px render (main charts, no variable bar), section title, call-out
# (panel box in render pixels, label), which renders to use and how long each is shown.
SECTIONS = {
    'system': dict(crop=(8, 56, 1592, 668), title='Hệ thống: Kafka nhận dữ liệu, Flink xử lý liên tục',
                   callout=((16, 64, 796, 360), 'Số bản ghi Flink nhận mỗi giây'),
                   # "Last 15 minutes" still shows the previous run until ~11 minutes after the start.
                   keep=lambda r, t0: int(r[2])-t0 >= 11*60, step=2, per=0.7),
    'global': dict(crop=(8, 56, 1592, 744), title='Tin tức toàn cầu theo từng cửa sổ vừa đóng',
                   callout=((804, 64, 1584, 360), 'Chủ đề đang bùng nổ ở cửa sổ vừa đóng'),
                   keep=lambda r, t0: True, step=1, per=0.55),
    'quant': dict(crop=(8, 96, 1592, 746), title='Phân tích định lượng crypto mỗi 15 phút',
                  callout=((16, 408, 1584, 742), 'Dự báo (xanh) nằm trong dải chi phí ±0,24% (đỏ): không vào lệnh'),
                  # trades are replayed from 08/06 22:45: before that the market panels are empty
                  keep=lambda r, t0: bool(r[3]) and (r[3][3:5], r[3][:2], r[3][6:]) >= ('06', '08', '22:00'),
                  step=1, per=0.8),
}
ORDER = ['system', 'global', 'quant']


def din(size):
    return ImageFont.truetype(DIN, size)


def vn(x):
    """Vietnamese thousands separator."""
    return f'{x:,.0f}'.replace(',', '.')


def readable(path):
    try:
        with Image.open(path) as im:
            im.load()
        return True
    except OSError:
        return False


def section_frame(src, dash, num, data_time, wall, predicted, callout):
    """Static part of one section frame: cropped dashboard, call-out, lower-third, corner tags."""
    sec = SECTIONS[dash]
    im = Image.new('RGB', (W, H), BG)
    shot = Image.open(src).convert('RGB').crop(sec['crop'])
    scale = min(W/shot.width, (H-BAR-90)/shot.height)
    shot = shot.resize((int(shot.width*scale), int(shot.height*scale)), Image.LANCZOS)
    ox, oy = (W-shot.width)//2, 80+(H-BAR-80-shot.height)//2
    im.paste(shot, (ox, oy))
    d = ImageDraw.Draw(im)
    if callout:
        (x0, y0, x1, y1), label = sec['callout']
        cx, cy = sec['crop'][:2]
        box = [ox+(x0-cx)*scale, oy+(y0-cy)*scale, ox+(x1-cx)*scale, oy+(y1-cy)*scale]
        d.rectangle(box, outline=AMBER, width=5)
        f = din(36)
        tw = d.textlength(label, font=f)
        # label tab inside the box, top-right corner (panel titles sit top-left)
        d.rectangle((box[2]-tw-36, box[1], box[2], box[1]+58), fill=AMBER)
        d.text((box[2]-tw-18, box[1]+31), label, font=f, fill=INK, anchor='lm')
    tags = [f'FINSTREAM  {num:02d}/03', f'THỜI GIAN THỰC  {wall}'] + ([f'DỰ BÁO ĐÃ RA  {predicted}'] if dash == 'quant' else [])
    x = W-20
    for t in tags:
        tw = d.textlength(t, font=din(34))
        d.rectangle((x-tw-36, 14, x, 62), fill=(0, 0, 0) if t.startswith('FIN') else (28, 29, 36))
        d.text((x-tw-18, 39), t, font=din(34), fill='white', anchor='lm')
        x -= tw+48
    y = H-BAR
    d.rectangle((0, y, W, H), fill=PANEL)
    d.rectangle((0, y, W, y+6), fill=RED)
    d.rectangle((0, y+6, 190, y+96), fill=RED)
    d.text((222, y+53), sec['title'].upper(), font=din(60), fill='white', anchor='lm')
    d.rectangle((W-330, y+6, W, y+96), fill=AMBER)
    d.text((W-165, y+30), 'DỮ LIỆU TỚI', font=din(26), fill=INK, anchor='mm')
    d.text((W-165, y+66), data_time or '—', font=din(46), fill=INK, anchor='mm')
    return im


def live_overlay(im, t, ticker):
    """LIVE badge with a blinking dot, and the ticker scrolled to time t."""
    im = im.copy()
    d = ImageDraw.Draw(im)
    y = H-BAR
    if int(t*2) % 2 == 0:
        d.ellipse((30, y+40, 52, y+62), fill='white')
    d.text((64, y+51), 'LIVE', font=din(56), fill='white', anchor='lm')
    off = int(t*140) % ticker.width
    im.paste(ticker, (-off, y+96))
    im.paste(ticker, (ticker.width-off, y+96))
    return im


def ticker_image():
    f = din(32)
    once = ImageDraw.Draw(Image.new('RGB', (1, 1))).textlength(TICKER, font=f)
    copies = int(W//once)+1  # at least one screen wide so two strips tile without a gap
    im = Image.new('RGB', (round(once*copies), BAR-96), TICK)
    d = ImageDraw.Draw(im)
    for i in range(copies):  # one draw per copy keeps the period exact, so the seam is invisible
        d.text((round(once*i), (BAR-96)//2), TICKER, font=f, fill=(200, 200, 210), anchor='lm')
    return im


def title_card():
    im = Image.new('RGB', (W, H), (10, 10, 14))
    d = ImageDraw.Draw(im)
    d.rectangle((0, 380, W, 700), fill=(18, 19, 26))
    d.rectangle((0, 380, 24, 700), fill=RED)
    d.rectangle((140, 300, 420, 370), fill=RED)
    d.ellipse((165, 322, 191, 348), fill='white')
    d.text((205, 336), 'LIVE REPLAY', font=din(50), fill='white', anchor='lm')
    d.text((140, 470), 'FINSTREAM', font=din(170), fill='white', anchor='lm')
    d.text((140, 600), 'TIN TỨC TOÀN CẦU VÀ CRYPTO, XỬ LÝ TRỰC TUYẾN', font=din(66), fill=AMBER, anchor='lm')
    d.text((140, 760), 'GDELT + BINANCE  •  08/06/2025 00:00 – 09/06/2025 06:00  •  TUA NHANH 120×  •  GKE',
           font=din(40), fill=(170, 170, 180), anchor='lm')
    return im


def end_card(summary):
    im = Image.new('RGB', (W, H), (10, 10, 14))
    d = ImageDraw.Draw(im)
    ok = summary['status'] == 'PASS'
    v = summary.get('verification', {})
    d.rectangle((0, 330, W, 750), fill=(18, 19, 26))
    d.rectangle((0, 330, 24, 750), fill=GREEN if ok else RED)
    d.text((140, 430), f"KẾT QUẢ: {summary['status']}", font=din(150), fill=GREEN if ok else RED, anchor='lm')
    d.text((140, 565), f"{vn(summary.get('input_rows', 0))} BẢN GHI  •  XỬ LÝ TRONG "
           f"{summary.get('processing_s', 0)/60:.0f} PHÚT  •  TRUNG BÌNH {vn(summary.get('bounded_records_per_s', 0))} BẢN GHI/S",
           font=din(60), fill='white', anchor='lm')
    d.text((140, 665), f"KHỚP TỪNG KHOÁ VỚI BỘ ĐỐI CHỨNG DUCKDB: KẾT QUẢ NÓNG {v.get('hot', '?')}, "
           f"CHỦ ĐỀ NỔI LÊN {v.get('emerging', '?')}", font=din(46), fill=AMBER, anchor='lm')
    return im


def build_clips(frames_dir, rows):
    """[(static image, seconds, live)]: live clips get the LIVE badge and ticker on top."""
    t0 = min(int(r[2]) for r in rows)
    clips = []
    for num, dash in enumerate(ORDER, 1):
        sec = SECTIONS[dash]
        mine = sorted((r for r in rows if r[1] == dash), key=lambda r: int(r[2]))
        mine = [r for r in mine if sec['keep'](r, t0)][::sec['step']]
        for i, (name, _, ts, data_time, predicted) in enumerate(mine):
            elapsed = int(ts)-t0
            im = section_frame(frames_dir/name, dash, num, data_time, f'{elapsed//60:02d}:{elapsed % 60:02d}',
                               predicted, callout=i >= len(mine)*0.35)
            clips.append((im, 3.0 if i == len(mine)-1 else sec['per'], True))
    return clips


def main(frames_dir, summary_path, out_dir):
    frames_dir, out_dir = Path(frames_dir), Path(out_dir)
    rows = [line.split('\t') for line in (frames_dir/'frames.tsv').read_text().splitlines() if line.strip()]
    rows = [r for r in rows if readable(frames_dir/r[0])]  # a render cut off by a dropped connection is skipped
    summary = json.loads(Path(summary_path).read_text())
    clips = [(title_card(), 3.5, False)] + build_clips(frames_dir, rows) + [(end_card(summary), 5.0, False)]
    ticker = ticker_image()

    out_dir.mkdir(parents=True, exist_ok=True)
    mp4, gif = out_dir/'demo.mp4', out_dir/'demo.gif'
    enc = subprocess.Popen(['ffmpeg', '-y', '-loglevel', 'error', '-f', 'rawvideo', '-pix_fmt', 'rgb24',
                            '-s', f'{W}x{H}', '-r', str(FPS), '-i', '-', '-c:v', 'libx264', '-crf', '21',
                            '-preset', 'slow', '-pix_fmt', 'yuv420p', '-movflags', '+faststart', str(mp4)],
                           stdin=subprocess.PIPE)
    t = 0.0
    for k, (im, seconds, live) in enumerate(clips):
        nxt = clips[k+1] if k+1 < len(clips) else None
        n = round(seconds*FPS)
        # cross-fade into the next clip: short between renders of one section, longer between sections and cards
        fade = 0 if nxt is None else round((0.6 if seconds >= 3 else 0.25)*FPS)
        for f in range(n):
            frame = im
            if fade and f >= n-fade:
                frame = Image.blend(im, nxt[0], (f-(n-fade)+1)/(fade+1))
            if live and (nxt is None or nxt[2] or f < n-fade):
                frame = live_overlay(frame, t, ticker)
            enc.stdin.write(frame.tobytes())
            t += 1/FPS
    enc.stdin.close()
    if enc.wait():
        raise SystemExit('ffmpeg failed')
    subprocess.run(['ffmpeg', '-y', '-loglevel', 'error', '-i', str(mp4), '-vf',
                    'fps=4,scale=800:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=96[p];[b][p]paletteuse=dither=bayer',
                    str(gif)], check=True)
    print(f'{mp4} ({mp4.stat().st_size/1e6:.1f} MB), {gif} ({gif.stat().st_size/1e6:.1f} MB), {t:.0f} s, {len(clips)} clips')


if __name__ == '__main__':
    main(*sys.argv[1:4])

"""Build the demo video (MP4) and a small GIF from Grafana renders taken during a replay.

Usage: make_demo_video.py FRAMES_DIR SUMMARY_JSON OUT_DIR

FRAMES_DIR holds <dashboard>_<n>.png renders (system, global, quant) and frames.tsv with one line per render:
file, dashboard, unix time of the render, latest closed news window (data time), predicted decisions so far.
Each render gets a caption bar; the video plays System, then Global News, then Quant Research, each in time order.
"""
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

W, H, BAR = 1920, 1080, 120
BG, FG, MUTED, ACCENT = (17, 18, 23), (236, 236, 240), (160, 164, 175), (242, 166, 0)
FONT = '/System/Library/Fonts/Supplemental/Arial Unicode.ttf'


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


def font(size):
    return ImageFont.truetype(FONT, size)


def card(lines, path):
    """A full-screen text card: lines are (text, size, colour)."""
    im = Image.new('RGB', (W, H), BG)
    d = ImageDraw.Draw(im)
    total = sum(int(s*1.6) for _, s, _ in lines)
    y = (H-total)//2
    for text, size, colour in lines:
        f = font(size)
        d.text(((W-d.textlength(text, font=f))//2, y), text, font=f, fill=colour)
        y += int(size*1.6)
    im.save(path)


def frame(src, title, subtitle, clock, path):
    """A dashboard render scaled under a caption bar; clock is shown on the right of the bar."""
    im = Image.new('RGB', (W, H), BG)
    shot = Image.open(src).convert('RGB')
    scale = min(W/shot.width, (H-BAR)/shot.height)
    shot = shot.resize((int(shot.width*scale), int(shot.height*scale)), Image.LANCZOS)
    im.paste(shot, ((W-shot.width)//2, BAR))
    d = ImageDraw.Draw(im)
    d.text((40, 18), title, font=font(44), fill=FG)
    d.text((40, 74), subtitle, font=font(28), fill=MUTED)
    for i, text in enumerate(clock):
        f = font(30 if i == 0 else 26)
        d.text((W-40-d.textlength(text, font=f), 22+i*44), text, font=f, fill=ACCENT if i == 0 else MUTED)
    im.save(path)


SECTIONS = {
    'system': ('1. Hệ thống: Kafka nhận dữ liệu phát lại, Flink xử lý liên tục',
               'Bản ghi vào mỗi giây, backlog của nguồn Kafka, thời gian bận của từng toán tử, checkpoint'),
    'global': ('2. Tin tức toàn cầu cập nhật theo từng cửa sổ vừa đóng',
               'Số bài mỗi 15 phút, chủ đề đang bùng nổ so với toàn bộ lịch sử, vị trí sự kiện trên bản đồ'),
    'quant': ('3. Phân tích định lượng crypto mỗi 15 phút (BTC, ETH, SOL)',
              'Giá, số bài nhắc tới từng đồng, dự báo lợi suất 15 phút tới và lợi suất thực tế điền sau'),
}


def main(frames_dir, summary_path, out_dir):
    frames_dir, out_dir = Path(frames_dir), Path(out_dir)
    rows = [line.split('\t') for line in (frames_dir/'frames.tsv').read_text().splitlines() if line.strip()]
    rows = [r for r in rows if readable(frames_dir/r[0])]  # a render cut off by a dropped connection is skipped
    summary = json.loads(Path(summary_path).read_text())
    t0 = min(int(r[2]) for r in rows)
    work = Path(tempfile.mkdtemp())
    clips = []  # (png, seconds)

    card([('FinStream', 96, FG),
          ('Phát lại tin tức GDELT và giao dịch Binance thật qua Kafka, Flink, ClickHouse, Grafana', 38, MUTED),
          ('Dữ liệu 08/06/2025 00:00 → 09/06/2025 06:00, tua nhanh 120 lần, trên cụm GKE', 38, MUTED),
          ('Video ghép từ ảnh Grafana chụp trong lúc hệ thống đang chạy', 30, ACCENT)], work/'title.png')
    clips.append((work/'title.png', 4))

    for dash, step, per, hold in (('system', 3, 0.9, 2), ('global', 1, 0.6, 3), ('quant', 1, 0.9, 4)):
        mine = sorted((r for r in rows if r[1] == dash), key=lambda r: int(r[2]))[::step]
        if dash == 'quant':  # trades are replayed from 08/06 22:45: before that the market panels are empty
            mine = [r for r in mine if r[3] and (r[3][3:5], r[3][:2], r[3][6:]) >= ('06', '08', '22:00')]
        title, subtitle = SECTIONS[dash]
        for i, (name, _, ts, data_time, predicted) in enumerate(mine):
            elapsed = int(ts)-t0
            clock = [f'Dữ liệu tới: {data_time}' if data_time else 'Dữ liệu tới: (chưa có cửa sổ nào đóng)',
                     f'Thời gian thực: {elapsed//60:02d}:{elapsed % 60:02d}']
            if dash == 'quant':
                clock.append(f'Dự báo đã ra: {predicted}')
            out = work/f'{dash}_{i:04d}.png'
            frame(frames_dir/name, title, subtitle, clock, out)
            clips.append((out, hold if i == len(mine)-1 else per))

    v = summary.get('verification', {})
    card([(f"Kết quả: {summary['status']}", 80, (0, 184, 148) if summary['status'] == 'PASS' else (236, 70, 71)),
          (f"{vn(summary.get('input_rows', 0))} bản ghi, xử lý trong {summary.get('processing_s', 0)/60:.0f} phút, "
           f"trung bình {vn(summary.get('bounded_records_per_s', 0))} bản ghi/s", 38, FG),
          ('Kết quả streaming khớp từng khoá với bộ đối chứng DuckDB: '
           f"kết quả nóng {v.get('hot', '?')}, chủ đề nổi lên {v.get('emerging', '?')}", 34, MUTED)], work/'end.png')
    clips.append((work/'end.png', 5))

    concat = work/'list.txt'
    concat.write_text(''.join(f"file '{p}'\nduration {d}\n" for p, d in clips)+f"file '{clips[-1][0]}'\n")
    out_dir.mkdir(parents=True, exist_ok=True)
    mp4, gif = out_dir/'demo.mp4', out_dir/'demo.gif'
    subprocess.run(['ffmpeg', '-y', '-loglevel', 'error', '-f', 'concat', '-safe', '0', '-i', str(concat),
                    '-vf', 'fps=10,format=yuv420p', '-c:v', 'libx264', '-crf', '22', '-preset', 'slow',
                    '-movflags', '+faststart', str(mp4)], check=True)
    subprocess.run(['ffmpeg', '-y', '-loglevel', 'error', '-i', str(mp4), '-vf',
                    'fps=4,scale=960:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=128[p];[b][p]paletteuse=dither=bayer',
                    str(gif)], check=True)
    seconds = sum(d for _, d in clips)
    print(f'{mp4} ({mp4.stat().st_size/1e6:.1f} MB), {gif} ({gif.stat().st_size/1e6:.1f} MB), {seconds:.0f} s, '
          f'{len(clips)} clips')


if __name__ == '__main__':
    main(*sys.argv[1:4])

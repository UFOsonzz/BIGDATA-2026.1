"""Generate the evidence summary (PDF + slides + LaTeX tables) from recorded artifacts only.

Every number below is read from artifacts/ and results/: data audit, lake load, research protocol/metrics and the
latest suite report. Missing evidence is printed as NOT RUN; nothing is assumed to have passed.
"""
import json
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import cm
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, Image
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor

out = Path('artifacts'); out.mkdir(exist_ok=True)
tables = out/'report_tables'; tables.mkdir(exist_ok=True)


def load(path, default=None):
    p = Path(path)
    return json.loads(p.read_text()) if p.exists() else default


audit = load(out/'data_audit.json', {})
lake = load(out/'lake_load.json')
protocol = load(out/'research/protocol.json')
metrics = load(out/'research/model_metrics.json', [])
reports = sorted(Path('results').glob('suite_*/report.json'), key=lambda p: p.stat().st_mtime)
suite = load(reports[-1]) if reports else None
aggregates = suite['aggregates'] if suite else []
runs = suite['runs'] if suite else []


def fmt(value, digits=1):
    if value is None:
        return '—'
    if isinstance(value, float):
        return f'{value:,.{digits}f}'
    return f'{value:,}' if isinstance(value, int) else str(value)


def med(a, key, digits=1):
    s = a.get(key) or {}
    if not s.get('n'):
        return '—'
    return f"{fmt(s['median'],digits)} [{fmt(s['min'],digits)}–{fmt(s['max'],digits)}]" if s['n'] > 1 else fmt(s['median'],digits)


def phase(name):
    return [a for a in aggregates if a.get('phase') == name]


# ---------------------------------------------------------------- tables (shared by PDF and LaTeX)
T = {}
if audit:
    T['dataset'] = [['Source','Files','Raw rows','ZIP GB','Expanded GB']] + \
        [[k,fmt(v['files']),fmt(v['rows']),f"{v['zip_bytes']/1e9:.3f}",f"{v['expanded_bytes']/1e9:.3f}"] for k,v in audit['totals'].items()]
if lake:
    T['lake'] = [['Layer','Objects / rows','Status']] + [['Bronze raw objects',fmt(lake['raw_objects']),'—']] + \
        [[f'Silver {k}',f"{fmt(v['iceberg_rows'])} rows / {v['registered_files']} files",v['status']] for k,v in lake['silver'].items()]
T['scale'] = [['Workers','Runs (pass)','Steady rec/s','Bounded rec/s','Speed-up','Efficiency']] + \
    [[fmt(a['workers']),f"{a['runs']} ({a['pass']})",med(a,'steady_records_per_s'),med(a,'bounded_records_per_s'),
      fmt(a.get('speedup'),2),fmt(a.get('efficiency'),2)] for a in sorted(phase('scale'),key=lambda a:a['workers'] or 0)]
T['rate'] = [['Experiment','Runs (pass)','Steady rec/s','Kafka lag p95','Source p99 ms']] + \
    [[a['group'],f"{a['runs']} ({a['pass']})",med(a,'steady_records_per_s'),med(a,'kafka_lag_p95',0),med(a,'source_latency_p99_ms',0)] for a in phase('rate')]
T['tradeoffs'] = [['Experiment','Phase','Sink','Windows','Bounded rec/s']] + \
    [[a['group'],a['phase'],a['sink'],a['windows'],med(a,'bounded_records_per_s')] for a in phase('windows')+phase('sinks')]
T['faults'] = [['Fault','Runs (pass)','Total recovery s']] + \
    [[a['group'],f"{a['runs']} ({a['pass']})",med(a,'total_recovery_s')] for a in phase('faults')]
T['golden'] = [['Run','Status','Rows','Verification','Processing s']] + \
    [[r['name'],r['status'],fmt(r.get('input_rows')),json.dumps(r.get('verification',{})),fmt(r.get('processing_s'))] for r in runs if r.get('phase')=='golden']
subset = [m for m in metrics if m.get('target')=='target_return' and m.get('horizon')==15 and m.get('status')=='MEASURED']
T['models'] = [['Model','Asset','Test n','MAE','RMSE','IC']] + \
    [[m['model'],m['asset'],fmt(m['test_n']),f"{m['mae']:.6f}",f"{m['rmse']:.6f}",fmt(m.get('spearman_ic'),3)] for m in subset]


def latex(name, rows):
    esc = lambda x: str(x).replace('\\','\\textbackslash{}').replace('_','\\_').replace('%','\\%').replace('&','\\&').replace('#','\\#')
    body = ['\\begin{tabular}{'+'l'*len(rows[0])+'}','\\toprule',' & '.join(f'\\textbf{{{esc(c)}}}' for c in rows[0])+' \\\\','\\midrule']
    body += [' & '.join(esc(c) for c in r)+' \\\\' for r in rows[1:]] or ['\\multicolumn{'+str(len(rows[0]))+'}{c}{NOT RUN} \\\\']
    body += ['\\bottomrule','\\end{tabular}']
    (tables/f'{name}.tex').write_text('\n'.join(body)+'\n')


for name, rows in T.items():
    latex(name, rows)

# ---------------------------------------------------------------- PDF
font = 'Helvetica'
for location in ['/usr/share/fonts/TTF/DejaVuSans.ttf','/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf','/Library/Fonts/Arial Unicode.ttf']:
    if Path(location).exists():
        pdfmetrics.registerFont(TTFont('Body',location)); font = 'Body'; break
styles = getSampleStyleSheet()
for name in ['Normal','Title','Heading1','Heading2']:
    styles[name].fontName = font
styles.add(ParagraphStyle(name='Small',fontName=font,fontSize=8,leading=11))
items = []


def paragraph(s, style='Normal'):
    from xml.sax.saxutils import escape
    items.append(Paragraph(escape(s).replace('\n','<br/>'),styles[style])); items.append(Spacer(1,.2*cm))


def table(rows):
    if len(rows) == 1:
        paragraph('NOT RUN'); return
    t = Table([[Paragraph(str(x),styles['Small']) for x in row] for row in rows],repeatRows=1,hAlign='LEFT')
    t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#dceaf4')),('GRID',(0,0),(-1,-1),.3,colors.HexColor('#bccbd6')),
                           ('VALIGN',(0,0),(-1,-1),'TOP')]))
    items.append(t); items.append(Spacer(1,.3*cm))


def image(name):
    if (out/'plots'/name).exists():
        items.append(Image(str(out/'plots'/name),width=16*cm,height=7.4*cm))


paragraph('FinStream — evidence summary','Title')
paragraph('Generated from recorded artifacts. PASS means a recorded check; missing evidence is shown as NOT RUN.')
paragraph('1. Dataset','Heading1')
if audit:
    paragraph(f"UTC {audit['start_utc']} → {audit['end_utc_exclusive']} (exclusive), {audit['days']} days, "
              f"{audit['expanded_GB']:.3f} GB expanded. Manifest {audit['manifest_sha256']}.")
table(T.get('dataset',[['NOT RUN']])); image('dataset_sizes.png')
paragraph('2. Lake (Bronze/Silver)','Heading1'); table(T.get('lake',[['NOT RUN']]))
paragraph('3. Exactness (golden phase)','Heading1'); table(T['golden'])
paragraph('4. Scale-out','Heading1'); table(T['scale']); image('scale_out.png')
paragraph('5. Rate-limited producer: lag and latency','Heading1'); table(T['rate']); image('rate_lag.png')
paragraph('6. Window and sink trade-offs','Heading1'); table(T['tradeoffs'])
paragraph('7. Fault injection and recovery','Heading1'); table(T['faults'])
paragraph('8. Quantitative research','Heading1')
if protocol:
    paragraph(json.dumps({k:protocol[k] for k in ('train_end_exclusive','validation_end_exclusive','split','available_days','burst_baseline') if k in protocol},indent=2),'Small')
table(T['models']); image('model_mae.png')
SimpleDocTemplate(str(out/'FinStream_Report.pdf'),pagesize=(21*cm,29.7*cm),leftMargin=1.7*cm,rightMargin=1.7*cm,
                  topMargin=1.5*cm,bottomMargin=1.5*cm).build(items)

# ---------------------------------------------------------------- slides
prs = Presentation(); prs.slide_width = Inches(13.333); prs.slide_height = Inches(7.5)


def slide(title, lines):
    s = prs.slides.add_slide(prs.slide_layouts[6]); s.background.fill.solid(); s.background.fill.fore_color.rgb = RGBColor.from_string('0D1726')
    box = s.shapes.add_textbox(Inches(.7),Inches(.5),Inches(12),Inches(1)); p = box.text_frame.paragraphs[0]
    p.text = title; p.font.size = Pt(32); p.font.bold = True; p.font.color.rgb = RGBColor.from_string('59DDC5')
    box = s.shapes.add_textbox(Inches(.8),Inches(1.7),Inches(11.8),Inches(5.3)); tf = box.text_frame; tf.word_wrap = True
    for i, line in enumerate(lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph(); p.text = line; p.font.size = Pt(22)
        p.font.color.rgb = RGBColor.from_string('E4EDF8'); p.space_after = Pt(16)


slide('FinStream',['Global news analytics + crypto market research','Kafka · Flink · Iceberg/MinIO · ClickHouse · DuckDB · Kubernetes'])
if audit:
    slide('Dataset',[f"{audit['expanded_GB']:.3f} GB expanded · {audit['days']} UTC days",
                     f"{audit['start_utc'][:10]} → {audit['end_utc_exclusive'][:10]} (exclusive)",
                     f"{sum(v['files'] for v in audit['totals'].values()):,} validated archives"])
slide('Scale-out',[' · '.join(r[:1]+r[2:3]+r[4:]) for r in T['scale'][1:]] or ['NOT RUN'])
slide('Lag and latency',[' · '.join(r) for r in T['rate'][1:]] or ['NOT RUN'])
slide('Faults',[' · '.join(r) for r in T['faults'][1:]] or ['NOT RUN'])
prs.save(out/'FinStream_Slides.pptx')
print(out/'FinStream_Report.pdf', out/'FinStream_Slides.pptx', tables)

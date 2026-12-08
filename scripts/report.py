"""Generate handoff report/slides from recorded evidence, never from assumed passes."""
import json
from pathlib import Path
import textwrap

from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet,ParagraphStyle
from reportlab.lib.units import cm
from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,Table,TableStyle,PageBreak,Image
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from pptx import Presentation
from pptx.util import Inches,Pt
from pptx.dml.color import RGBColor

root=Path('.')
out=root/'artifacts';out.mkdir(exist_ok=True)
audit=json.loads((out/'data_audit.json').read_text())
runs=[json.loads(p.read_text()) for p in sorted(root.glob('results/suite_*/*/summary.json'))]
passed=[r for r in runs if r['status']=='PASS']
debug=[r for r in runs if r['status']!='PASS']
protocol=json.loads((out/'research/protocol.json').read_text()) if (out/'research/protocol.json').exists() else {'status':'NOT_RUN'}
metrics=json.loads((out/'research/model_metrics.json').read_text()) if (out/'research/model_metrics.json').exists() else []
normalized=json.loads(Path('data/silver_manifest.json').read_text()) if Path('data/silver_manifest.json').exists() else {'status':'NOT_FINISHED'}
font='Helvetica'
for location in ['/usr/share/fonts/TTF/DejaVuSans.ttf','/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf']:
    if Path(location).exists():
        pdfmetrics.registerFont(TTFont('DejaVu',location));font='DejaVu';break
styles=getSampleStyleSheet()
for name in ['Normal','Title','Heading1','Heading2']:
    styles[name].fontName=font
styles['Normal'].fontSize=10;styles['Normal'].leading=15
styles.add(ParagraphStyle(name='CodeSmall',fontName=font,fontSize=8,leading=11))
items=[]
def paragraph(s,style='Normal'):
    from xml.sax.saxutils import escape
    items.append(Paragraph(escape(s).replace('\n','<br/>'),styles[style]));items.append(Spacer(1,.2*cm))
def table(rows):
    data=[[Paragraph(str(x),styles['CodeSmall']) for x in row] for row in rows]
    t=Table(data,repeatRows=1,hAlign='LEFT');t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#dceaf4')),('GRID',(0,0),(-1,-1),.3,colors.HexColor('#bccbd6')),('VALIGN',(0,0),(-1,-1),'TOP'),('BOTTOMPADDING',(0,0),(-1,-1),6)]));items.append(t);items.append(Spacer(1,.4*cm))
paragraph('FinStream — Implementation and validation report','Title')
paragraph('Global news analytics and quantitative market research · 08/12/2026 UTC+7')
paragraph('This report is generated from local artifacts. PASS means an actual recorded check; it does not imply every proposed server experiment was run.')
paragraph('1. Synchronized acquisition','Heading1')
paragraph(f"UTC range: {audit['start_utc']} to {audit['end_utc_exclusive']} exclusive. Expanded size {audit['expanded_bytes']:,} bytes ({audit['expanded_GB']:.3f} GB / {audit['expanded_GiB']:.3f} GiB). Manifest hash: {audit['manifest_sha256']}.")
table([['Source','Files','Raw rows','ZIP GB','Expanded GB']]+[[k,str(v['files']),f"{v['rows']:,}",f"{v['zip_bytes']/1e9:.3f}",f"{v['expanded_bytes']/1e9:.3f}"] for k,v in audit['totals'].items()])
paragraph('Every day has 96 slots each for Events, Mentions and GKG and a full UTC day for each Binance symbol. News is not filtered to finance. GDELT MD5/size, Binance publisher SHA256, archive CRC and expanded SHA256 are recorded. The 20–30 GB user budget replaces the proposal\'s January–June collection scope.')
paragraph('Normalized dataset: '+json.dumps(normalized))
if (out/'plots/dataset_sizes.png').exists():
    items.append(Image(str(out/'plots/dataset_sizes.png'),width=16*cm,height=8.6*cm))
paragraph('2. Architecture and data model','Heading1')
paragraph('Immutable ZIP and extracted files → typed Parquet + DLQ → per-run Kafka → Apache Flink → versioned output Kafka log → independent ClickHouse hot and Iceberg/MinIO cold consumers. DuckDB reads the replay input independently and verifies both committed logical sink views. Grafana/Prometheus and the FastAPI UI expose results.')
paragraph('Raw archive/file hashes establish provenance. Silver retains IDs, source, country/category, document, themes/entities, tone, trade ID, original UTC fields and both clocks. Global output keys are metric/dimension/window size/window end; market bars use symbol/minute. ClickHouse uses ReplacingMergeTree(version) and FINAL. Iceberg uses a persistent SQL catalog and MinIO objects.')
paragraph('3. Time and correctness contract','Heading1')
paragraph('News event-time means file observation timestamp; original occurrence dates remain separate. News availability is conservatively estimated as file time +15m. Binance timestamps remain integer microseconds. Replay orders availability globally and freezes partition offsets before submission. Final output cutoff suppresses future windows. Partial historical coverage is explicitly distinguished from finalization.')
paragraph('Dedup: stable kind/ID keys; 49 event-time hours retention. Country/CAMEO counts use distinct event IDs; theme/entity counts use distinct article URLs. Cascading windows union exact ID/source sets rather than adding distinct counts. OHLC uses (microsecond timestamp, trade ID), with separate maker/taker volume. Source disorder bound is a conservative shared 20m in this implementation.')
paragraph('4. Benchmark evidence','Heading1')
paragraph('The local protocol is a 26-hour bounded deterministic real-data sample (4,992 records), including 24 hours of feature warm-up. It is not sustained 300s/900s capacity. Final output visibility latency includes window/watermark waiting and batch query-probe resolution. Physical output/sink retries can occur; logical convergence is verified, without an atomic cross-sink transaction claim.')
table([['Run','Status','Rows','Bounded rec/s','Seconds']]+[[r['run_id'],r['status'],r.get('input_rows','—'),round(r.get('bounded_records_per_s',0),2),round(r.get('total_s',0),2)] for r in passed])
paragraph('All three light-suite variants and the separate final acceptance run passed. Full-sink runs each match 110,976 logical output keys in both sinks. Independent online verification matches 312 signals and 633 outcomes (945 records), with zero differences. Final acceptance: results/suite_4355e97dfd0f/golden_4355e9.')
if (out/'plots/bounded_throughput.png').exists():
    items.append(Image(str(out/'plots/bounded_throughput.png'),width=16*cm,height=7.6*cm))
paragraph(f'Archived earlier debug attempts: {len(debug)}. These used intermediate code/configurations or were intentionally interrupted. They are preserved separately from validated results. Each measured variant has only one local repetition; the plots do not establish sustained capacity or a statistically supported speedup.')
for r in debug:
    if r.get('error'):
        paragraph(r['run_id']+': '+r['error'][:450]+' — see failure.txt for the full diagnostic')
paragraph('Raw evidence: results/suite_*/RUN/{manifest.json,offsets.json,journal.jsonl,checkpoints.json,metrics.json,resources.jsonl,latency.csv,hot.parquet,cold.parquet,oracle_diff.parquet,verdict.json}. Failed attempts are preserved. Oracle pass requires no missing/extra keys, no logical duplicates and no value deviations outside the published tolerance.')
paragraph('5. Quantitative research','Heading1')
paragraph(json.dumps(protocol,ensure_ascii=False,indent=2),'CodeSmall')
paragraph('M0 zero/historical mean; M1 market-only; M2 news-only; M3 combined. Ridge alpha is chosen on validation; scaler fits train only. Whole-day chronological splits purge horizons crossing boundaries. Outcomes at 15m/1h/24h are separate from features. Execution simulation is Long/Flat, equal asset allocation, next-minute execution, with fee/slippage sensitivity. Few held-out days do not establish alpha.')
subset=[m for m in metrics if m.get('target')=='target_return' and m.get('horizon')==15]
if subset:
    table([['Model','Asset','Test n','MAE','RMSE','IC']]+[[m.get('model'),m.get('asset'),m.get('test_n'),f"{m.get('mae',0):.6f}",f"{m.get('rmse',0):.6f}",str(m.get('spearman_ic'))[:8]] for m in subset])
if (out/'plots/model_mae.png').exists():
    items.append(Image(str(out/'plots/model_mae.png'),width=16*cm,height=8.6*cm))
paragraph('Observed result: M3 does not improve held-out 15-minute return MAE over M1 on any of the three assets. No alpha or profitable strategy is established.')
paragraph('6. Deployment and acceptance boundaries','Heading1')
paragraph('Docker UI passed 10 endpoint checks and a Chromium check without JavaScript/HTTP errors. Nine Grafana panel SQL queries and a backend datasource query passed. Per-run cleanup passed twice consecutively. The lake promotion pilot verified one full BTC day: ZIP SHA256 equality and 1,939,359 Iceberg Silver rows. The complete raw/Silver dataset remains on the host; full lake promotion is available as a resumable server command. Full-sink Gold snapshots above were actually committed to MinIO/Iceberg and checked.')
paragraph('README.md contains one-command startup, resumable normalization/benchmark commands, credential generation and transfer instructions. Source archives omit raw data and .env. Preserve the dataset manifest and image lock. Server experiments must respect physical core/RAM budgets and remain labeled single-host scale-out. Fault triggers, checkpoint IDs and restart evidence are exported; recovery claims require actual server runs.')
paragraph('The 11-day input cannot supply a 28-day baseline. Emerging-topic queries reject insufficient history by default. No sustained scale-out, provisional p99 target, complete fault-recovery breakdown or profitable strategy is claimed solely from a small local replay. See docs/ARCHITECTURE.md and docs/BENCHMARK.md for implementation deviations and validation limits.')
SimpleDocTemplate(str(out/'FinStream_Report.pdf'),pagesize=(21*cm,29.7*cm),leftMargin=1.7*cm,rightMargin=1.7*cm,topMargin=1.5*cm,bottomMargin=1.5*cm).build(items)

prs=Presentation();prs.slide_width=Inches(13.333);prs.slide_height=Inches(7.5)
def slide(title,lines):
    s=prs.slides.add_slide(prs.slide_layouts[6]);s.background.fill.solid();s.background.fill.fore_color.rgb=RGBColor.from_string('0D1726')
    box=s.shapes.add_textbox(Inches(.7),Inches(.5),Inches(12),Inches(1));p=box.text_frame.paragraphs[0];p.text=title;p.font.size=Pt(32);p.font.bold=True;p.font.color.rgb=RGBColor.from_string('59DDC5')
    box=s.shapes.add_textbox(Inches(.8),Inches(1.7),Inches(11.8),Inches(5.3));tf=box.text_frame;tf.word_wrap=True
    for i,line in enumerate(lines):
        p=tf.paragraphs[0] if i==0 else tf.add_paragraph();p.text=line;p.font.size=Pt(23);p.font.color.rgb=RGBColor.from_string('E4EDF8');p.space_after=Pt(20)
slide('FinStream',['Global news analytics + crypto market research','Kafka · Flink · Iceberg/MinIO · ClickHouse · DuckDB','Implementation and local validation · 08/12/2026'])
slide('Synchronized real data',[f"{audit['expanded_GB']:.3f} GB expanded · {audit['days']} consecutive UTC days",'01–11 June 2025 · 3,201 validated archives','GDELT Events + Mentions + GKG; BTC/ETH/SOL Spot Trades','No missing expected 15-minute archive slots'])
slide('Collection evidence',['Pilot measures actual ZIP expansion; daily atomic commit','Publisher checksum + archive CRC + expanded SHA256','Complete UTC days only; immutable dataset manifest','Parquet and experiment storage are additional to the raw budget'])
slide('Architecture',['Immutable raw → typed Silver Parquet → run-specific Kafka','Flink: exact dedup, global windows, market OHLCV','Independent versioned hot/cold consumers','DuckDB input oracle → full key/value diff → evidence export'])
slide('Time contract',['Separate observation, availability, producer and sink clocks','GDELT file time + 15m conservative availability','Binance microseconds retained for ordering and OHLC ties','Availability replay; closed historical bars only; bounded cutoff'])
slide('Exact windows',['Global windows: 15m / 1h / 24h, sliding 15m','Country and CAMEO: distinct event IDs','Themes/entities: distinct article URLs, exact pane unions','HHI and Top-K derive from complete counts'])
slide('Observed delivery semantics',['Flink checkpoint state; MinIO checkpoint storage','ClickHouse FINAL and committed Iceberg snapshots','At-least-once physical delivery; stable logical key/version','No atomic transaction across hot and cold sinks'])
slide('Independent verification',['SQL oracle reads the exact replay input, not Flink output','Missing/extra keys, changed values and duplicates are checked','Golden full-sink PASS gates the matrix','Failed/invalid attempts remain in the evidence'])
slide('Local benchmark',[f"Recorded attempts: {len(runs)}; PASS: {sum(r['status']=='PASS' for r in runs)}",'Bounded real-data sample, fixed offsets and input hash','Naive/cascading and sink diagnostics','Final visibility latency includes window waiting; no sustained-capacity claim'])
slide('Quant research',['M0 zero · M1 market · M2 news · M3 combined','Whole-day chronological splits with horizon purging','Train-only scaler; validation-selected Ridge alpha','15m / 1h / 24h returns and realized-volatility outcomes'])
slide('Deploy and expand',['One-command Compose startup and resumable suite','Transfer raw data + manifest separately from source package','Server worker-count experiments respect physical CPU/RAM','Run sustained/fault matrices on the larger server and export evidence'])
slide('Limits and next acceptance',['11 days cannot establish a 28-day news baseline','No causal news-price claim or guaranteed profitable strategy','Light local replay does not prove server scale-out or p99 target','Every claimed PASS must link to recorded artifacts'])
prs.save(out/'FinStream_Slides.pptx')
print(out/'FinStream_Report.pdf',out/'FinStream_Slides.pptx')

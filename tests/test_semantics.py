import copy
import json
from pathlib import Path
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from finstream.download import acquire
from finstream.oracle import oracle,verify
from finstream.sinks import OUT_SCHEMA


def record(**changes):
    r=dict(id='e1',kind='export',event_us=1_000_000,available_us=1_000_000,country='VN',category='01',
           document='https://example.org/a',event_id='e1',source='example.org',themes='',entities='',
           tone=0.,symbol='',price=0.,qty=0.,maker=False,trade_id=0,lat=10.,lon=105.,original_time='',seq=0,producer_ms=0)
    r.update(changes)
    return r


def fixture(path):
    rows=[record(),record(seq=1),record(id='e2',event_id='e2',country='US',event_us=16*60000000,available_us=16*60000000,seq=2),
          record(id='g1',kind='gkg',themes='ECON;CRYPTO;',event_us=2*60000000,available_us=2*60000000,seq=3),
          record(id='g2',kind='gkg',themes='ECON;',event_us=17*60000000,available_us=17*60000000,seq=4),
          record(id='m1',kind='mentions',event_id='e1',seq=5),
          record(id='BTC|2',kind='trades',symbol='BTCUSDT',event_us=40_000_001,available_us=40_000_001,price=102.,qty=2.,trade_id=2,seq=6),
          record(id='BTC|1',kind='trades',symbol='BTCUSDT',event_us=40_000_001,available_us=40_000_001,price=100.,qty=1.,trade_id=1,seq=7),
          record(id='BTC|3',kind='trades',symbol='BTCUSDT',event_us=30_000_000,available_us=50_000_000,price=99.,qty=3.,trade_id=3,maker=True,seq=8)]
    pq.write_table(pa.Table.from_pylist(rows),path)
    return rows


def test_dedup_distinct_across_panes_and_ohlc_ties(tmp_path):
    p=tmp_path/'input.parquet';fixture(p)
    out=tmp_path/'expected.parquet';oracle(p,out,60*60000000)
    rows=pq.read_table(out).to_pylist()
    bar=next(x for x in rows if x['metric']=='market')
    assert (bar['open'],bar['close'],bar['high'],bar['low'],bar['volume'],bar['count'])==(99,102,102,99,6,3)
    # Same document appears in two panes; one-hour count must remain one.
    theme=next(x for x in rows if x['metric']=='theme' and x['dimension']=='ECON' and x['window_minutes']==60 and x['window_end']==60*60000000)
    assert theme['count']==1
    country=next(x for x in rows if x['metric']=='country' and x['dimension']=='VN' and x['window_minutes']==15)
    assert country['count']==1
    assert max(x['window_end'] for x in rows)<=60*60000000


def test_verifier_detects_extra_missing_and_changed_values(tmp_path):
    inp=tmp_path/'input.parquet';fixture(inp)
    out=tmp_path/'expected.parquet';oracle(inp,out,60*60000000)
    assert verify(out,out,tmp_path)['status']=='PASS'
    table=pq.read_table(out);rows=table.to_pylist();rows[0]['count']+=1;rows.pop()
    rows.append({**rows[-1],'dimension':'extra_key'})
    pq.write_table(pa.Table.from_pylist(rows,schema=table.schema),tmp_path/'bad.parquet')
    verdict=verify(out,tmp_path/'bad.parquet',tmp_path)
    assert verdict['status']=='FAIL' and set(verdict['differences'])=={'value','missing','extra'}


def test_download_crc_checksum_and_resume(tmp_path):
    import hashlib
    pilot=tmp_path/'pilot';pilot.mkdir()
    p=pilot/'sample.zip'
    with zipfile.ZipFile(p,'w') as z:
        z.writestr('sample.tsv','a\tb\n1\t2\n')
    spec={'source':'gdelt','kind':'export','day':'2025-06-01','url':'https://invalid.test/sample.zip',
          'checksum':hashlib.md5(p.read_bytes()).hexdigest()}
    result=acquire(spec,tmp_path)
    assert result['rows']==2 and result['expanded_bytes']==8
    assert acquire(spec,tmp_path)==result
    (tmp_path/'raw/gdelt/sample.json').unlink()
    spec['checksum']='0'*32
    with pytest.raises(ValueError,match='Checksum mismatch'):
        acquire(spec,tmp_path)


def test_path_traversal_archive_rejected(tmp_path):
    import hashlib
    pilot=tmp_path/'pilot';pilot.mkdir()
    p=pilot/'bad.zip'
    with zipfile.ZipFile(p,'w') as z:
        z.writestr('../escape','oops')
    spec={'source':'gdelt','kind':'export','day':'2025-06-01','url':'https://invalid.test/bad.zip','checksum':hashlib.md5(p.read_bytes()).hexdigest()}
    with pytest.raises(ValueError,match='Unexpected archive'):
        acquire(spec,tmp_path)


def test_actual_mentions_schema_retains_two_trailing_empty_fields(tmp_path):
    from finstream.prepare import prepare
    p=tmp_path/'mentions.tsv'
    row=['42','20250601000000','20250601000000','1','example.org','https://example.org/article','2','3','4','5','1','100','9','-2.5','','']
    p.write_text('\t'.join(row)+'\n')
    manifest={'manifest_sha256':'fixture','files':[{'kind':'mentions','slot':'20250601000000','day':'2025-06-01',
        'extracted_path':p.name,'path':'raw/fixture.zip','rows':1}]}
    (tmp_path/'manifest.json').write_text(json.dumps(manifest))
    result=prepare(tmp_path)
    assert result[0]['valid_rows']==1
    normalized=pq.read_table(next((tmp_path/'silver'/'mentions').glob('*.parquet'))).to_pylist()[0]
    assert normalized['tone']==-2.5
    assert normalized['available_us']-normalized['event_us']==900_000000


def test_availability_features_and_missing_price_are_causal(tmp_path):
    from finstream.research import build_features
    p=tmp_path/'input.parquet';fixture(p)
    (tmp_path/'manifest.json').write_text(json.dumps({'dataset_id':'fixture','manifest_sha256':'fixture',
        'start_utc':'1970-01-01T00:00:00Z','end_utc_exclusive':'1970-01-01T01:00:00Z','days':['1970-01-01'],
        'symbols':['BTCUSDT','ETHUSDT','SOLUSDT']}))
    out=tmp_path/'research';out.mkdir()
    build_features(tmp_path,out,p,(0,3600_000000))
    rows=pq.read_table(out/'features.parquet').to_pylist()
    r=next(x for x in rows if x['symbol']=='BTCUSDT' and x['t']==900_000000 and x['horizon_minutes']==15)
    assert r['news_15']==1 and r['news_60']==1
    assert r['price'] is None and r['target_return'] is None
    assert r['volatility_60'] is None
    assert {x['symbol'] for x in rows}=={'BTCUSDT','ETHUSDT','SOLUSDT'}

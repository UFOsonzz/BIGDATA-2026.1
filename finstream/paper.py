"""Long/Flat round-trip simulation, validation-selected margin, next-minute execution."""
import json
import math
from pathlib import Path

import numpy as np


def paper_metrics(predictions,bars,margin,fee_bps=10,slippage_bps=2):
    import pandas as pd
    rows=[]
    costs=2*(fee_bps+slippage_bps)/10000
    lookup={(r.symbol,int(r.t)):r for r in bars.itertuples()}
    for (_,row),prediction in predictions:
        # Wait a full minute after decision, then take next minute's first trade.
        entry=lookup.get((row.symbol,int(row.t)+120_000000))
        exit_bar=lookup.get((row.symbol,int(row.t)+960_000000))
        if entry is None or exit_bar is None:
            continue
        active=prediction>costs+margin
        gross=exit_bar.close/entry.open-1 if active else 0.
        net=gross-costs if active else 0.
        rows.append({'symbol':row.symbol,'t':int(row.t),'exit_us':int(row.t)+960_000000,
                     'prediction':float(prediction),'position':int(active),'net_return':float(net),
                     'entry':float(entry.open),'exit':float(exit_bar.close)})
    if not rows:
        return {'status':'INSUFFICIENT_DATA'},rows
    frame=pd.DataFrame(rows)
    # Each asset has a fixed one-third allocation; idle allocation stays cash.
    per_decision=frame.groupby('t').net_return.sum()/3
    equity=(1+per_decision).cumprod()
    daily=(1+per_decision).groupby(pd.to_datetime(per_decision.index,unit='us',utc=True).date).prod()-1
    sharpe=float(daily.mean()/daily.std(ddof=1)*math.sqrt(365)) if len(daily)>1 and daily.std(ddof=1)>0 else None
    metrics={'status':'MEASURED','margin':margin,'fee_bps_per_side':fee_bps,'slippage_bps_per_side':slippage_bps,
             'cumulative_net_return':float(equity.iloc[-1]-1),
             'max_drawdown':float(min(0,((equity/np.maximum.accumulate(np.r_[1.,equity.to_numpy()])[1:])-1).min())),
             'turnover':float(frame.position.sum()*2/3),'sharpe_365':sharpe,'observations':len(rows),
             'active_round_trips':int(frame.position.sum()),'days':len(daily),
             'execution':'enter after 60s at next minute open, exit 15m later; fixed equal asset allocation; round-trip costs',
             'limitation':'Few held-out days; daily Sharpe is descriptive, not evidence of alpha'}
    return metrics,rows

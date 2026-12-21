import pandas as pd,numpy as np,glob,json,os
from pathlib import Path
P=Path('/tmp/btc_d12')
paths=sorted(P.glob('20??-??.csv'))
p=pd.concat([pd.read_csv(f,header=None,names=['t','o','c']) for f in paths],ignore_index=True).set_index('t').sort_index()
assert p.index.is_unique and (np.diff(p.index)==900).all()
d=pd.read_csv(P/'15m.csv.gz')
d['t']=pd.to_datetime(d.interval_open_utc,utc=True).astype('int64')//10**9
d['e']=pd.to_datetime(d.interval_close_utc,utc=True).astype('int64')//10**9
assert (d.e-d.t==900).all() and d.t.is_unique and (np.diff(d.t)==900).all()
d=d.set_index('t')
cols=['spot_cvd_delta_btc','spot_volume_btc','perp_cvd_delta_btc','perp_volume_btc','open_interest_binance_btc']
q=d[cols].join(p,how='left')
s=q[cols[0]]; sv=q[cols[1]]; f=q[cols[2]]; fv=q[cols[3]]; oi=q[cols[4]]
assert ((s.abs()<=sv+1e-5)|s.isna()).all() and ((f.abs()<=fv+1e-5)|f.isna()).all()
assert (oi.dropna()>0).all()
n=len(q); ret=q.c.shift(-1)/q.o-1
drop=ret<=-.01
complete=q[cols].notna().all(axis=1)
event_oi=oi.shift(-1)/oi.shift(1)-1 # prior close at event start, second close at event end
event_spot=(s+s.shift(-1))/(sv+sv.shift(-1))
event_perp=(f+f.shift(-1))/(fv+fv.shift(-1))
# observe next 45m (3 15m bars) and add 15m lag after confirmation; baseline shares entry
rs=sum(s.shift(-k) for k in (2,3,4))/sum(sv.shift(-k) for k in (2,3,4))
rf=sum(f.shift(-k) for k in (2,3,4))/sum(fv.shift(-k) for k in (2,3,4))
roi=oi.shift(-4)/oi.shift(-1)-1
bounce=q.c.shift(-4)/q.c.shift(-1)-1
v=pd.DataFrame({'ret':ret,'event_oi':event_oi,'es':event_spot,'ef':event_perp,'bounce':bounce,'rs':rs,'rf':rf,'roi':roi},index=q.index)
v['entry']=q.o.shift(-6)
for h in (3,6,24):
    v['gross'+str(h)]=q.o.shift(-(6+h*4))/v.entry-1
    v['net'+str(h)]=(1+v['gross'+str(h)])*(1-.0045)/(1+.0045)-1
v['bjt']=pd.to_datetime(v.index,unit='s',utc=True).tz_convert('Asia/Shanghai')
# 30m disjoint aligned, exact required values, all forward horizon available and same split, 24h cooldown from ENTRY (event starts same lag)
v['split']=np.where(v.bjt.dt.year<=2024,'dev','hold')
valid=v[cols2:=['ret','event_oi','es','ef','bounce','rs','rf','roi','entry','net3','net6','net24']].notna().all(axis=1)
# exclude 2024-12-31 events whose 24h labels cross hold
end=v.bjt+pd.Timedelta(minutes=90+24*60)
valid &= ~((v.split=='dev')&(end.dt.year>=2025))
aligned=v.bjt.dt.minute.isin([0,30])
v['morning']=v.bjt.dt.hour==6
v['month']=v.bjt.dt.strftime('%Y-%m')
valid &= np.isfinite(v[cols2]).all(axis=1)
events=v[aligned & drop & valid].copy()
# separate global and morning cohorts, fixed cooldown first eligible, within split
def cooldown(a):
    keep=[];last=-10**20
    for t in a.index:
        if t>=last+86400:keep.append(t);last=t
    return a.loc[keep]
def groups(a):
    # purely observational, different subsets; price bounce identical comparator
    px=a.bounce>=.003
    return {
    'all_price_drops':pd.Series(True,index=a.index),
    'event_OI_down':a.event_oi<=-.003,
    'event_OI_up_perp_sell':(a.event_oi>=.003)&(a.ef<0),
    'event_both_sell':(a.es<0)&(a.ef<0),
    'event_spot_buy_perp_sell':(a.es>0)&(a.ef<0),
    'price_bounce_ge_0.3pct':px,
    'bounce_dual_buy':px&(a.rs>0)&(a.rf>0),
    'bounce_dual_buy_OI_up':px&(a.rs>0)&(a.rf>0)&(a.roi>=.003),
    'bounce_OI_down_spot_nonpositive':px&(a.roi<=-.003)&(a.rs<=0),
    'bounce_perp_buy_spot_nonpositive':px&(a.rf>0)&(a.rs<=0),
    'no_bounce_perp_sell_OI_up':(~px)&(a.rf<0)&(a.roi>=.003),
    'OI_down_event_then_bounce_dual_buy':(a.event_oi<=-.003)&px&(a.rs>0)&(a.rf>0),
    }
def stat(a):
    out={'n':len(a),'months':int(a.month.nunique())}
    for h in (3,6,24):
        x=a['net'+str(h)]
        if len(x):
            # monthly block bootstrap, 2000 resamples, same rows per month; descriptive intervals
            z=a.assign(value=x).groupby('month').value.agg(['sum','count']).values
            rg=np.random.default_rng(767)
            idx=rg.integers(len(z),size=(2000,len(z)))
            sim=z[idx].sum(axis=1); ci=np.percentile(sim[:,0]/sim[:,1],[2.5,97.5]) if len(z)>=6 else [np.nan,np.nan]
            out[str(h)]={'mean_net':float(x.mean()),'median_net':float(x.median()),'win':float((x>0).mean()),'mean_gross':float(a['gross'+str(h)].mean()),'monthly_bootstrap_95': [float(c) if np.isfinite(c) else None for c in ci]}
    return out
results={}
for sp in ('dev','hold'):
    results[sp]={}
    for cohort in ('all','morning'):
        raw=events[(events.split==sp)&((events.morning) if cohort=='morning' else True)]
        a=cooldown(raw); results[sp][cohort]={'raw':len(raw),'dedup':len(a),'groups':{k:stat(a[m]) for k,m in groups(a).items()}}
        if cohort=='all':a.to_csv(P/(sp+'_events.csv'))
result={'artifact_id':15171645691,'price_rows':len(p),'flow_rows':len(d),'flow_start':d.interval_open_utc.iloc[0],'flow_end':d.interval_close_utc.iloc[-1],'coverage_nonnull':{col:int(d[col].notna().sum()) for col in cols},'aligned_price_drop_n':int((aligned&drop).sum()),'aligned_price_drop_valid_n':len(events),'first_event':str(events.bjt.iloc[0]),'last_event':str(events.bjt.iloc[-1]),'results':results,'method':'30m fixed windows return <= -1%; event OI at start/end, CVD divided by volume, then 45m reaction +15m assumed publication/execution lag. Entry open 90m after event start. 24h cooldown once per split/cohort, before grouping. All return horizons complete. 0.45% each side. Bootstraps by calendar month, not adjusted for multiple comparisons. Historical event clocks only, not strict point-in-time. No liquidation coverage in main joined test. No optimization.'}
with open(P/'results.json','w') as f:json.dump(result,f,indent=2)
print('coverage', {k:v for k,v in result.items() if k!='results'})
for sp,r in results.items():
 for co,rr in r.items():
    print(sp,co,'raw',rr['raw'],'dedup',rr['dedup'])
    for k,vv in rr['groups'].items():
      print(k,vv['n'],*[round(vv[str(h)]['mean_net']*100,3) if str(h) in vv else None for h in (3,6,24)])

import json,glob,csv,datetime
from decimal import Decimal as D
def read(k):return sum([json.load(open(f)) for f in sorted(glob.glob('raw/'+k+'*.json'))],[])
s,p,m,o,i,r=map(read,['spot','perp','mark','oi','inv1','invmark'])
a=1797436800000
def ts(t):return datetime.datetime.fromtimestamp(t/1000,datetime.timezone(datetime.timedelta(hours=8))).isoformat()
for v in s,p,m,r,o,i:
 step=1 if v is s or v is p or v is m else 5
 assert [x[0] if type(x)==list else x['timestamp'] for x in v]==list(range(a,a+115200000+int(type(v[0])==dict),60000*step))
for v in s,p:
 assert all(0<=D(x[9])<=D(x[5]) and D(x[3])<=min(D(x[1]),D(x[4]))<=max(D(x[1]),D(x[4]))<=D(x[2]) for x in v)
def out(k,h):
 w=csv.writer(open(k+'.csv','w',newline=''));w.writerow(h.split());return w
w=out('minutes','BJT spot_close return_pct spot_delta_BTC spot_CVD_BTC perp_close perp_delta_BTC perp_CVD_BTC mark_close')
c=[0];d=[0]
for x,y,z in zip(s,p,m):
 for v,l in [(x,c),(y,d)]:l.append(l[-1]+2*D(v[9])-D(v[5]))
 w.writerow([ts(x[0]),x[4],round((D(x[4])/D(x[1])-1)*100,7),c[-1]-c[-2],c[-1],y[4],d[-1]-d[-2],d[-1],z[4]])
def oi(j):return D(o[j]['sumOpenInterest'])
def inv(j):return D(i[j]['sumOpenInterest'])
w=out('positions','BJT linear_BTC linear_USDT linear_mark_open inverse_contracts inverse_USD inverse_value_BTC inverse_mark_open')
for j,x in enumerate(o):w.writerow([ts(x['timestamp']),oi(j),x['sumOpenInterestValue'],m[j*5][1] if j<384 else '',inv(j),inv(j)*100,i[j]['sumOpenInterestValue'],r[j][1] if j<384 else ''])
w=out('windows','type start_BJT end_BJT open close return_pct spot_delta_BTC perp_delta_BTC linear_change_BTC inverse_change_USD')
def calc(k,l,h):
 x=D(s[l][1]);y=D(s[h-1][4]);row=[k,ts(a+l*60000),ts(a+h*60000),x,y,round((y/x-1)*100,5),c[h]-c[l],d[h]-d[l],oi(h//5)-oi(l//5),(inv(h//5)-inv(l//5))*100];w.writerow(row)
 if k!='grid':print(*row)
for n in [45,180,1440]:
 for h in range(n,1921,n):calc('grid',h-n,h)
 calc('trailing',1920-n,1920)
peak=max(range(1,1921),key=lambda j:D(s[j-1][4]))
low=min(range(peak,1921),key=lambda j:D(s[j-1][4]))
print(peak,low,s[peak-1][4],s[low-1][4])
q=round(peak/5)*5;t=round(low/5)*5
calc('rise',0,q);calc('fall',q,t);calc('after',t,1920)
bit=sum([json.load(open(f))['data']['ohlc'] for f in sorted(glob.glob('raw/bit*'))],[])
assert [int(x['timestamp'])*1000 for x in bit]==[x[0] for x in s]==[x[0] for x in read('im')]
events=[]
for key,rows in sorted((k,v) for f in glob.glob("raw/okx_*.json") for k,v in json.load(open(f)).items()):
 h=int(key[:2])
 events.extend(x for x in rows if a+h*3600000<=int(x['ts'])<a+(h+1)*3600000)
events.sort(key=lambda x:int(x['ts']))
print(len(events),ts(int(events[0]['ts'])),ts(int(events[-1]['ts'])),len(set(map(str,events))))
w=out('liquidations','BJT ts posSide side sz_contracts BTC bkPx')
for x in events:w.writerow([ts(int(x['ts'])),x['ts'],x['posSide'],x['side'],x['sz'],D(x['sz'])/100,x['bkPx']])
w=out('supplement','type start_BJT end_BJT Bitstamp_return_pct linear_USDT_change long_BTC short_BTC OKX_coverage')
for x in list(csv.DictReader(open('windows.csv'))):
 l,h=[int(datetime.datetime.fromisoformat(x[k]).timestamp()*1000) for k in ['start_BJT','end_BJT']]
 j=(l-a)//60000;k=(h-a)//60000
 totals=[sum((D(e['sz'])/100 for e in events if l<=int(e['ts'])<h and e['posSide']==side),D(0)) for side in ['long','short']]
 status='partial' if l<int(events[0]['ts']) else 'sample'
 if h<=int(events[0]['ts']):totals=['',''];status='missing'
 w.writerow([x['type'],ts(l),ts(h),round((D(bit[k-1]['close'])/D(bit[j]['open'])-1)*100,5),D(o[k//5]['sumOpenInterestValue'])-D(o[j//5]['sumOpenInterestValue']),*totals,status])

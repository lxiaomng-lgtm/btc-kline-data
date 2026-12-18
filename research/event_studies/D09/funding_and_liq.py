from compute import *
w=out('funding','BJT symbol fundingTime fundingRate markPrice')
for key in ('fund','invfund'):
 for x in read(key):w.writerow([ts(x['fundingTime']),x['symbol'],x['fundingTime'],x['fundingRate'],x['markPrice']])
w=out('liq_1m','BJT long_BTC short_BTC records')
for row in s:
 l=row[0]
 es=[x for x in events if l<=int(x['ts'])<l+60000]
 totals=[sum((D(e['sz'])/100 for e in es if e['posSide']==side),D(0)) for side in ['long','short']]
 w.writerow([ts(l)]+(totals+[len(es)] if es else ['','','']))

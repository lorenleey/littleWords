"""Verify registrations AND actual work executed on three worker containers."""
import json
import socket
import time
from urllib.request import urlopen
from common import ROOT, atomic_json, init_dirs, utcnow
from spark_session import session


def work(index, iterator):
    import socket, time
    values=list(iterator); time.sleep(0.7)
    yield (index,socket.gethostname(),len(values),sum(x*x for x in values))


def main():
    init_dirs()
    for attempt in range(30):
        with urlopen('http://master:8080/json/',timeout=5) as r:
            master=json.load(r)
        alive=[w for w in master.get('workers',[]) if w.get('state')=='ALIVE']
        if len(alive)>=3: break
        print(f'Waiting for workers: {len(alive)}/3'); time.sleep(2)
    else: raise SystemExit('Only '+str(len(alive))+' workers registered.')
    spark=session('cluster-check')
    try:
        rows=[]; attempts=[]
        for attempt in range(3):
            rows = spark.sparkContext.parallelize(range(120),12).mapPartitionsWithIndex(work).collect()
            hosts=sorted({r[1] for r in rows})
            attempts.append({"attempt":attempt+1,"partitions":[{"partition_id":r[0],"executor_host":r[1],"rows":r[2],"checksum":r[3]} for r in sorted(rows)],"hosts":hosts})
            if len(hosts)>=3: break
        result={'checked_at':utcnow(),'registered_workers':[w.get('host') for w in alive],'executor_hosts':hosts,'partitions_executed':len(rows),'application_id':spark.sparkContext.applicationId,'attempts':attempts,'pass':len(hosts)>=3 and len(rows)==12 and sum(r[2] for r in rows)==120}
        atomic_json(ROOT/'reports'/'cluster.json',result); print(json.dumps(result,indent=2))
        if not result['pass']: raise SystemExit('Three workers registered but not all executed work. Review master UI.')
    finally: spark.stop()

if __name__=='__main__': main()

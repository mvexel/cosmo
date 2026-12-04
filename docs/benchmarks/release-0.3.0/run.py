#!/usr/bin/env python3
"""Run from the repository root; requires the isolated PostGIS cluster in README."""
import argparse, json, pathlib, subprocess, time, hashlib
p=argparse.ArgumentParser()
p.add_argument('--input',default='saltlakecity.osm.pbf')
p.add_argument('--work',default='/tmp/cosmo-benchmark')
p.add_argument('--repeats',type=int,default=3)
p.add_argument('--cases',nargs='+',default=['trees','roads','buildings'])
a=p.parse_args()
root=pathlib.Path(__file__).resolve().parent
work=pathlib.Path(a.work); work.mkdir(parents=True,exist_ok=True)
cosmo='target/release-check/release/cosmo'
conn=['-h','/tmp/cosmo-bench-pg/socket','-p','55439','-d','postgres']
cases={'trees':('n/natural=tree','point','node_id'),'roads':('w/highway','linestring','way_id'),'buildings':('w/building','polygon','way_id')}
results=[]
def run(cmd, log, output=None):
    t=time.perf_counter()
    with open(log,'ab') as err:
        if output:
            with open(output,'wb') as out: subprocess.run(cmd,stdout=out,stderr=err,check=True)
        else: subprocess.run(cmd,stdout=err,stderr=err,check=True)
    return time.perf_counter()-t
for case in a.cases:
    filt,geom,idcol=cases[case]
    for repeat in range(a.repeats+1):
        # Rotate tool order; repeat zero warms each workflow before measurement.
        order=['cosmo','osmium','osm2pgsql']
        order=order[repeat%3:]+order[:repeat%3]
        for tool in order:
            output=work/f'{case}-{tool}.geojsonl'; log=work/f'{case}-{tool}-{repeat}.log'
            stages={}
            if tool=='cosmo':
                stages['convert']=run([cosmo,'convert','--input',a.input,'--filters',str(root/f'{case}.yaml'),'--format','geojsonl','--output',str(output)],log)
            elif tool=='osmium':
                filtered=work/f'{case}.osm.pbf'
                stages['filter']=run(['osmium','tags-filter',a.input,filt,'-o',str(filtered),'-O'],log)
                stages['export']=run(['osmium','export',str(filtered),'-c',str(root/f'{case}.json'),'--geometry-types',geom,'-n','-f','geojsonseq','-x','print_record_separator=false','-o',str(output),'-O'],log)
            else:
                stages['import']=run(['osm2pgsql','-H','/tmp/cosmo-bench-pg/socket','-P','55439','-d','postgres','--create','--output','flex','--style',str(root/f'{case}.lua'),a.input],log)
                sql=f"SELECT json_build_object('type','Feature','geometry',ST_AsGeoJSON(geom,7)::json,'properties',json_build_object('osm_id',{idcol},'name',name)) FROM bench_{case}"
                stages['export']=run(['psql',*conn,'-X','-A','-t','-c',sql],log,output)
            row={'case':case,'tool':tool,'repeat':repeat,'warmup':repeat==0,'seconds':sum(stages.values()),'stages':stages,'bytes':output.stat().st_size}
            results.append(row)
            print(json.dumps(row),flush=True)
            (work/'timings.json').write_text(json.dumps(results,indent=2)+'\n')
    # Validate selected OSM identities, geometry families, and aggregate bbox.
    checks={}
    for tool in ['cosmo','osmium','osm2pgsql']:
        ids=[]; kinds={}; bounds=[float('inf'),float('inf'),-float('inf'),-float('inf')]
        def coords(value):
            if isinstance(value[0],(int,float)):
                bounds[0]=min(bounds[0],value[0]); bounds[1]=min(bounds[1],value[1]); bounds[2]=max(bounds[2],value[0]); bounds[3]=max(bounds[3],value[1])
            else:
                for v in value: coords(v)
        with open(work/f'{case}-{tool}.geojsonl') as stream:
            for line in stream:
                feature=json.loads(line); ids.append(feature['properties']['osm_id']); g=feature['geometry']; kinds[g['type']]=kinds.get(g['type'],0)+1; coords(g['coordinates'])
        checks[tool]={'count':len(ids),'unique_ids':len(set(ids)),'id_hash':hashlib.sha256(json.dumps(sorted(ids)).encode()).hexdigest(),'geometry_types':kinds,'bbox':bounds}
    (work/f'{case}-validation.json').write_text(json.dumps(checks,indent=2)+'\n')
    print('VALIDATION',case,json.dumps(checks),flush=True)
    assert len({v['id_hash'] for v in checks.values()}) == 1, 'Selected OSM IDs differ'
    assert all(v['count'] == v['unique_ids'] for v in checks.values()), 'Duplicate output IDs'
    assert len({tuple(round(x, 7) for x in v['bbox']) for v in checks.values()}) == 1, 'Output bounds differ'

# Copyright IBM Corp.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
# http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import re,sys
L=open(sys.argv[1]).read().splitlines()
ts=lambda l:(lambda m:int(m[1])*3600+int(m[2])*60+int(m[3]))(re.match(r'(\d\d):(\d\d):(\d\d)',l))
marks=[('train',"Training PQ using"),('refined',"PQ refinement complete"),('upper',"Upper layers merged"),('region',"Region ordinals assigned"),('wide',"Trained a "),('wstart',"Writing compacted graph"),('l0',"Compacting level 0"),('end',"Compaction complete")]
runs=[];cur=None;
for l in L:
    m=re.match(r'\s+K=(\d+) shard=(\d+) merge ([\d.]+)s',l)
    if m:
        if cur: cur.update(K=int(m[1]),shard=int(m[2]),tot=float(m[3])); runs.append(cur)
        cur=None;continue
    if not re.match(r'\d\d:\d\d:\d\d',l):continue
    for k,s in marks:
        if s in l:
            if k=='train': cur={}
            if cur is not None:
                cur[k]=ts(l)
                if k=='upper': cur['upperms']=int(re.search(r'in (\d+) ms',l)[1])
                if k=='refined': cur['refms']=int(re.search(r'in (\d+)ms',l)[1])
                if k=='wide': cur['widems']=int(re.search(r'in (\d+)ms',l)[1])
agg={}
for r in runs:
    a=agg.setdefault(r['K'],dict(n=0,tot=0,sidecarPQ=0,upper=0,hubregion=0,widePQ=0,store=0,L0=0))
    a['n']+=1;a['tot']+=r['tot'];a['sidecarPQ']+=r['refms']/1e3;a['upper']+=r['upperms']/1e3;a['widePQ']+=r['widems']/1e3
    a['hubregion']+=r['region']-r['upper'];a['store']+=r['l0']-r['wstart'];a['L0']+=r['end']-r['l0']
print("K  merges total  sidecarPQ upper hub+region widePQ store L0")
for K,a in sorted(agg.items()):print(K,a['n'],round(a['tot'],1),round(a['sidecarPQ'],1),round(a['upper'],1),a['hubregion'],round(a['widePQ'],1),a['store'],a['L0'])

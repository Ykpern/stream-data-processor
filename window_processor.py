"""Incremental event-time windows with durable checkpoint and deterministic recovery."""
import hashlib
import json
import math
import os
import tempfile
from pathlib import Path


def canonical(data):
    return json.dumps(data,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode('utf-8')


class WindowProcessor:
    def __init__(self,width,lateness,max_ids=100000):
        if type(width) is not int or width<=0 or type(lateness) is not int or lateness<0:
            raise ValueError('Positive integer window and nonnegative lateness required')
        if type(max_ids) is not int or not 1<=max_ids<=1000000:
            raise ValueError('Invalid deduplication bound')
        self.width=width; self.lateness=lateness; self.max_ids=max_ids
        self.peak=None; self.seen=set(); self.pending={}; self.closed=[]
        self.accepted=0; self.duplicates=0; self.late=0; self.finished=False

    @property
    def watermark(self):
        return None if self.peak is None else self.peak-self.lateness

    @staticmethod
    def row(key, pair):
        service,start=key; count,total=pair
        return {'service':service,'start':start,'count':count,'sum':total,'mean':total/count}

    def _close(self,final=False):
        mark=self.watermark
        keys=sorted(k for k in self.pending if final or (mark is not None and k[1]+self.width<=mark))
        rows=[self.row(key,self.pending.pop(key)) for key in keys]
        self.closed.extend(rows)
        return rows

    def accept(self,event):
        if self.finished: raise ValueError('Stream already finalized')
        ident,stamp,service,value=(event[k] for k in ('id','timestamp','service','value'))
        if not isinstance(ident,str) or not ident or not isinstance(service,str) or not service or type(stamp) is not int:
            raise ValueError('Invalid event identity, service or timestamp')
        if type(value) not in (int,float) or not math.isfinite(value):
            raise ValueError('Finite numeric value required')
        if ident in self.seen:
            self.duplicates+=1; return {'status':'duplicate','closed':[]}
        if len(self.seen)>=self.max_ids:
            raise ValueError('Deduplication limit reached; start a new bounded stream')
        if self.watermark is not None and stamp<self.watermark:
            self.seen.add(ident); self.late+=1; return {'status':'late','closed':[]}
        key=(service,stamp//self.width*self.width)
        count,total=self.pending.get(key,(0,0))
        combined=total+value
        if not math.isfinite(combined): raise ValueError('Window sum overflow')
        self.seen.add(ident); self.accepted+=1
        self.peak=stamp if self.peak is None else max(stamp,self.peak)
        self.pending[key]=(count+1,combined)
        return {'status':'accepted','closed':self._close()}

    def finish(self):
        if self.finished: return []
        self.finished=True
        return self._close(final=True)

    def summary(self):
        return {'accepted':self.accepted,'duplicates':self.duplicates,'late':self.late,'watermark':self.watermark,
                'closed_windows':list(self.closed),'pending_windows':[self.row(k,v) for k,v in sorted(self.pending.items())],
                'finished':self.finished}

    def checkpoint(self):
        state={'version':1,'width':self.width,'lateness':self.lateness,'max_ids':self.max_ids,
               'peak':self.peak,'seen':sorted(self.seen),'pending':[self.row(k,v) for k,v in sorted(self.pending.items())],
               'closed':self.closed,'accepted':self.accepted,'duplicates':self.duplicates,'late':self.late,'finished':self.finished}
        return {'state':state,'sha256':hashlib.sha256(canonical(state)).hexdigest()}

    @classmethod
    def restore(cls,checkpoint):
        state=checkpoint['state']
        if state['version']!=1 or hashlib.sha256(canonical(state)).hexdigest()!=checkpoint['sha256']:
            raise ValueError('Invalid checkpoint checksum or version')
        obj=cls(state['width'],state['lateness'],state['max_ids'])
        try:
            ids=state['seen']; obj.seen=set(ids)
            obj.peak=state['peak']; obj.finished=state['finished']
            obj.accepted=state['accepted']; obj.duplicates=state['duplicates']; obj.late=state['late']
            if (not isinstance(ids,list) or len(ids)!=len(obj.seen) or len(ids)>obj.max_ids or
                    any(not isinstance(i,str) or not i for i in ids) or (obj.peak is not None and type(obj.peak) is not int) or
                    type(obj.finished) is not bool or any(type(v) is not int or v<0 for v in (obj.accepted,obj.duplicates,obj.late)) or
                    obj.accepted+obj.late!=len(ids) or (obj.peak is None)!=(obj.accepted==0)):
                raise ValueError('Invalid checkpoint metadata')
            keys=set(); count=0
            for group,rows in (('pending',state['pending']),('closed',state['closed'])):
                if not isinstance(rows,list): raise ValueError('Invalid checkpoint windows')
                for row in rows:
                    service,start,n,total=(row[k] for k in ('service','start','count','sum'))
                    key=(service,start)
                    if (not isinstance(service,str) or not service or type(start) is not int or start%obj.width or
                        type(n) is not int or n<=0 or type(total) not in (int,float) or not math.isfinite(total) or key in keys or
                        row['mean']!=total/n or obj.watermark is None or start>obj.peak):
                        raise ValueError('Invalid checkpoint window')
                    if group=='pending':
                        if obj.finished or start+obj.width<=obj.watermark: raise ValueError('Closed window in pending state')
                        obj.pending[key]=(n,total)
                    else:
                        if not obj.finished and start+obj.width>obj.watermark: raise ValueError('Prematurely closed window')
                        obj.closed.append(obj.row(key,(n,total)))
                    keys.add(key); count+=n
            if count!=obj.accepted: raise ValueError('Checkpoint count mismatch')
        except (KeyError,TypeError,OverflowError) as exc:
            raise ValueError('Malformed checkpoint') from exc
        return obj

    def save(self,path):
        path=Path(path); temp=None
        try:
            with tempfile.NamedTemporaryFile(dir=path.parent,prefix='.checkpoint-',delete=False) as out:
                temp=Path(out.name); out.write(canonical(self.checkpoint())); out.flush(); os.fsync(out.fileno())
            os.replace(temp,path)
        finally:
            if temp is not None: temp.unlink(missing_ok=True)

    @classmethod
    def load(cls,path):
        return cls.restore(json.loads(Path(path).read_text(encoding='utf-8')))


def replay(data):
    processor=WindowProcessor(data['window'],data.get('allowed_lateness',0))
    split=data.get('checkpoint_after',len(data['events']))
    if type(split) is not int or not 0<=split<=len(data['events']): raise ValueError('Invalid checkpoint position')
    for event in data['events'][:split]: processor.accept(event)
    # Serialize the state at the boundary, then instantiate a fresh processor.
    processor=WindowProcessor.restore(json.loads(canonical(processor.checkpoint())))
    for event in data['events'][split:]: processor.accept(event)
    if data.get('finalize',False): processor.finish()
    return processor.summary()

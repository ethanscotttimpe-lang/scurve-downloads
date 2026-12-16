"""S-CURVE 0.13.6 ranked and private matches. Single process, in-memory rooms."""
import asyncio, json, math, os, secrets, time
from http import HTTPStatus
from collections import Counter
from websockets.asyncio.server import serve, broadcast
from websockets.exceptions import ConnectionClosed

rooms = {}
times = dict(arena=90, depot=80, frost=100, harbor=140)
STATE_FIELDS=frozenset('t ts p v y pi c a ad sp sl rl sw hl u hi sd g gy r al hp sh bl tl menu style99 src'.split())
PICK, COUNT, BREAK = 20, 1.3, 3
def emit(recipients, **data):
    broadcast(recipients, json.dumps(data, separators=(',',':'),allow_nan=False))

def number(x):
    return type(x) in (float,int) and -1e8 < x < 1e8

def vector(x):
    return isinstance(x,list) and len(x)==3 and all(map(number,x))

# Bound relay traffic before forwarding to another client. The server owns
# round transitions and scoring. This is not a server-side physics simulation.
def allowed_event(m):
    t=m.get('t')
    if not isinstance(t,str):return False
    if t=='s':
        if not all(number(m.get(k)) for k in ('hp','sh','a','c','y','pi','ts')):return False
        if not (0<=m['hp']<=100 and 0<=m['sh']<=200):return False
        if not vector(m.get('p')) or not vector(m.get('v')):return False
        if any(abs(v)>10000 for v in m['p']+m['v']):return False
        return all(number(v) for k,v in m.items() if k not in ('t','v','p','hi','u')) and all(
            number(m.get(k,0)) or (isinstance(m.get(k),str) and len(m[k])<=32) for k in ('hi','u'))
    if t=='th':
        return (m.get('k') in ('frags','flashes') and vector(m.get('p')) and vector(m.get('v'))
                and number(m.get('f',0)) and 0<=m.get('f',0)<=10)
    if t=='shot':
        if not vector(m.get('o')) or not vector(m.get('d')):return False
        if not isinstance(m.get('w'),str) or not m['w'].isalnum() or len(m['w'])>40:return False
        if not all(isinstance(m.get(k),list) and len(m[k])<=32 for k in ('p','h')):return False
        for pt in m['p']:
            if not isinstance(pt,list) or len(pt)!=8 or not all(number(n) for n in pt[:7]):return False
            if not isinstance(pt[7],str) or len(pt[7])>48:return False
        seen=set()
        for hit in m['h']:
            if not isinstance(hit,dict) or not vector(hit.get('pt')) or not vector(hit.get('dir')):return False
            if not isinstance(hit.get('part'),str) or not isinstance(hit.get('d'),list) or len(hit['d'])>32:return False
            dest=hit.get('to')
            if type(dest)!=int or dest in seen:return False
            seen.add(dest)
            for d in hit['d']:
                if not isinstance(d,list) or len(d)!=2 or not isinstance(d[0],str) or not number(d[1]) or not 0<=d[1]<=500:return False
        return True
    return t in ('loaded','ping','pick','died','quit','bye','rl','swap','start')

def queue_updates():
    totals=Counter(e['pool'] for e in waiting.values())
    grouped=Counter((e['pool'],e['party']) for e in waiting.values())
    for ws,e in tuple(waiting.items()):
        info=(totals[e['pool']],grouped[e['pool'],e['party']])
        if info!=e.get('last_info') and e['extended']:
            e['last_info']=info
            emit([ws],t='queued',total=info[0],party=len(e['party']),present=info[1])


class Room:
    def __init__(self, code):
        self.code, self.members, self.state = code, {}, 'idle'
        self.seq = 0
        self.deadline = math.inf

    def phase(self, state, duration=math.inf):
        self.state, self.deadline = state, time.monotonic()+duration

    def all(self, **data):
        emit(self.members, **data)

    def next_round(self):
        self.seq += 1
        self.n += 1
        self.ready = set()
        self.hp = [100,100]
        self.phase('pick', PICK)
        self.all(t='round', n=self.n, seq=self.seq, pt=int(PICK*1000))

    def go(self):
        self.phase('count', COUNT)
        self.all(t='go', n=self.n)

    def end(self, winner, why):
        self.phase('break', BREAK)
        if winner is not None:
            self.score[winner] += 1
        for i,p in enumerate(self.members):
            # Game expects scores from the opposite player's perspective.
            emit([p],t='rend',w='draw' if winner is None else ('foe' if i==winner else 'you'),
                 r=why,s=self.reverse(i),m=max(self.score)>=5)

    def reverse(self,i):
        return dict(you=self.score[1-i],foe=self.score[i])

    def tick(self):
        now=time.monotonic()
        if now>=self.deadline:
            if self.state=='loading':
                self.phase('idle')
                self.all(t='quit')
            elif self.state=='pick': self.go()
            elif self.state=='count':
                self.phase('live',times[self.map])
                self.started=now
                self.sync=now
            elif self.state=='live':
                self.end(None if self.hp[0]==self.hp[1] else self.hp.index(max(self.hp)),'timeout')
            elif self.state=='break':
                if max(self.score)<5: self.next_round()
                else:
                    self.phase('idle')
                    for i,p in enumerate(self.members): emit([p],t='mend',s=self.reverse(i))
        if self.state=='live' and now>=self.sync:
            self.all(t='clock',rt=now-self.started)
            self.sync=now+.5

    def handle(self,p,m):
        t=m.get('t')
        if t=='ping':
            if number(m.get('ts')): emit([p],t='pong',ts=m['ts'])
            return
        if len(self.members)!=2:return
        i=list(self.members).index(p)
        other=[list(self.members)[1-i]]
        if t=='start' and i==0 and self.state=='idle':
            self.map=m.get('map') if str(m.get('map')) in times else 'arena'
            self.score,self.n,self.loaded=[0,0],0,set()
            self.phase('loading',45)
            self.all(t='setup',map=self.map)
        elif t=='quit' and self.state!='idle':
            self.phase('idle')
            emit(other,t='quit')
        elif t=='loaded' and self.state=='loading':
            self.loaded.add(i)
            if len(self.loaded)==2:self.next_round()
        elif m.get('seq')!=self.seq:return
        elif t=='pick' and self.state=='pick' and i not in self.ready:
            if not all(isinstance(m.get(k),str) and len(m[k])<=48 for k in ('p','s')):return
            emit(other,t='pick',p=m['p'],s=m['s'],n=self.n,r=bool(m.get('r')))
            if m.get('r'):self.ready.add(i)
            if len(self.ready)==2:self.go()
        elif t=='s' and self.state in ('pick','count','live','break'):
            if not (m.get('r')==self.n and vector(m.get('p')) and vector(m.get('v')) and
                    all(number(m.get(k)) for k in ('ts','hp','sh','y','pi','a','c'))):return
            if self.state=='live':self.hp[i]=min(100,max(0,m['hp']))
            m.pop('rt',None)
            if other[0].transport.get_write_buffer_size()<65536:emit(other,**m)
        elif self.state=='live':
            if t=='died':
                emit(other,t='died',by=str(m.get('by'))[:10],part=str(m.get('part'))[:16])
                self.end(1-i,'kill')
            elif t in ('rl','th','shot'):emit(other,**m)

class Squad(Room):
    def __init__(self,code,size):
        super().__init__(code)
        self.size=size
        self.team={}
        self.ids={}
        self.serial=0
        self.swaps={}

        self.reservations={}
        self.party_keys={}

    def assign(self,ws,m):
        now=time.monotonic()
        self.reservations={k:r for k,r in self.reservations.items() if r[1]>0 and r[2]>now}
        ticket=m.get('party')
        count=m.get('seats',1)
        if type(count)!=int or not 1<=count<=self.size:return None
        if ticket is not None and (not isinstance(ticket,str) or len(ticket)!=36):return None
        if ticket and ticket in self.reservations:
            info=self.reservations[ticket]
            info[1]-=1
            self.party_keys[ws]=ticket
            return info[0]
        if ticket and (count==1 or ticket in self.party_keys.values()):return None
        if count>1 and not ticket:return None
        free=[self.size-list(self.team.values()).count(i)-sum(r[1] for r in self.reservations.values() if r[0]==i) for i in (0,1)]
        if max(free)<count:return None
        side=free.index(max(free))
        if count>1:
            self.reservations[ticket]=[side,count-1,now+90]
            self.party_keys[ws]=ticket
        return side

    def enter(self,p,side):
        self.serial+=1
        self.ids[p]=self.serial
        self.team[p]=side
        emit([p],t='room',code=self.code,seat=list(self.members).index(p))
        self.lobby()

    def lobby(self):
        roster=[dict(id=self.ids[p],name=name,team=self.team[p],swap=self.swaps.get(p)) for p,name in self.members.items()]
        for i,p in enumerate(self.members):
            emit([p],t='lobby',players=roster,me=self.ids[p],seat=i,size=self.size)

    def exit(self,p):
        ticket=self.party_keys.pop(p,None)
        if ticket:self.reservations.pop(ticket,None)
        self.ids.pop(p,None)
        self.team.pop(p,None)
        self.swaps.clear()
        if self.state!='idle':self.all(t='quit')
        self.phase('idle')
        self.lobby()

    def next_round(self):
        self.down={}
        self.casts={}
        self.pos={}
        self.alive=set(self.members)
        self.hp=dict.fromkeys(self.members,100)
        self.seq+=1
        self.n+=1
        self.ready=set()
        self.phase('pick',PICK)
        self.all(t='round',n=self.n,seq=self.seq,pt=int(PICK*1000))

    def end(self,winner,why):
        self.phase('break',BREAK)
        if winner is not None:self.score[winner]+=1
        for p,i in self.team.items():
            emit([p],t='rend',w='draw' if winner is None else ('foe' if i==winner else 'you'),
                 r=why,s=self.reverse(i),m=max(self.score)>=5)

    def reachable(self,p,q):
        return (p in self.alive and q in self.down and self.team[p]==self.team[q]
                and p in self.pos and q in self.pos and math.dist(self.pos[p],self.pos[q])<=2.75)

    def tick(self):
        now=time.monotonic()
        if self.state=='live':
            for q,deadline in list(self.down.items()):
                if now>=deadline:
                    del self.down[q]
                    self.all(t='out',id=self.ids[q])
            for p,(q,start,last) in list(self.casts.items()):
                if now-last>.45 or not self.reachable(p,q):del self.casts[p]
                elif now-start>=3.5:
                    del self.casts[p],self.down[q]
                    self.alive.add(q)
                    self.hp[q]=45
                    self.all(t='up',id=self.ids[q],by=self.ids[p])
            if now>=self.deadline:
                hp=[sum(self.hp[p] for p in self.alive if self.team[p]==i) for i in (0,1)]
                return self.end(None if hp[0]==hp[1] else hp.index(max(hp)),'timeout')
        if self.state=='break' and now>=self.deadline and max(self.score)>=5:
            self.phase('idle')
            for p,i in self.team.items():emit([p],t='mend',s=self.reverse(i))
            self.lobby()
            return
        super().tick()

    def handle(self,p,m):
        t=m.get('t')
        if t=='ping':
            if number(m.get('ts')):emit([p],t='pong',ts=m['ts'])
            return
        if self.state=='idle':
            if t=='swap':
                if p in self.party_keys or any(r[1] and r[2]>time.monotonic() for r in self.reservations.values()):return
                q=next((q for q in self.members if self.ids[q]==m.get('id')),None)
                if q in self.party_keys:return
                if q and self.team[q]!=self.team[p]:
                    if self.swaps.get(q)==self.ids[p]:
                        self.team[p],self.team[q]=self.team[q],self.team[p]
                        self.swaps.clear()
                    else:self.swaps[p]=self.ids[q]
                elif not q and list(self.team.values()).count(1-self.team[p])<self.size:
                    self.team[p]=1-self.team[p]
                    self.swaps.clear()
                self.lobby()
            if t=='start' and next(iter(self.members))==p and len(self.members)==2*self.size:
                self.map=m['map'] if str(m.get('map')) in times else 'arena'
                self.score,self.n,self.loaded=[0,0],0,set()
                self.swaps.clear()
                self.phase('loading',45)
                self.all(t='setup',map=self.map)
            return
        if t=='quit':
            self.phase('idle')
            self.all(t='quit')
            self.lobby()
            return
        if self.state=='loading':
            if t=='loaded':self.loaded.add(p)
            if len(self.loaded)==2*self.size:self.next_round()
            return
        if type(m.get('seq'))!=int or m['seq']!=self.seq:return
        others=[q for q in self.members if q!=p]
        sender=self.ids[p]
        m['src']=sender
        if self.state=='pick' and t=='pick' and p not in self.ready:
            if not all(isinstance(m.get(k),str) and len(m[k])<=48 for k in ('p','s')):return
            if m.get('r'):self.ready.add(p)
            emit(others,t='pick',p=m['p'],s=m['s'],n=self.n,r=bool(m.get('r')),src=sender)
            self.all(t='readyCount',count=len(self.ready))
            if len(self.ready)==len(self.members):self.go()
        elif t=='s' and self.state!='break':
            if not (m.get('r')==self.n and vector(m.get('p')) and vector(m.get('v')) and
                    all(number(m.get(k)) for k in ('ts','hp','sh','y','pi','a','c'))):return
            help_id=m.get('help')
            m={k:v for k,v in m.items() if k in STATE_FIELDS}
            if p in self.alive:
                self.pos[p]=m['p']
                if self.state=='live':
                    self.hp[p]=min(100,max(0,m['hp']))
                    q=next((x for x in self.down if self.ids[x]==help_id),None)
                    if q and self.reachable(p,q):
                        now=time.monotonic()
                        prev=self.casts.get(p)
                        self.casts[p]=(q,prev[1] if prev and prev[0]==q else now,now)
                    else:self.casts.pop(p,None)
            emit([q for q in others if q.transport.get_write_buffer_size()<65536],**m)
        elif self.state=='live' and p in self.alive:
            if t=='died':
                self.alive.remove(p)
                self.hp[p]=0
                side=self.team[p]
                standing=any(self.team[x]==side for x in self.alive)
                if standing:self.down[p]=time.monotonic()+25
                self.all(t='fall',id=sender,down=standing)
                if not standing:self.end(1-side,'kill')
            elif t=='shot':
                if not isinstance(m.get('h'),list) or not isinstance(m.get('p'),list):return
                m={k:v for k,v in m.items() if k in ('t','src','w','o','d','p','h')}
                for q in others:
                    hits=[h for h in m['h'] if isinstance(h,dict) and h.get('to')==self.ids[q] and self.team[q]!=self.team[p] and q in self.alive]
                    emit([q],**{**m,'h':hits})
            elif t in ('rl','th'):emit(others,**{k:v for k,v in m.items() if k in ('t','src','k','p','v','f','L')})

import urllib.error, urllib.request, uuid, itertools
waiting={}
occupied=set()
auth_slots=asyncio.Semaphore(8)
rankrooms=set()
tasks=set()
def spawn(coro):
    job=asyncio.create_task(coro)
    tasks.add(job)
    job.add_done_callback(tasks.discard)

def rpc(name,data,token=None):
    base=os.environ['SUPABASE_URL'].strip().strip(chr(34)+chr(39)).rstrip('/')
    if not base.startswith('https://') or not base.endswith('.supabase.co'):raise ValueError()
    key=os.environ['SUPABASE_PUBLISHABLE_KEY' if token else 'SUPABASE_SECRET_KEY']
    key=key.strip().strip(chr(34)+chr(39))
    if token and not key.startswith('sb_publishable_'):raise KeyError('SUPABASE_PUBLISHABLE_KEY')
    headers={'Content-Type':'application/json','apikey':key,'User-Agent':'SCurveServer/0.13.6'}
    if token:headers['Authorization']='Bearer '+token
    req=urllib.request.Request(base+'/rest/v1/rpc/'+name,json.dumps(data).encode(),headers)
    with urllib.request.urlopen(req,timeout=10) as res:return json.load(res)

async def save_rank(players,payload):
    for delay in (0,2,6,12):
        await asyncio.sleep(delay)
        try:
            if await asyncio.to_thread(rpc,'eco_finish',payload):
                emit(players,t='rated',mid=payload['mid_in'],ok=True)
                return
        except Exception:pass
    print('Rank save failed',payload['mid_in'],flush=True)
    emit(players,t='rated',mid=payload['mid_in'],ok=False)

class Ranked(Squad):
    def __init__(self,teams,mid,payers):
        super().__init__('RANKED',len(teams[0]))
        self.finished=False
        self.mid=mid
        self.reserved_at=time.monotonic()
        self.users={}
        for i,team in enumerate(teams):
            for ws in team:
                entry=waiting.pop(ws)
                self.users[ws]=entry['uid']
                self.members[ws]=entry['name']
                self.team[ws]=i
                self.ids[ws]=len(self.ids)+1
                entry['match']=self
        rankrooms.add(self)
        stake=entry['stake']
        for i,p in enumerate(self.members):
            emit([p],t='room',code=self.code,seat=i,mid=mid,cost=stake*list(payers.values()).count(p),
                 sponsoredBy=self.members[payers[p]] if payers[p]!=p else '',stake=stake)
        self.lobby()
        super().handle(next(iter(self.members)),dict(t='start',map='arena'))

    def complete(self,left=None):
        if self.finished:return
        self.finished=True
        rankrooms.discard(self)
        self.phase('done')
        if left is not None:self.score[1-self.team[left]]=5
        for p,i in self.team.items():emit([p],t='mend',s=self.reverse(i))
        spawn(save_rank(list(self.users),dict(mid_in=self.mid,players=list(self.users.values()),q=self.size,
            points=self.score[:],arena_in=self.map,leaver=self.users.get(left))))

    def tick(self):
        if self.finished:return
        if time.monotonic()-self.reserved_at>3000:
            self.finished=True
            rankrooms.discard(self)
            spawn(refund(self.mid))
            emit(list(self.users),t='error',note='Match timed out. Wager canceled.')
            return
        if self.state=='break' and max(self.score)>=5:
            if time.monotonic()>=self.deadline:self.complete()
            return
        if self.state=='loading' and time.monotonic()>=self.deadline:
            self.complete(next(p for p in self.members if p not in self.loaded))
            return
        super().tick()

    def handle(self,p,m):
        if self.finished:return
        if m.get('t') in ('quit','bye'):
            self.complete(None if max(self.score)>=5 else p)
        elif m.get('t') not in ('start','swap'):
            super().handle(p,m)

def authorize(e,m,q):
    stake=m.get('stake')
    sponsors=m.get('sponsor',[])
    cap=m.get('maxCost')
    if type(stake)!=int or stake not in (0,100,500,1000,5000,10000,50000):return False
    if not isinstance(sponsors,list) or len(sponsors)>=q or not all(isinstance(x,str) for x in sponsors):return False
    if sponsors and (not stake or len(set(sponsors))!=len(sponsors) or
                     any(x==e['name'] or x not in e['party'] for x in sponsors)):return False
    if type(cap)!=int or not (cap==stake*(1+len(sponsors)) or (not sponsors and cap==0)):return False
    e.update(pool=(q,stake),stake=stake,sponsors=sponsors,cap=cap)
    return True

def coverage(teams,entries):
    payers={p:p for p in entries}
    for team in teams:
        for p in team:
            for name in entries[p]['sponsors']:
                target=next((x for x in team if entries[x]['name']==name),None)
                if target is None or entries[target]['party']!=entries[p]['party'] or payers[target]!=target:
                    raise ValueError('Check sponsorships. Only one sponsor per seat is allowed.')
                if entries[target]['sponsors']:raise ValueError('Sponsors must cover their own seat.')
                payers[target]=p
    for p,e in entries.items():
        if e['stake']*list(payers.values()).count(p)>e['cap']:
            raise ValueError('Sponsorship missing. Confirm coverage before rejoining.')
    return payers

async def refund(mid):
    for delay in (0,2,6):
        await asyncio.sleep(delay)
        try:
            if await asyncio.to_thread(rpc,'eco_refund',dict(mid_in=mid)):return
        except Exception:pass
    print('Refund requires recovery',mid,flush=True)

async def recover():
    while True:
        try:await asyncio.to_thread(rpc,'eco_recover',{})
        except Exception:print('Economy recovery unavailable. Check database configuration.',flush=True)
        await asyncio.sleep(60)

async def reserve(teams,entries):
    mid=str(uuid.uuid4())
    note='Match canceled. A player left before the start.'
    players=list(entries)
    try:
        payers=coverage(teams,entries)
    except ValueError as exc:
        for p in players:waiting.pop(p,None)
        emit(players,t='error',note=str(exc))
        return
    e=entries[players[0]]
    payload=dict(mid_in=mid,players=[r['uid'] for r in entries.values()],
                 payers=[entries[payers[p]]['uid'] for p in players],stake=e['stake'])
    try:
        result=await asyncio.to_thread(rpc,'reserve136',payload)
        if not result['ok']:raise RuntimeError()
        if not stopping and all(waiting.get(p) is entries[p] and p.close_code is None for p in players):
            Ranked(teams,mid,payers)
            return
    except Exception as exc:
        note='Could not secure entries. Check wallet and account status.'
        if isinstance(exc,urllib.error.HTTPError):
            try:reason=json.loads(exc.read(4096)).get('message','')
            except Exception:reason=''
            if exc.code==404:note='Ranked wallet unavailable. Check Supabase 0.13.6 installation.'
            elif 'insufficient_funds' in reason:note='Insufficient funds. Confirm sponsorships or choose a lower stake.'
            elif 'already_playing' in reason:note='A player has an unsettled match. Try again shortly.'
        print('Reservation failed',mid,type(exc).__name__,flush=True)
    finally:
        for p in players:
            if waiting.get(p) is entries[p]:waiting.pop(p,None)
    emit(players,t='error',note=note)
    await refund(mid)

def pair_queue():
    now=time.monotonic()
    for pool_key in {r['pool'] for r in waiting.values() if not r.get('pending')}:
        q=pool_key[0]
        groups={}
        for p,e in waiting.items():
            if e['pool']==pool_key and not e.get('pending'):groups.setdefault(e['party'],[]).append(p)
        units=[g for names,g in groups.items() if sorted(waiting[p]['name'] for p in g)==list(names)]
        if sum(map(len,units))<2*q:continue
        # Try the longest waiting party first, fill with nearby complete groups.
        def avg(team):return sum(waiting[p]['rating'] for p in team)/len(team)
        for anchor in units:
            others=sorted((g for g in units if g is not anchor),key=lambda g:abs(avg(anchor)-avg(g)))
            pool=[]
            for n in range(1,q+1):pool.extend([g for g in others if len(g)==n][:(2*q)//n])
            best=None
            for count in range(1,min(len(pool),2*q-len(anchor))+1):
                for combo in itertools.combinations(pool,count):
                    if len(anchor)+sum(map(len,combo))!=2*q:continue
                    for k in range(q):
                        for mates in itertools.combinations(combo,k):
                            a=anchor+sum(mates,[])
                            if len(a)!=q:continue
                            b=sum((g for g in combo if g not in mates),[])
                            gap=abs(avg(a)-avg(b))
                            oldest=min(waiting[p]['at'] for p in a+b)
                            if gap<=150+25*(now-oldest) and (best is None or gap<best[0]):best=(gap,a,b)
            if best:
                entries={p:waiting[p] for p in best[1]+best[2]}
                for r in entries.values():r['pending']=True
                spawn(reserve(best[1:],entries))
                break

async def ranked(ws,m):
    q=m.get('size')
    token=m.get('token')
    if type(q)!=int or q not in (1,2,3) or not isinstance(token,str) or not token or len(token)>16384:return
    if 'SUPABASE_SECRET_KEY' not in os.environ or len(occupied)>=120:
        return emit([ws],t='error',note='Ranked is unavailable. Check server settings or capacity.')
    try:
        async with auth_slots:
            e=await asyncio.to_thread(rpc,'scurve_rank8',{'q':q},token)
    except Exception as exc:
        if isinstance(exc,KeyError):note='Check Render variable '+('SUPABASE_URL' if exc.args[0]=='SUPABASE_URL' else 'SUPABASE_PUBLISHABLE_KEY')
        elif isinstance(exc,urllib.error.HTTPError):
            note='Supabase HTTP '+str(exc.code)+' · '+{401:'Check project, publishable key and sign-in.',403:'Check API permissions.',404:'Check project URL and Ranked.sql.',400:'Check Ranked.sql and Social username.'}.get(exc.code,'Check Supabase API status.')
        elif isinstance(exc,ValueError):note='Check SUPABASE_URL. Use https://your-project.supabase.co'
        else:note='Render connection to Supabase failed · '+type(exc).__name__
        print('Ranked lookup:',note,flush=True)
        return emit([ws],t='error',note=note)
    uid=e['uid']
    if uid in occupied or len(e['party'])>q:
        return emit([ws],t='error',note='Already queued or party too large. Check your playlist.')
    if ws.close_code is not None:return
    if not authorize(e,m,q):return emit([ws],t='error',note='Check stake and teammate sponsorships.')
    occupied.add(uid)
    e.update(extended=m.get('ui')==9,q=q,party=tuple(sorted(e['party'])),at=time.monotonic())
    waiting[ws]=e
    try:
        emit([ws],t='queued',party=len(e['party']))
        count,at=0,time.monotonic()
        async for raw in ws:
            if time.monotonic()-at>=1:count,at=0,time.monotonic()
            count+=1
            if count>180:break
            msg=json.loads(raw)
            if not isinstance(msg,dict) or msg.get('t')=='bye':break
            if len(raw)>12288 or not allowed_event(msg):continue
            if 'match' in e:e['match'].handle(ws,msg)
            elif msg.get('t')=='quit':break
    finally:
        if 'match' in e and not e['match'].finished and stopping:
            spawn(refund(e['match'].mid))
            e['match'].finished=True
            rankrooms.discard(e['match'])
        waiting.pop(ws,None)
        occupied.discard(uid)
        if 'match' in e and not e['match'].finished:e['match'].handle(ws,{'t':'bye'})

async def handler(ws):
    room=None
    try:
        raw=await asyncio.wait_for(ws.recv(),10)
        m=json.loads(raw)
        if not isinstance(m,dict) or m.get('v') not in ('0.3.0','0.4.0'):return
        if m.get('t') in ('rank8','rank125','rank126'):return emit([ws],t='error',note='Update S-CURVE to V0.13.6 to play ranked.')
        if m.get('t')=='rank136':return await ranked(ws,m)
        code=str(m.get('code','')).upper()
        modern=m['v']=='0.4.0'
        size=m.get('size',1)
        if type(size)!=int or size not in (1,2,3):return
        if m.get('t')=='create' and len(rooms)<128:
            while True:
                code=''.join(secrets.choice('ABCDEFGHJKLMNPQRSTUVWXYZ23456789') for _ in range(6))
                if code not in rooms:break
            room=rooms[code]=Squad(code,size) if modern else Room(code)
        elif m.get('t')=='join' and code in rooms and isinstance(rooms[code],Squad)==modern and rooms[code].state=='idle' and len(rooms[code].members)<2*getattr(rooms[code],'size',1):
            room=rooms[code]
        else:
            emit([ws],t='error',note='Room unavailable or full.')
            return
        name=''.join(c for c in str(m.get('name',''))[:14] if c.isalnum() or c in ' ._-') or 'PLAYER'
        if modern:
            side=room.assign(ws,m)
            if side is None:
                if not room.members:rooms.pop(code,None)
                emit([ws],t='error',note='No seats together. Check team size or create another room.')
                return
        room.members[ws]=name
        if modern:room.enter(ws,side)
        else:emit([ws],t='room',code=code,seat=len(room.members)-1)
        if not modern and len(room.members)==2:
            for p in room.members:emit([p],t='pair',name=next(v for k,v in room.members.items() if k!=p))
        count,at=0,time.monotonic()
        async for raw in ws:
            if time.monotonic()-at>=1:count,at=0,time.monotonic()
            count+=1
            if count>180:break
            m=json.loads(raw)
            if not isinstance(m,dict):break
            if m.get('t')=='bye':break
            if modern and (len(raw)>12288 or not allowed_event(m)):continue
            room.tick()
            room.handle(ws,m)
    except (ConnectionClosed,TimeoutError,ValueError,TypeError,RecursionError):pass
    finally:
        if room and ws in room.members:
            room.members.pop(ws)
            if isinstance(room,Squad):
                room.exit(ws)
                if not room.members:rooms.pop(room.code,None)
                return
            room.phase('idle')
            if not room.members:rooms.pop(room.code,None)
            else:room.all(t='alone')

def health(conn,request):
    if request.path=='/health':return conn.respond(HTTPStatus.OK,'S-CURVE 0.13.6 ready\n')

stopping=False
async def main():
    global stopping
    host=os.getenv('HOST','127.0.0.1')
    port=int(os.getenv('PORT','8787'))
    async with serve(handler,host,port,process_request=health,max_size=32768,compression=None,ping_interval=10,ping_timeout=15):
        print(f'S-CURVE ready on {host}:{port}',flush=True)
        if 'SUPABASE_SECRET_KEY' in os.environ:asyncio.create_task(recover())
        scan=0
        while True:
            if time.monotonic()>=scan:
                pair_queue();queue_updates();scan=time.monotonic()+1
            for room in list(rankrooms):room.tick()
            for room in list(rooms.values()):
                if room.state!='idle':room.tick()
            try:await asyncio.sleep(.016)
            except asyncio.CancelledError:
                stopping=True
                for room in tuple(rankrooms):
                    room.finished=True
                    rankrooms.discard(room)
                    spawn(refund(room.mid))
                if tasks:await asyncio.wait(tuple(tasks),timeout=15)
                raise

if __name__=='__main__':asyncio.run(main())

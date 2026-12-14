"""Optional Telegram MTProxy companion for one Karasu process per volume."""
import asyncio
import contextlib
import os
import re
import secrets
import signal
import time
from contextlib import closing
from pathlib import Path
from urllib.parse import urlencode
import httpx
from fastapi import Depends, HTTPException, Request
from fastapi.responses import JSONResponse

CAPACITY = 8
PORT = 8443
STATS = 8888
BINARY = '/usr/local/bin/mtproto-proxy'


class Companion:
    def __init__(self, db, webport):
        self.db = db
        self.webport = webport
        self.enabled = os.getenv('KARASU_MT', '0') == '1'
        self.host = os.getenv('MT_PUBLIC_HOST', '').strip().lower()
        self.port = os.getenv('MT_PUBLIC_PORT', '').strip()
        self.proc = self.task = None
        self.lock = asyncio.Lock()
        self.state = 'disabled'
        self.running_keys = ()
        self.folder = Path('/tmp/karasu-mt')
        self.last_refresh = 0.

    def setup(self):
        if not self.enabled:
            return 'disabled'
        if self.webport in (PORT, STATS):
            return 'conflict'
        if not os.access(BINARY, os.X_OK):
            return 'binary'
        if not re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,251}[a-z0-9]',self.host) or '.' not in self.host or '..' in self.host:
            return 'address'
        if not re.fullmatch('[0-9]{1,5}', self.port) or not 1 <= int(self.port) <= 65535:
            return 'address'
        return 'ready'

    def items(self):
        with closing(self.db()) as db:
            return db.execute('SELECT id,name,secret FROM karasu_mt ORDER BY rowid').fetchall()

    async def start(self):
        self.state = self.setup()
        if self.state != 'ready':
            return
        try:
            with closing(self.db()) as db, db:
                db.execute('CREATE TABLE IF NOT EXISTS karasu_mt(id TEXT PRIMARY KEY,name TEXT UNIQUE NOT NULL, secret TEXT UNIQUE NOT NULL)')
            self.folder.mkdir(mode=0o700,parents=True,exist_ok=True)
            self.task = asyncio.create_task(self.watch())
        except Exception:
            self.state='storage'

    async def fetch(self):
        async with httpx.AsyncClient(timeout=8) as client:
            responses = await asyncio.gather(*[client.get('https://core.telegram.org/'+p)
                for p in ('getProxySecret','getProxyConfig')])
            for r in responses:
                r.raise_for_status()
            if len(responses[0].content)<16 or b'proxy_for' not in responses[1].content:
                raise ValueError('Telegram configuration unavailable')
            for name,r in zip(('proxy-secret','proxy-multi.conf'),responses):
                path=self.folder/name
                tmp=path.with_suffix('.tmp')
                tmp.write_bytes(r.content)
                tmp.replace(path)
        self.last_refresh=time.monotonic()

    async def halt(self):
        p,self.proc=self.proc,None
        self.running_keys=()
        if p is None:
            return
        with contextlib.suppress(ProcessLookupError):
            os.killpg(p.pid, signal.SIGTERM)
        try:
            await asyncio.wait_for(p.wait(),3)
        except asyncio.TimeoutError:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(p.pid, signal.SIGKILL)
            await p.wait()

    async def close(self):
        if self.task:
            self.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.task
        async with self.lock:
            await self.halt()

    async def spawn(self,keys):
        args=[BINARY,'-p',str(STATS),'-H',str(PORT)]
        if os.geteuid()==0:
            args+=['-u','nobody']
        for value in keys:
            args+=['-S',value]
        args+=['--aes-pwd','proxy-secret','proxy-multi.conf','-M','1']
        self.proc=await asyncio.create_subprocess_exec(*args,cwd=self.folder,
            env={'PATH':'/usr/local/bin:/usr/bin:/bin'},start_new_session=True,
            stdout=asyncio.subprocess.DEVNULL,stderr=asyncio.subprocess.DEVNULL)
        for _ in range(25):
            await asyncio.sleep(.16)
            if self.proc.returncode is not None:
                break
            try:
                _,writer=await asyncio.wait_for(asyncio.open_connection('127.0.0.1',PORT),.3)
                writer.close()
                await asyncio.sleep(.25)
                if self.proc.returncode is None:
                    self.running_keys=tuple(keys)
                    return
            except (OSError, asyncio.TimeoutError):
                pass
        raise RuntimeError('listener')

    async def apply(self,keys,force=False):
        if not keys:
            await self.halt()
            self.state='ready'
            return
        healthy=self.proc is not None and self.proc.returncode is None
        due=not self.last_refresh or time.monotonic()-self.last_refresh>=86400
        if not force and healthy and self.running_keys==tuple(keys) and not due:
            self.state='running'
            return
        if due:
            try:
                await self.fetch()
            except Exception:
                if not self.last_refresh:
                    self.state='config'
                    raise
                if healthy and self.running_keys==tuple(keys):
                    self.state='refresh'
                    return
        await self.halt()
        self.state='starting'
        try:
            await self.spawn(keys)
            self.state='running'
        except Exception:
            await self.halt()
            self.state='failed'
            raise

    async def watch(self):
        while True:
            try:
                async with self.lock:
                    await self.apply([r['secret'] for r in self.items()])
            except Exception:
                if self.state not in ('config','failed'):
                    self.state='storage'
            await asyncio.sleep(30 if self.state in ('config','failed','storage') else 300 if self.state=='refresh' else 5)

    def summary(self):
        state=self.state
        if state in ('running','refresh') and (not self.proc or self.proc.returncode is not None):
            state='failed'
        return dict(state=state, host=self.host, port=self.port, capacity=CAPACITY,
            items=[dict(id=r['id'],name=r['name']) for r in self.items()] if self.task else [])

    async def mutate(self,name=None,remove=None):
        async with self.lock:
            if not self.task:
                raise HTTPException(409,self.state)
            old=self.items()
            keys=[r['secret'] for r in old]
            if remove is None:
                if not name or len(name)>48 or any(not c.isprintable() and c!='‌' for c in name):
                    raise HTTPException(400,'name')
                if any(r['name'].casefold()==name.casefold() for r in old):
                    raise HTTPException(409,'duplicate')
                if len(old)>=CAPACITY:
                    raise HTTPException(409,'full')
                item=(secrets.token_hex(12),name,secrets.token_hex(16))
                new=keys+[item[2]]
            else:
                new=[r['secret'] for r in old if r['id']!=remove]
                if len(new)==len(keys):
                    raise HTTPException(404,'missing')
            try:
                await self.apply(new)
                with closing(self.db()) as db, db:
                    if remove is None:
                        db.execute('INSERT INTO karasu_mt VALUES(?,?,?)',item)
                    else:
                        db.execute('DELETE FROM karasu_mt WHERE id=?',(remove,))
            except Exception:
                reason=self.state if self.state in ('config','failed') else 'storage'
                with contextlib.suppress(Exception):
                    await self.apply(keys)
                raise HTTPException(503,reason) from None
            return self.summary()


def install(app,db,auth,webport):
    mt=Companion(db,webport)
    app.on_event('startup')(mt.start)
    app.on_event('shutdown')(mt.close)
    def reply(data):
        return JSONResponse(data,headers={'Cache-Control':'no-store'})
    def check(request):
        if request.headers.get('x-karasu-action')!='mt' or request.headers.get('sec-fetch-site','same-origin') not in ('same-origin','none'):
            raise HTTPException(403,'origin')
    @app.get('/api/karasu-mt')
    async def status(_=Depends(auth)):
        async with mt.lock:
            return reply(mt.summary())
    @app.post('/api/karasu-mt')
    async def create(request:Request,_=Depends(auth)):
        check(request)
        body=await request.json()
        return reply(await mt.mutate(name=str(body.get('name') or '').strip()))
    @app.delete('/api/karasu-mt/{key}')
    async def delete(key:str,request:Request,_=Depends(auth)):
        check(request)
        return reply(await mt.mutate(remove=key))
    @app.post('/api/karasu-mt/{key}/link')
    async def link(key:str,request:Request,_=Depends(auth)):
        check(request)
        async with mt.lock:
            if mt.summary()['state'] not in ('running','refresh'):
                raise HTTPException(409,'failed')
            for row in mt.items():
                if row['id']==key and row['secret'] in mt.running_keys:
                    return reply({'link':'tg://proxy?'+urlencode(dict(server=mt.host,port=mt.port,secret=row['secret']))})
            raise HTTPException(404,'missing')
    return mt

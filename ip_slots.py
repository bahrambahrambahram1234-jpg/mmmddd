"""Shared IP seats per inbound. One SQLite authority; no transport or account data here."""
import asyncio
import hashlib
import hmac
import ipaddress
import os
import secrets
import sqlite3
import time
from contextlib import closing
from urllib.parse import urlsplit

import httpx
from fastapi import HTTPException

TTL = 60
GRACE = 5
RENEW = 15
SAFETY = 8


def ip_text(raw):
    try:
        addr = ipaddress.ip_address(str(raw).strip().split('%', 1)[0])
        return str(getattr(addr, 'ipv4_mapped', None) or addr)
    except ValueError:
        raise HTTPException(400, 'Client IP unavailable') from None


def peer_ip(request):
    # Normally let the ASGI server resolve trusted proxies. Only use an explicit
    # hop count behind an ingress that cannot be bypassed and appends the peer.
    try:
        hops = int(os.getenv('PANEL_IP_TRUSTED_HOPS', '0'))
    except ValueError:
        raise HTTPException(503, 'Invalid proxy configuration') from None
    if hops > 0:
        chain = ','.join(request.headers.getlist('x-forwarded-for')).split(',')
        if len(chain) < hops:
            raise HTTPException(400, 'Missing proxy IP')
        return ip_text(chain[-hops])
    return ip_text(request.client.host if request.client else '')


def limit_value(value):
    if value is None or value == '':
        return 0
    text = str(value)
    if not text.isdecimal() or len(text) > 10 or int(text) > 2147483647:
        raise HTTPException(400, 'Expected 0 (unlimited) or a positive integer')
    return int(text)


class Registry:
    def __init__(self, path, secret, clock=time.time):
        self.path, self.secret, self.clock = path, secret.encode(), clock

    def init(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.executescript('''
            CREATE TABLE IF NOT EXISTS panel_ip_seats(
              uid TEXT NOT NULL, addr TEXT NOT NULL, holder TEXT NOT NULL,
              deadline REAL NOT NULL, live INTEGER NOT NULL,
              PRIMARY KEY(uid,addr,holder));
            CREATE INDEX IF NOT EXISTS panel_ip_deadline ON panel_ip_seats(deadline);
            ''')

    def run(self, op, uid='', ip='', holder='', limit=None):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            if op == 'counts':
                return dict(db.execute('SELECT uid,COUNT(DISTINCT addr) FROM panel_ip_seats WHERE deadline>? GROUP BY uid', (self.clock(),)))
            if op not in ('take', 'renew', 'drop', 'sweep'):
                raise HTTPException(400, 'Bad operation')
            db.execute('BEGIN IMMEDIATE')  # serialize competing nodes before counting
            now = self.clock()
            db.execute('DELETE FROM panel_ip_seats WHERE deadline<=?', (now,))
            if op == 'sweep':
                return True
            key = (uid, hmac.new(self.secret, (uid+'|'+ip_text(ip)).encode(), hashlib.sha256).hexdigest(), holder)
            match = ' WHERE uid=? AND addr=? AND holder=?'
            if op == 'drop':
                db.execute('UPDATE panel_ip_seats SET live=0,deadline=MIN(deadline,?)'+match, (now+GRACE,*key))
                return True
            if limit is None:
                return False
            if op == 'renew':
                return bool(db.execute('UPDATE panel_ip_seats SET deadline=?'+match+' AND live=1', (now+TTL,*key)).rowcount)
            if limit:
                used, same = db.execute('SELECT COUNT(DISTINCT addr), MAX(addr=?) FROM panel_ip_seats WHERE uid=?', (key[1],uid)).fetchone()
                if not same and used >= limit:
                    return False
            db.execute('INSERT OR REPLACE INTO panel_ip_seats VALUES (?,?,?,?,1)', (*key, now+TTL))
            return True


class Seats:
    """One local lease per (inbound, IP), shared by all transports and streams."""
    def __init__(self, registry, config, active_limit, http):
        self.db, self.cfg, self.limit, self.http = registry, config, active_limit, http
        self.groups = {}
        self.tasks = set()
        self.locks = [asyncio.Lock() for _ in range(257)]

    def spawn(self, coro):
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def local(self, op, uid='', ip='', holder=''):
        cap = self.limit(uid) if op in ('take','renew') else None
        try:
            return await asyncio.to_thread(self.db.run, op, uid, ip, holder, cap)
        except sqlite3.Error:
            raise HTTPException(503, 'IP registry busy') from None

    async def rpc(self, op, uid='', ip='', holder=''):
        if self.cfg.get('panel_role','master') == 'master':
            return await self.local(op, uid, ip, holder)
        url = (self.cfg.get('master_url') or '').strip().rstrip('/')
        token = self.cfg.get('master_token')
        if '://' not in url:
            url = 'https://' + url
        try:
            target = urlsplit(url)
            if not token or target.scheme != 'https' or not target.hostname or target.username or target.query or target.fragment:
                raise ValueError()
            response = await asyncio.wait_for(self.http().post(url+'/api/node/ip-seats',
                json=dict(op=op,uid=uid,ip=ip,holder=holder), headers={'X-Node-Token':token},
                follow_redirects=False,timeout=4), 5)
            response.raise_for_status()
            result = response.json()['result']
            if (op=='counts' and isinstance(result,dict)) or (op!='counts' and type(result) is bool):
                return result
        except (httpx.HTTPError, asyncio.TimeoutError, ValueError, TypeError, KeyError, AttributeError):
            pass
        raise HTTPException(503, 'IP authority unavailable')

    async def counts(self):
        try:
            return await self.rpc('counts')
        except HTTPException:
            return None  # unavailable must never look like 0

    async def join(self, uid, ip, on_loss):
        key = uid, ip_text(ip)
        if self.limit(uid) is None:
            raise HTTPException(403, 'Inactive inbound')
        async with self.locks[hash(key)%len(self.locks)]:
            g = self.groups.get(key)
            if g is not None and time.monotonic() >= g['until']:
                self._lost(key,g)
                g = None
            if g is None:
                holder = secrets.token_hex(16)
                start = time.monotonic()
                try:
                    allowed = await self.rpc('take', *key, holder)
                except HTTPException as exc:
                    # An explicitly unlimited account may continue offline. A limited
                    # account never gets a fallback local seat during a partition.
                    if exc.status_code != 503 or self.limit(uid) != 0:
                        raise
                    allowed = None
                if allowed is False:
                    raise HTTPException(403, 'Concurrent IP limit reached')
                g = {'holder':holder, 'members':{}, 'until':start+TTL-SAFETY, 'online':bool(allowed)}
                self.groups[key] = g
                g['task'] = self.spawn(self._watch(key,g))
            member = object()
            g['members'][member] = on_loss

        def leave():
            if g['members'].pop(member,None) is not None and not g['members'] and self.groups.get(key) is g:
                del self.groups[key]
                g['task'].cancel()
                self.spawn(self._drop(key,g))
        return leave

    async def _drop(self,key,g):
        try:
            await self.rpc('drop', *key, g['holder'])
        except HTTPException:
            pass  # deadlines also recover after lost releases or process crashes

    def _lost(self,key,g):
        if self.groups.get(key) is g:
            del self.groups[key]
            for close in list(g['members'].values()):
                self.spawn(self._close(close))
            g['members'].clear()

    async def _close(self,close):
        try:
            await close()
        except Exception:
            pass

    async def _watch(self,key,g):
        delay = RENEW
        try:
            while self.groups.get(key) is g:
                await asyncio.sleep(min(delay,max(0,g['until']-time.monotonic())))
                if self.groups.get(key) is not g:
                    return
                now = time.monotonic()
                if now >= g['until']:
                    if self.limit(key[0]) != 0:
                        return
                    g.update(online=False,until=now+TTL-SAFETY)
                try:
                    ok = await asyncio.wait_for(self.rpc('renew' if g['online'] else 'take', *key, g['holder']),g['until']-now)
                except (HTTPException,asyncio.TimeoutError):
                    delay = 4
                    continue
                if not ok:
                    return
                g.update(online=True,until=now+TTL-SAFETY)
                delay = RENEW
        finally:
            self._lost(key,g)

    async def sweep(self):
        while True:
            try:
                await self.local('sweep')
            except HTTPException:
                pass
            await asyncio.sleep(TTL)

    async def stop(self):
        for key,g in list(self.groups.items()):
            self.groups.pop(key,None)
            g['task'].cancel()
            self.spawn(self._drop(key,g))
        if self.tasks:
            await asyncio.gather(*list(self.tasks),return_exceptions=True)

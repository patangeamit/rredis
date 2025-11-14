# main.py
# Minimal Redis-like server (RESP protocol) with basic commands
# Usage: python main.py
# Connect: redis-cli -p 6379  OR  telnet localhost 6379

import asyncio
import time
from collections import defaultdict, deque

HOST = '127.0.0.1'
PORT = 6379

class MiniRedis:
    def __init__(self):
        self.kv = {}                  # key -> value (str or deque or set)
        self.types = {}               # key -> 'string'|'list'|'set'
        self.expires = {}             # key -> expire_at (unix ts)
        self.loop = asyncio.get_event_loop()

    def _is_expired(self, key):
        if key in self.expires:
            if time.time() >= self.expires[key]:
                self._del_key(key)
                return True
        return False

    def _del_key(self, key):
        self.kv.pop(key, None)
        self.types.pop(key, None)
        self.expires.pop(key, None)

    # Commands
    def ping(self, args):
        return b'+PONG\r\n' if not args else self._bulk_str(args[0])

    def set(self, args):
        if len(args) < 2:
            return b'-ERR wrong number of arguments for \'set\'\r\n'
        key, val = args[0], args[1]
        self.kv[key] = val
        self.types[key] = 'string'
        # handle optional EX px not implemented; keep simple
        if len(args) >= 4:
            # allow: SET key val EX seconds
            if args[2].upper() == b'EX':
                try:
                    seconds = int(args[3])
                    self.expires[key] = time.time() + seconds
                except:
                    return b'-ERR invalid expire time\r\n'
        return b'+OK\r\n'

    def get(self, args):
        if len(args) != 1:
            return b'-ERR wrong number of arguments for \'get\'\r\n'
        key = args[0]
        if self._is_expired(key) or key not in self.kv:
            return b'$-1\r\n'
        if self.types.get(key) != 'string':
            return b'-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
        return self._bulk_str(self.kv[key])

    def delete(self, args):
        deleted = 0
        for k in args:
            if not self._is_expired(k) and k in self.kv:
                self._del_key(k)
                deleted += 1
        return f':{deleted}\r\n'.encode()

    def incr(self, args):
        if len(args) != 1:
            return b'-ERR wrong number of arguments for \'incr\'\r\n'
        k = args[0]
        if self._is_expired(k):
            # act like key doesn't exist
            self.kv[k] = b'0'
            self.types[k] = 'string'
        if k not in self.kv:
            self.kv[k] = b'1'
            self.types[k] = 'string'
            return b':1\r\n'
        if self.types.get(k) != 'string':
            return b'-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
        try:
            n = int(self.kv[k])
        except:
            return b'-ERR value is not an integer or out of range\r\n'
        n += 1
        self.kv[k] = str(n).encode()
        return f':{n}\r\n'.encode()

    def expire(self, args):
        if len(args) != 2:
            return b'-ERR wrong number of arguments for \'expire\'\r\n'
        key, secs = args[0], args[1]
        if self._is_expired(key) or key not in self.kv:
            return b':0\r\n'
        try:
            s = int(secs)
        except:
            return b'-ERR value is not an integer or out of range\r\n'
        self.expires[key] = time.time() + s
        return b':1\r\n'

    def ttl(self, args):
        if len(args) != 1:
            return b'-ERR wrong number of arguments for \'ttl\'\r\n'
        key = args[0]
        if self._is_expired(key) or key not in self.kv:
            return b':-2\r\n'  # key does not exist
        if key not in self.expires:
            return b':-1\r\n'  # no expire
        rem = int(self.expires[key] - time.time())
        if rem < 0:
            self._del_key(key)
            return b':-2\r\n'
        return f':{rem}\r\n'.encode()

    # List commands
    def lpush(self, args):
        if len(args) < 2:
            return b'-ERR wrong number of arguments for \'lpush\'\r\n'
        key = args[0]
        vals = args[1:]
        if self._is_expired(key):
            # create new list
            self.kv[key] = deque()
            self.types[key] = 'list'
        if key in self.kv and self.types.get(key) != 'list':
            return b'-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
        d = self.kv.setdefault(key, deque())
        for v in vals:
            d.appendleft(v)
        return f':{len(d)}\r\n'.encode()

    def rpush(self, args):
        if len(args) < 2:
            return b'-ERR wrong number of arguments for \'rpush\'\r\n'
        key = args[0]
        vals = args[1:]
        if self._is_expired(key):
            self.kv[key] = deque()
            self.types[key] = 'list'
        if key in self.kv and self.types.get(key) != 'list':
            return b'-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
        d = self.kv.setdefault(key, deque())
        for v in vals:
            d.append(v)
        return f':{len(d)}\r\n'.encode()

    def lpop(self, args):
        if len(args) != 1:
            return b'-ERR wrong number of arguments for \'lpop\'\r\n'
        key = args[0]
        if self._is_expired(key) or key not in self.kv:
            return b'$-1\r\n'
        if self.types.get(key) != 'list':
            return b'-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
        d = self.kv[key]
        if not d:
            return b'$-1\r\n'
        v = d.popleft()
        return self._bulk_str(v)

    def rpop(self, args):
        if len(args) != 1:
            return b'-ERR wrong number of arguments for \'rpop\'\r\n'
        key = args[0]
        if self._is_expired(key) or key not in self.kv:
            return b'$-1\r\n'
        if self.types.get(key) != 'list':
            return b'-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
        d = self.kv[key]
        if not d:
            return b'$-1\r\n'
        v = d.pop()
        return self._bulk_str(v)

    def lrange(self, args):
        if len(args) != 3:
            return b'-ERR wrong number of arguments for \'lrange\'\r\n'
        key = args[0]
        if self._is_expired(key) or key not in self.kv:
            return b'*0\r\n'
        if self.types.get(key) != 'list':
            return b'-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
        start = int(args[1])
        stop = int(args[2])
        lst = list(self.kv[key])
        # handle negatives and inclusive stop as redis does
        n = len(lst)
        if start < 0:
            start = n + start
        if stop < 0:
            stop = n + stop
        start = max(start, 0)
        stop = min(stop, n - 1)
        if start > stop:
            return b'*0\r\n'
        out = lst[start:stop+1]
        return self._array_bulk(out)

    # helpers to encode RESP
    def _bulk_str(self, b):
        if isinstance(b, str):
            b = b.encode()
        return b'$%d\r\n%b\r\n' % (len(b), b)

    def _array_bulk(self, items):
        out = b'*' + str(len(items)).encode() + b'\r\n'
        for it in items:
            out += self._bulk_str(it)
        return out

    # dispatch
    async def handle(self, reader, writer):
        addr = writer.get_extra_info('peername')
        try:
            while True:
                req = await self._read_resp(reader)
                if req is None:
                    break
                if len(req) == 0:
                    writer.write(b'-ERR empty request\r\n')
                    await writer.drain()
                    continue
                cmd = req[0].upper()
                args = req[1:]
                fn = getattr(self, cmd.decode().lower(), None)
                if not fn:
                    writer.write(b'-ERR unknown command\r\n')
                else:
                    try:
                        resp = fn(args)
                        writer.write(resp)
                    except Exception as e:
                        writer.write(b'-ERR server error: ' + str(e).encode() + b'\r\n')
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError):
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    # simple RESP reader for arrays + bulk strings and inline (telnet) fallback
    async def _read_resp(self, reader):
        line = await reader.readline()
        if not line:
            return None
        if line.startswith(b'*'):
            # array
            try:
                n = int(line[1:].strip())
            except:
                return []
            items = []
            for _ in range(n):
                hdr = await reader.readline()
                if not hdr or not hdr.startswith(b'$'):
                    return []
                blen = int(hdr[1:].strip())
                data = await reader.readexactly(blen + 2)
                items.append(data[:-2])
            return items
        else:
            # inline command (space separated)
            parts = line.strip().split()
            return parts

    async def _expiry_loop(self):
        while True:
            now = time.time()
            to_del = [k for k, t in self.expires.items() if t <= now]
            for k in to_del:
                self._del_key(k)
            await asyncio.sleep(0.5)

    async def start(self):
        server = await asyncio.start_server(self.handle, HOST, PORT)
        print(f'MiniRedis listening on {HOST}:{PORT}')
        self.loop.create_task(self._expiry_loop())
        async with server:
            await server.serve_forever()

if __name__ == '__main__':
    mr = MiniRedis()
    try:
        asyncio.run(mr.start())
    except KeyboardInterrupt:
        print('shutting down')

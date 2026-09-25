#!/usr/bin/env python3
#
# Copyright IBM Corp.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Extract the first payload bytes of every storage-port TCP connection from a pcap.

Usage: extract_handshake.py <file.pcap> [port] [max-connections]
       extract_handshake.py --fixture <file.pcap> [port] [max-connections]   (test fixture format)

Prints, per connection (client -> server on the given port, default 7000), the first three
payload-carrying segments in each direction as hex, which for DSE peers are handshake
messages 1, 2 and 3 and the segment carrying the first frame after them. In the fixture format
that segment is cut to its first frame (4-byte big-endian length + that many bytes). Plain pcap
(not pcapng), Ethernet or Linux cooked, IPv4. Packets cut by the capture's snaplen are reported
on stderr; a retransmitted segment (same TCP sequence number) is counted once.
"""
import struct
import sys


def warn(msg):
    print(f'warning: {msg}', file=sys.stderr)


def read_pcap(path):
    """Yields (timestamp, frame bytes, link type, packet number, cut by the snaplen)."""
    with open(path, 'rb') as f:
        data = f.read()
    magic = struct.unpack('<I', data[:4])[0]
    if magic == 0xa1b2c3d4:
        endian = '<'
    elif magic == 0xd4c3b2a1:
        endian = '>'
    else:
        raise SystemExit('not a classic pcap file')
    link = struct.unpack(endian + 'I', data[20:24])[0]
    off = 24
    number = 0
    cut = 0
    while off + 16 <= len(data):
        ts_sec, ts_usec, incl, orig = struct.unpack(endian + 'IIII', data[off:off + 16])
        off += 16
        number += 1
        cut += incl < orig
        yield ts_sec + ts_usec / 1e6, data[off:off + incl], link, number, incl < orig
        off += incl
    if cut:
        warn(f'{path}: {cut} of {number} packets were cut by the snaplen')


def tcp_payload(frame, link):
    if link == 1:  # Ethernet
        if len(frame) < 14 or frame[12:14] != b'\x08\x00':
            return None
        ip = frame[14:]
    elif link == 113:  # Linux cooked
        if frame[14:16] != b'\x08\x00':
            return None
        ip = frame[16:]
    else:
        return None
    if len(ip) < 20 or ip[0] >> 4 != 4 or ip[9] != 6:
        return None
    ihl = (ip[0] & 0x0f) * 4
    total = struct.unpack('>H', ip[2:4])[0]
    src = '.'.join(str(b) for b in ip[12:16])
    dst = '.'.join(str(b) for b in ip[16:20])
    tcp = ip[ihl:total]
    if len(tcp) < 20:
        return None
    sport, dport, seq = struct.unpack('>HHI', tcp[:8])
    doff = (tcp[12] >> 4) * 4
    flags = tcp[13]
    return src, sport, dst, dport, flags, seq, tcp[doff:]


def collect(path, port):
    """Connections to `port` in the order of their SYN: [((client, cport, server), connection)].

    connection['c2s'] and connection['s2c'] list the distinct payload segments of each direction
    as (payload, cut by the snaplen) pairs, in TCP sequence order. A retransmission (same sequence
    number) is counted once, keeping its longest copy; a new SYN from a reused client port starts a
    new connection."""
    current = {}  # (client, cport, server) -> the connection that 4-tuple currently belongs to
    conns = []
    for ts, frame, link, number, truncated in read_pcap(path):
        p = tcp_payload(frame, link)
        if p is None:
            continue
        src, sport, dst, dport, flags, seq, payload = p
        if dport == port and flags & 0x02 and not flags & 0x10:  # SYN without ACK: new connection
            if (src, sport, dst) in current and current[(src, sport, dst)]['isn'] == seq:
                continue  # a retransmitted SYN
            c = {'key': (src, sport, dst), 'ts': ts, 'isn': seq, 'c2s': {}, 's2c': {}, 'base': {}}
            current[(src, sport, dst)] = c
            conns.append(c)
            continue
        if not payload:
            continue
        if dport == port and (src, sport, dst) in current:
            c, direction = current[(src, sport, dst)], 'c2s'
        elif sport == port and (dst, dport, src) in current:
            c, direction = current[(dst, dport, src)], 's2c'
        else:
            continue
        base = c['base'].setdefault(direction, seq)
        offset = (seq - base) % (1 << 32)
        known = c[direction].get(offset)
        if known is None or len(payload) > len(known[0]):
            c[direction][offset] = (payload, truncated)
    result = []
    for c in conns:
        if c['c2s']:
            for direction in ('c2s', 's2c'):
                c[direction] = [c[direction][o] for o in sorted(c[direction])]
            result.append((c['key'], c))
    return sorted(result, key=lambda kv: kv[1]['ts'])


def first_frame(seg, client, server):
    """The first frame of `seg` (4-byte big-endian length + body), or None if it is incomplete."""
    if len(seg) < 4:
        warn(f'{client} -> {server}: the frame segment has {len(seg)} bytes, no length prefix; frame1 skipped')
        return None
    end = 4 + int.from_bytes(seg[:4], 'big')
    if len(seg) < end:
        warn(f'{client} -> {server}: the first frame declares {end} bytes, only {len(seg)} captured; frame1 skipped')
        return None
    return seg[:end]


def fixture(path, port, limit):
    """Machine-readable form: one block per connection, handshake messages named by their role."""
    for (client, cport, server), c in collect(path, port)[:limit]:
        print(f'connection {client} -> {server}')
        c2s, s2c = c['c2s'], c['s2c']
        for label, segs, i in (('msg1', c2s, 0), ('msg2', s2c, 0), ('msg3', c2s, 1)):
            if len(segs) > i:
                seg, truncated = segs[i]
                if truncated:
                    warn(f'{client} -> {server}: {label} was cut by the snaplen at {len(seg)} bytes')
                print(f'{label} {seg.hex()}')
        if len(c2s) >= 3:
            seg, truncated = c2s[2]
            if truncated:
                warn(f'{client} -> {server}: the frame segment was cut by the snaplen at {len(seg)} bytes')
            frame = first_frame(seg, client, server)
            if frame is not None:
                print(f'frame1 {frame.hex()}')
        print()


def main():
    args = sys.argv[1:]
    if not args or args[0] in ('-h', '--help') or (args[0] == '--fixture' and len(args) < 2):
        raise SystemExit(__doc__)
    if args[0] == '--fixture':
        fixture(sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 7000,
                int(sys.argv[4]) if len(sys.argv) > 4 else 2)
        return
    path = sys.argv[1]
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 7000
    limit = int(sys.argv[3]) if len(sys.argv) > 3 else 4
    for (client, cport, server), c in collect(path, port)[:limit]:
        print(f'connection {client}:{cport} -> {server}:{port}')
        for label, segs in (('client->server', c['c2s']), ('server->client', c['s2c'])):
            for i, (seg, truncated) in enumerate(segs[:3], 1):
                cut = ' (cut by the snaplen)' if truncated else ''
                print(f'  {label} msg{i} len={len(seg)}{cut} {seg[:48].hex()}')


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""Extract the first payload bytes of every storage-port TCP connection from a pcap.

Usage: extract_handshake.py <file.pcap> [port] [max-connections]
       extract_handshake.py --fixture <file.pcap> [port] [max-connections]   (test fixture format)

Prints, per connection (client -> server on the given port, default 7000), the first three
payload-carrying segments in each direction as hex, which for DSE peers are handshake
messages 1, 2 and 3 and the first frame after them. Plain pcap (not pcapng), Ethernet + IPv4.
"""
import struct
import sys


def read_pcap(path):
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
    while off + 16 <= len(data):
        ts_sec, ts_usec, incl, orig = struct.unpack(endian + 'IIII', data[off:off + 16])
        off += 16
        yield ts_sec + ts_usec / 1e6, data[off:off + incl], link
        off += incl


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
    sport, dport = struct.unpack('>HH', tcp[:4])
    doff = (tcp[12] >> 4) * 4
    flags = tcp[13]
    return src, sport, dst, dport, flags, tcp[doff:]


def collect(path, port):
    conns = {}
    for ts, frame, link in read_pcap(path):
        p = tcp_payload(frame, link)
        if p is None:
            continue
        src, sport, dst, dport, flags, payload = p
        if dport == port and flags & 0x02 and not flags & 0x10:
            conns[(src, sport, dst)] = {'ts': ts, 'c2s': [], 's2c': []}
            continue
        if not payload:
            continue
        if dport == port and (src, sport, dst) in conns:
            conns[(src, sport, dst)]['c2s'].append(payload)
        elif sport == port and (dst, dport, src) in conns:
            conns[(dst, dport, src)]['s2c'].append(payload)
    return sorted(((k, v) for k, v in conns.items() if v['c2s']), key=lambda kv: kv[1]['ts'])


def fixture(path, port, limit):
    """Machine-readable form: one block per connection, handshake messages named by their role."""
    for (client, cport, server), c in collect(path, port)[:limit]:
        print(f'connection {client} -> {server}')
        c2s, s2c = c['c2s'], c['s2c']
        if len(c2s) >= 1:
            print(f'msg1 {c2s[0].hex()}')
        if len(s2c) >= 1:
            print(f'msg2 {s2c[0].hex()}')
        if len(c2s) >= 2:
            print(f'msg3 {c2s[1].hex()}')
        if len(c2s) >= 3:
            print(f'frame1 {c2s[2].hex()}')
        print()


def main():
    if len(sys.argv) > 1 and sys.argv[1] == '--fixture':
        fixture(sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 7000,
                int(sys.argv[4]) if len(sys.argv) > 4 else 2)
        return
    path = sys.argv[1]
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 7000
    limit = int(sys.argv[3]) if len(sys.argv) > 3 else 4
    conns = {}  # (client, cport, server) -> {'ts':, 'c2s': [], 's2c': []}
    for ts, frame, link in read_pcap(path):
        p = tcp_payload(frame, link)
        if p is None:
            continue
        src, sport, dst, dport, flags, payload = p
        if dport == port and flags & 0x02 and not flags & 0x10:  # SYN without ACK: new connection
            conns[(src, sport, dst)] = {'ts': ts, 'c2s': [], 's2c': []}
            continue
        if not payload:
            continue
        if dport == port and (src, sport, dst) in conns:
            conns[(src, sport, dst)]['c2s'].append(payload)
        elif sport == port and (dst, dport, src) in conns:
            conns[(dst, dport, src)]['s2c'].append(payload)
    shown = 0
    for (client, cport, server), c in sorted(conns.items(), key=lambda kv: kv[1]['ts']):
        if not c['c2s']:
            continue
        print(f'connection {client}:{cport} -> {server}:{port}')
        for label, segs in (('client->server', c['c2s']), ('server->client', c['s2c'])):
            for i, seg in enumerate(segs[:3], 1):
                print(f'  {label} msg{i} len={len(seg)} {seg[:48].hex()}')
        shown += 1
        if shown >= limit:
            break


if __name__ == '__main__':
    main()

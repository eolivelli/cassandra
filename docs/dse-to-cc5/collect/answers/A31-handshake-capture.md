# A31 — Packet capture of the DSE–DSE internode handshake (6.9.26)

DSE tag: 6.9.26 / commit 0c77b67  
Lab submodule: 9f8cebb  
Cluster: 3-node DSE 6.9.26, LAB_MEM=4096 TOOLS_MEM=2048, restarted node: dse-node-3 (192.168.57.13)

---

## Q31.01 — capture-handshake.yml

### Report messages

```
ok: [dse-node-1.lab] => {
    "msg": "['2906554 /var/tmp/hs-6926-dse-node-1.lab.pcap', '696798 /var/tmp/hs-6926-dse-node-1.lab-trimmed.pcap'] -> captures/hs-6926/hs-6926-dse-node-1.lab.pcap"
}
ok: [dse-node-2.lab] => {
    "msg": "['1614040 /var/tmp/hs-6926-dse-node-2.lab.pcap', '695654 /var/tmp/hs-6926-dse-node-2.lab-trimmed.pcap'] -> captures/hs-6926/hs-6926-dse-node-2.lab.pcap"
}
ok: [dse-node-3.lab] => {
    "msg": "['2107834 /var/tmp/hs-6926-dse-node-3.lab.pcap', '808519 /var/tmp/hs-6926-dse-node-3.lab-trimmed.pcap'] -> captures/hs-6926/hs-6926-dse-node-3.lab.pcap"
}
```

### PLAY RECAP

```
dse-node-1.lab             : ok=10   changed=4    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-2.lab             : ok=10   changed=4    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
dse-node-3.lab             : ok=21   changed=6    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

---

## Q31.02 — Trimmed files committed

All three files are under 2 MB (681 KB, 680 KB, 790 KB); committed as-is to
`docs/dse-to-cc5/collect/answers/captures/hs-6926/`.

---

## Q31.03 — First payload bytes of the handshake messages

All packets are from `hs-6926-dse-node-3.lab.pcap`. The restarted node is
192.168.57.13 (dse-node-3). Connections are on TCP port 7000.

Payload bytes are extracted from offset 0x34 in the `-X` output (after the
20-byte IP header and 20-byte TCP header with 12 bytes of options = 52 bytes
total shown as rows 0x0000–0x0030 in the dump).

### Direction A — peer initiates, restarted node accepts (192.168.57.11:38781 → 192.168.57.13:7000)

**Packet 1 — length 8 — message 1 (Initiate, sent by .11)**

```
12:29:38.012127 IP 192.168.57.11.38781 > 192.168.57.13.afs3-fileserver: Flags [P.], length 8
payload (8 bytes):
  ca 55 2d fa 06 00 ff 00
```

**Packet 2 — length 4 — message 2 (Accept, sent by .13 in response)**

```
12:29:38.055899 IP 192.168.57.13.afs3-fileserver > 192.168.57.11.38781: Flags [P.], length 4
payload (4 bytes):
  00 00 06 00
```

**Packet 3 — length 35 — message 3 (Confirm, sent by .11)**

```
12:29:38.056056 IP 192.168.57.11.38781 > 192.168.57.13.afs3-fileserver: Flags [P.], length 35
payload (first 35 bytes):
  00 00 06 00  04 c0 a8 39 0b  02 00 0e
  42 41 53 45 5f 54 49 4d 45 53 54 41 4d 50  10 00
  00 01 a0 d8 1d 0e 86
```

### Direction B — restarted node initiates outbound (192.168.57.13:34435 → 192.168.57.11:7000)

**Packet 1 — length 8 — message 1 (Initiate, sent by .13)**

```
12:29:38.057775 IP 192.168.57.13.34435 > 192.168.57.11.afs3-fileserver: Flags [P.], length 8
payload (8 bytes):
  ca 55 2d fa 06 00 ff 00
```

**Packet 2 — length 4 — message 2 (Accept, sent by .11 in response)**

```
12:29:38.057964 IP 192.168.57.11.afs3-fileserver > 192.168.57.13.34435: Flags [P.], length 4
payload (4 bytes):
  00 00 06 00
```

**Packet 3 — length 35 — message 3 (Confirm, sent by .13)**

```
12:29:38.068268 IP 192.168.57.13.34435 > 192.168.57.11.afs3-fileserver: Flags [P.], length 35
payload (first 35 bytes):
  00 00 06 00  04 c0 a8 39 0d  02 00 0e
  42 41 53 45 5f 54 49 4d 45 53 54 41 4d 50  10 00
  00 01 a0 d8 1d 0e 92
```

# Internode handshake captures, DSE 6.8.65 (lab, three nodes)

Produced by the lab's `playbooks/capture-handshake.yml` (`capture_tag=hs-6865`): `tcpdump` on every
node with a 256-byte snaplen, `dse-node-3` drained and restarted, first 6000 storage-port packets kept.
Each file holds the connections the restarted node opens and receives; message 1 of DSE 6.8
(relative version 4) is visible as `CA 55 2D FA 04 00 FF 00`, e.g.
`tcpdump -nr hs-6865-dse-node-3.lab.pcap -X 'tcp port 7000' | grep -B1 -A2 'ca55 2dfa'`.
The 6.9.26 equivalent is requested in Q31.

# Q31 — Packet capture of the DSE–DSE internode handshake (6.9.26)

The `l1-6926` capture has gossip traffic but no connection establishment, because all internode
connections were already open. WP2 (our handshake) needs the exact bytes DSE exchanges when a node
(re)connects: message 1 (`CA 55 2D FA …`), message 2, message 3 and the first frames after it, in
both directions, on the storage port. Reuse the three-node 6.9.26 cluster (phase L0).

### Q31.01 — Capture around a restart
Pull the lab submodule (`git submodule update --init docs/dse-to-cc5/lab`, commit `<pinned>` or later)
and run `playbooks/capture-handshake.yml -e capture_tag=hs-6926`. It starts `tcpdump` on every DSE
node, restarts the last DSE node, waits until it is `UN` everywhere, stops the capture and trims each
file to the storage-port traffic of the first minutes, then fetches them to `captures/hs-6926/`.
Report the `Report` message (file names and sizes) and the `PLAY RECAP`.

### Q31.02 — Commit the trimmed files
Copy `captures/hs-6926/*.pcap` (each should be well under 2 MB) to
`docs/dse-to-cc5/collect/answers/captures/hs-6926/` and commit them. If one is above 5 MB, trim it
further with `tcpdump -r <in> -w <out> -c 20000 'tcp port 7000'` and say so.

### Q31.03 — What the bytes show
With `tcpdump -r <file> -X 'tcp port 7000 and tcp[tcpflags] & tcp-syn != 0'` find the new
connections opened by the restarted node and by its peers towards it; for one connection in each
direction paste the first 64 bytes of payload of the first three packets carrying data (hex), and
mark which of them is message 1, 2 and 3 as described in A12. No interpretation beyond that.

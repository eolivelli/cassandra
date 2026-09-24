# A30 — Lab on the collector's machine

DSE tag: 6.9.26 / commit 0c77b67  
Machine: Fedora Linux 44 (Workstation Edition), kernel 7.2.5-200.fc44.x86_64,
32 GB RAM (~16 GB available), 22 vCPUs, /dev/kvm present.  
Vagrant 2.3.4, vagrant-libvirt 0.11.2 (system rpm), ansible-core 2.20.7.

## Status: BLOCKED on vagrant-libvirt / Fedora 44 modular libvirt mismatch

The lab VMs could not be started. All five Q30 steps are pending. This answer
documents the failure in detail so the controller can prescribe a fix.

---

## What was done

1. `git submodule update --init docs/dse-to-cc5/lab` — succeeded (commit 13d3994a).
2. `test-env/scripts/setup-host.sh` — run manually step by step with sudo:
   `dnf install -y @virtualization vagrant vagrant-libvirt rsync curl ansible
   python3-cryptography python3-bcrypt`, `systemctl enable --now libvirtd`,
   `virsh net-autostart default`, `usermod -aG libvirt eolivelli`.
   After setup: `virsh -c qemu:///system list` prints an empty table (daemon
   reachable), `vagrant --version` = 2.3.4, `vagrant plugin list` = vagrant-libvirt
   0.11.2 (system), `ansible --version` = core 2.20.7.
3. `DSE_TARBALL=/home/eolivelli/dev/cassandra/bdp/build/dse-6.9.26-0c77b67-bin.tar.gz
   LAB_MEM=4096 test-env/scripts/e2e.sh` — first attempt.

---

## First failure — no private network

`test-env/scripts/e2e.sh` calls `test-env/scripts/up.sh` which calls
`vagrant up --provider=libvirt`. All four VMs (dse-node-1..3, tools-node-1)
failed at the `create_network_interfaces` action with:

```
Network 192.168.57.11 is not available. Specify available network name,
or an ip address if you want to create a new network.
(same for .12, .13, .101)
```

vagrant-libvirt 0.11.2 does **not** auto-create private networks. Its
`interface_network()` method iterates `libvirt_networks()` looking for a
network whose `network_address` equals `IPAddr("192.168.57.11").mask("255.255.255.0")`
= `192.168.57.0`. No such network existed, so it raised
`NetworkNotAvailableError`.

---

## Attempted fix — created the network manually

```
virsh -c qemu:///system net-define /tmp/lab-net.xml   # name=lab-57,
                                                       # ip=192.168.57.1/24
virsh -c qemu:///system net-autostart lab-57
virsh -c qemu:///system net-start lab-57
```

`virsh -c qemu:///system net-list --all` then showed `lab-57  active  yes  yes`.

Sanity test: a throwaway domain referencing `<source network='lab-57'/>` was
defined and started via `virsh -c qemu:///system`; it started and was
immediately undefined — proving the network is reachable from the **system**
context.

---

## Second failure — network not found at domain start

`LAB_MEM=4096 vagrant up --provider=libvirt` (second attempt). Vagrant printed
the domain settings as expected:

```
==> dse-node-1:  -- Storage pool:      default
==> dse-node-1:  -- Image(vda):  /home/eolivelli/.local/share/libvirt/images/dselab_dse-node-1.img
```

All four images were snapshotted from the box. Then every domain failed at
`virDomainCreate`:

```
Call to virDomainCreate failed: Network not found: no network with matching name 'lab-57'
```

Traceback anchor: `vagrant-libvirt/action/handle_storage_pool.rb:63` and
`handle_box_image.rb:127`.

---

## Root cause diagnosis

Fedora 44 ships **modular libvirt**: `libvirtd` (monolithic, system) is active
but the **per-user** `virtqemud` daemon is also running:

```
/run/user/1000/libvirt/virtqemud-sock   (present and active)
```

vagrant-libvirt 0.11.2 constructs its connection URI as `qemu:///system`
(driver = kvm, qemu_use_session = false, LIBVIRT_DEFAULT_URI unset).
However, on Fedora 44 with the modular stack, **`qemu:///system` resolves to
the monolithic `libvirtd`, while the box storage pool (`default`) and the
domains vagrant creates live under the per-user `virtqemud`
(`qemu:///session`)**.

Evidence:

- Box images are written to `~/.local/share/libvirt/images/` — this is the
  path of the **session** default storage pool.
- `virsh -c qemu:///system pool-list --all` → **empty** (no pools in system
  daemon).
- `virsh -c qemu+unix:///session?socket=/run/user/1000/libvirt/virtqemud-sock
  pool-list --all` → `default  active`.
- `virsh -c qemu+unix:///session?socket=... net-list --all` → **empty** (our
  `lab-57` network was created in the system daemon, not the session daemon).

So vagrant-libvirt's `libvirt_networks()` call queries the system daemon (where
`lab-57` exists), finds a match, writes the domain XML with `source
network='lab-57'`, but then `virDomainCreate` is executed against the **session
daemon** where `lab-57` does not exist → "Network not found".

The storage pool discrepancy (system has none, session has `default`) further
confirms the split: vagrant-libvirt is using two different daemons for different
operations, or it consistently uses the session daemon and the `lab-57` network
we created in the system daemon is simply invisible to it.

---

## Questions for the controller

1. **Which URI should `LIBVIRT_DEFAULT_URI` be set to** on this Fedora 44
   machine to make vagrant-libvirt 0.11.2 use a single daemon consistently?
   Options:
   - `qemu:///system` — requires the system daemon to have the `default`
     storage pool (needs `virsh pool-define` + `pool-start` as root), and the
     private network must also be in the system daemon.
   - `qemu:///session` (or the explicit socket URI above) — the session daemon
     already has the `default` pool; the private network must be created there.
   - Something else on Fedora 44 modular libvirt.

2. **Does the Vagrantfile need a `libvirt__network_name` option** so that
   vagrant-libvirt looks up the network by name rather than by IP match?
   The lab cannot be edited (no commits inside the submodule), but
   `LIBVIRT_DEFAULT_URI` can be set in the shell.

3. **Is there a supported way to run vagrant-libvirt 0.11.2 on Fedora 44 with
   the modular libvirt stack** (virtqemud per-user), or must the monolithic
   `libvirtd` be the sole daemon?

Current state of VMs: `vagrant status` → all four machines `not created`.
Current networks in system daemon: `default`, `isolated`, `lab-57` (active).
Current networks in session daemon: none.
Current pools in system daemon: none.
Current pools in session daemon: `default` (active, path
`~/.local/share/libvirt/images/`).

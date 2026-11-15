## LVMd

LVMd is a gRPC service to manage LVM volumes.  It is composed of two services:
- VGService
    - Provide volume group information: list logical volume, list and watch free bytes
- LVService
    - Provide management of logical volumes: create, remove, resize

## Command-line Flags

| Option                        | Type   | Default value            | Description                                                                                  |
| ----------------------------- | ------ | ------------------------ | -------------------------------------------------------------------------------------------- |
| `config`                      | string | `/etc/topolvm/lvmd.yaml` | Config file path for device-class settings                                                   |
| `container`                   | -      | not set                  | Set if LVMd runs in the container                                                            |
| `max-concurrent-lvm-commands` | int    | `16`                     | Maximum number of `lvm` commands run at once; further calls wait for one. `0` means no limit |

A command that hangs, for example while LVM waits for udev, keeps its slot until it exits. When the
call that started it is cancelled, only the `nsenter` wrapper is stopped: `lvm` itself runs on in
the host and lvmd frees the slot when it exits. If as many commands hang as there are slots, later
calls wait for a slot and fail at their deadlines instead of starting more processes.

Only one lvmd serves a socket at a time. Before it touches LVM or its socket, lvmd takes an
exclusive lock on the file `<socket-name>.lock` next to its socket, and holds it until it exits,
however it exits. A second lvmd for the same socket waits, saying every 5 seconds which lvmd holds
the lock, and serves and sweeps nothing until the first has exited; it has no timeout. lvmd
processes in different Pods share the lock when they mount the socket's directory from the host, as
the chart's lvmd DaemonSet does. topolvm-node with `--embed-lvmd` takes the same lock next to
`--lvmd-socket` when that directory exists; it is shared only if the directory is mounted from the
host. An lvmd older than this one takes no lock, so while either side is older, run only one lvmd
Pod on a node at a time.

When lvmd stops on SIGTERM, it lets the calls in flight finish and then exits. A watch, which
topolvm-node keeps open for capacity, would never finish: lvmd ends every watch at once with
`Unavailable` instead. topolvm-node of this version opens its watch again on the next lvmd; an
older topolvm-node exits and is restarted, as it was when lvmd was killed at the end of its grace
period.

Snapshots and clones are built inactive under a temporary name, the volume's name followed by
`.creating-` and 16 hexadecimal digits: created, extended and made read-only as requested, then
renamed to the volume's name, and activated under it as the last step. On an inactive LV, extending
it, changing its permission and renaming it change LVM metadata only; on an active thin LV, LVM
suspends the LV and its whole thin pool for each of them. Taking the snapshot suspends only its
origin, if that is active, and the activation adds one device. A snapshot that has its name but is
still inactive is complete: its call stopped before the activation, and the next request for it
activates it. If lvmd stops before the rename, it removes the build the next time it starts. While
it runs, it also removes, at most every 5 minutes and from the report it takes for topolvm-node's
watch, any build that none of its own calls is making: one whose clean-up failed, or one that the `lvm`
process of a cancelled call created after the call had cleaned up.
If removing one after a failed call fails too, the call's error says so, and lvmd counts it in
`topolvm_lvmd_incomplete_snapshot_cleanup_failures_total`, served with lvmd's metrics, or with
topolvm-node's when lvmd is embedded.

## Config File Format

```yaml
socket-name: /run/topolvm/lvmd.sock
device-classes:
  - name: ssd
    volume-group: ssd-vg
    spare-gb: 10
    default: true
  - name: hdd
    volume-group: hdd-vg
    spare-gb: 10
  - name: striped
    volume-group: multi-pv-vg
    spare-gb: 10
    stripe: 2
    stripe-size: "64"
  - name: raid
    volume-group: raid-vg
    lvcreate-options:
      - --type=raid1
```

| Name             | Type                     | Default                  | Description                         |
| ---------------- | ------------------------ | ------------------------ | ----------------------------------- |
| `socket-name`    | string                   | `/run/topolvm/lvmd.sock` | Unix domain socket endpoint of gRPC |
| `device-classes` | `map[string]DeviceClass` | -                        | The device-class settings           |

The device-class settings can be specified in the following fields:

| Name               | Type     | Default | Description                                                                        |
| ------------------ | -------- | ------- | ---------------------------------------------------------------------------------- |
| `name`             | string   | -       | The name of a device-class.                                                        |
| `volume-group`     | string   | -       | The group where this device-class creates the logical volumes.                     |
| `spare-gb`         | uint64   | `10`    | Storage capacity in GiB to be spared.                                              |
| `default`          | bool     | `false` | A flag to indicate that this device-class is used by default.                      |
| `stripe`           | uint     | -       | The number of stripes in the logical volume.                                       |
| `stripe-size`      | string   | -       | The amount of data that is written to one device before moving to the next device. |
| `lvcreate-options` | []string | -       | Extra arguments to pass to `lvcreate`, e.g. `["--type=raid1"]`.                    |

> [!NOTE]
> Striping can be configured both using the dedicated options (`stripe` and `stripe-size`) and `lvcreate-options`. Either one can be used but not together since this would lead to duplicate arguments to `lvcreate`. This means that you should never set `lvcreate-options: ["--stripes=n"]` and `stripe: n` at the same time. It is fine to use both as long as `lvcreate-options` are not used for striping:
> ```
> stripe: 2
> lvcreate-options: ["--mirrors=1"]
> ```

> [!NOTE]
> After changing the configuration file, you need to restart LVMd to reflect this change. If LVMd is deployed as a DaemonSet, pod restart is needed after changing the corresponding ConfigMap. If you want to restart LVMd automatically after changing configuration, please use 3rd party tools like [Reloader](https://github.com/stakater/Reloader).

## Spare Capacity

LVMd subtracts a certain amount from the free space of a volume group before
reporting the free space of the volume group.

The default spare capacity is 10 GiB.  This can be changed with `--spare` command-line flag.

## Notes for Operators

- **Run one lvmd per node.** This lvmd waits for any other lvmd of its socket to exit before it
  starts (see above), but an older lvmd does not, and two lvmd processes on one volume group do not
  see each other's changes in progress. While lvmd on a node is older than this one, or is being
  replaced by an older one, run only one lvmd Pod on that node at a time: replace lvmd by changing
  the image of its DaemonSet, without surge, rather than by starting a second DaemonSet next to it.
- **The name shape `<name>.creating-<16 hexadecimal digits>` is lvmd's.** lvmd removes any LV named
  so in the volume group of a thin device class, in any of its pools, when it starts and while it
  runs. Do not give other LVs such names.
- **Tools that look for orphaned LVs** should report LVs of that shape apart from other orphans: they
  are snapshots and clones being built, or builds whose clean-up failed, which lvmd removes within
  about ten minutes or when it starts again. One that survives a restart of lvmd is a bug. An
  inactive LV that has a LogicalVolume's name is a snapshot or clone whose activation did not happen
  yet; topolvm-node has lvmd activate it.
- **A custom `lvm-command-prefix` must enter the host's IPC namespace**, as the default `nsenter`
  prefix does with `-i`. LVM commands that create, activate or rename active devices wait for udev
  on a semaphore in that namespace, and could wait for ever outside it.

## API Specification

[See here.](./lvmd-protocol.md)

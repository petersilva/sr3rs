# Usage

sr4p is meant to be a drop in replacement for the sr3, the sarracenia implementation, written in Python.
main documentation for the original is at https://metpx.github.io/sarracenia/

Behaviours and options defined over there should, in general, work the same in sr4p.
We have ported all available regression tests over to the rust version, so everything that has a test
in the original works correctly in the rust implementation.

But there are likely gaps, and it hasn't been used enough in practice, so expect some features to be missing.
Please Report any such gaps you find. Such gaps are not hard to fix, just hard to find. Once identified a test is developed, and
the gap will be permanently addressed. As an example, I noticed that passing messages with the *arbitrary* identity algorithm
was not correctly passed between v02 and v03 postformat messages. There is nothing in all the flow and unit tests that
covered that functionality, however once the gap was identified, it was easily addressed.


Differences from sr3 (the Python implementation):

 * when ln -sf occurs, in the rust library, a single message is created coalescing the two separate events
   generated at the file system level. the C-library transmits the two events created independently and thus
   has some potential vulnerability to re-ordering.

 * All components defaults in \<component\>/default.inc so they are user visible, and can be changed by the user.
   This means we can be a bit more opinionated about defaults, since users can change them if they disagree.
   in Python they are built-in.

   * Default *reject .*\.tmp$ is included as component default for post, poll and watch components.
     So flows automatically use that file transfer completion scheme.

 * poll:
   * Default *sleep* setting (which sets the polling scheduled\_interval) is 5 seconds. In sr3, it is 0.1 seconds.
   * Default includes *reject .*\.tmp$* (which you can see in poll/default.inc.) In Python, you have to add that yourself.

 * watch:
   * will create hardlinks events when appropriate, where the python version will just generate a regular file event.

 * cpost, and cpump do not call the c version, but are aliases for the built-in rust post.
   They are present so tests and legacy configurations work unchanged, but use of the components is deprecated.

  * mqtt: new settings replace the (mosquitto broker specific, and therfore non-standard) max\_inflight\_messages setting
    used in the python implementation.

     * messageCountInFlightReceiveMax: used to specify the amount of messages to allow to be inflight without
       stalling transits. If this number is too low, messages may be lost. Too high, waste of resources.
       sr4p will produce warnings when it is getting too full.
       This MQTTv5 standard setting establishes the *receive_maximum* setting for consuming flows.
     * mqttMessageMaxBytes: maximum inbound MQTT packet size in bytes (default 1MiB). Increase it
       when large block manifests exceed the limit.


# Grouped configurations

The traditional layout, with component directories directly under `~/.config/sr4p/`,
is the implicit `default` group and remains compatible with Python `sr3`.

Rust `sr4p` also supports named and nested groups. Put the group directories before
the component directory:

```text
~/.config/sr4p/
├── subscribe/
│   └── public_feed.conf
└── hpc_mirroring/
    ├── sarra/
    │   └── download.conf
    └── small/
        └── shovel/
            └── transfer.conf
```

The nested config belongs to group `hpc_mirroring/small`. Group paths can be used
to select every config in that group and its subgroups:

```sh
sr4p start hpc_mirroring
sr4p status hpc_mirroring/small
sr4p stop hpc_mirroring/small
```

The status table keeps its existing columns and separates groups with headings.
Per-flow cache/state files are also stored under the group path. Python `sr3`
continues to use the default group; named groups are an `sr4p` extension.

# The GUI

The GUI is unique to Sarracenia Purpurea. Invoke it with:

```

  sr3rs\_ui

```

Below is a sample snapshot (taken of v0.1.1) of what the GUI looks like: 

* There are nodes representing the currently installed configuration (under ~/.config/sr4p)
* All nodes can be dragged around the canvas for aesthetic/readbility reasons.
* groups can be selected and dragged as a group
* Nodes
   * rhomboids represent exchanges that are published to.
   * cylinders represent storage (where files are written and read.)
   * rectangles are configurations that can be right clicked on to
   * circles represent external brokers.

* Configuration Colours:
   * yellow -- interactive.
   * gray -- stopped or inactive.
   * green -- running
   * lighter green -- wVip
* blue -- stopped
* purple -- exchanges.

* Secondary/Right-Click Configuration actions
   * Edit - brings up the configuration file to allow editing.
   * Show - shows the resolved configuration, as well as the log file.
   * Start/Stop/Enable/Disable - same functions as in sr4p cli.

![GUI snapshot](../../gui_snapshot.png)



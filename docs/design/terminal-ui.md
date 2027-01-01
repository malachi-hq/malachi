# The terminal interface, screen by screen

What `malachi-tui` shows, drawn before it was written. Section 8 of [the operator interfaces](operator-interfaces.md)
says why the terminal interface is the way it is; this page says what is where. The names, nodes and numbers are
invented, and most of the empty rows at the end of the body are left out.

## The frame

- **Header**, one line: the cluster, the section and what is open in it, how the live view stands, and who is signed in.
- **Body**: the figures of the screen, its views when it has more than one, and its panels.
- **Footer**, two lines: the keys that do something here, then how old the data is and how many nodes answered.
- **Section menu**, only from 120 columns on: 14 columns at the left, with each section's number key.

The rules every screen keeps:

- A colour only ever tells a state, and next to it there is always the state's shape and its word.
- What was not measured says so. It is never a zero.
- `▸` marks the row the keys act on, which is also drawn in reverse.
- Opening a row fills the body with it, at every width, and `esc` goes back to the list where it was.
- A narrow terminal leaves out whole columns, never half of one. What a list leaves out is in what the row opens.
- Ranges, Segments and Records are about one topic. The three share it, and `t` changes it.
- Columns keep together at the left. In a wide terminal the room left over stays at the right, not between a name and
  its number.
- The number at the corner of a panel is how many rows there are in all.

How the live view stands, in the header:

| Header | What it says | Moves |
|---|---|---|
| `● live` | The node takes reads and writes. | The shape goes strong and dim, a second each. |
| `✗ down` | The node does not take both. The footer says which check failed. | No |
| `◌ connecting`, `▼ reconnecting`, `✗ disconnected` | There is no stream, so nobody knows how the node is. | No |
| `◆ paused` | Stopped with `p`. | No |

The word never moves, and the shape changes on the second the screen already draws on, so it costs no extra clock.

```text
 malachi  prod-1  1 Overview                                ✗ down  ana (admin)
```

```text
 1-0 section  p pause  r refresh  : command  ? help  q quit
 Down, writes: this node cannot reach a quorum of part of the control plane.
```

Everything has a key. A click does what a key does: on a section, a view, a row (once to select it, once more to open
it), a column's name (to sort by it), a choice of a form, or a key of the footer. The wheel moves through the list under
the pointer.

## Login

With a browser on the same machine:

```text
 malachi  http://node-1:4041                                     Terminal login

 Approve this terminal in the browser. If it did not open, open this address:

http://node-1:4041/authorize-cli?challenge=E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJS
stw-cM&state=dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk&port=53122

 ◌ Waiting for the browser. 4:41 left.

 On another machine, or over SSH, press c to paste a code instead.

 c paste a code  q quit
```

The address starts at the first column and has no border around it, so it can be selected and copied whole.

Over SSH, in a container, or after `c`:

```text
 malachi  http://node-1:4041                                     Terminal login

 Open this address in a browser that reaches the same node:

http://node-1:4041/authorize-cli?challenge=E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJS
stw-cM&state=dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk

 Code  ••••••••••••••••••••••__________________________________________

 The page shows the code after you approve. It works once, for 120 seconds.

 Paste it only in the terminal you started. Never send it to anyone, whoever
 asks for it.

 enter sign in  esc quit
```

The terminal can then read and change everything the account that approved it can, and the page says so before the
approval. It cannot approve another terminal.

## 1 Overview

```text
 malachi  prod-1  1 Overview                                ● live  ana (admin)
 Nodes alive 2/3 ✗ a node is not alive   Topics 13   Active ranges 48/61
 Sealed bytes 75.1 GB   Produced 12,480 records/s   Consumed 11,902 records/s
┌ Throughput ────────────────────────────────────────────────────── last 5 min ┐
│ Produced ▄▅▆▆▆▆▆▆▆▅▅▅▅▅▆▆▆▆▆▆▆▅▄▄▃▃▃▃▃▃▃▄▄▄▄▃▃▃▃▃▃▃▃▄▅▅▆▆  12,480 records/s  │
│ Consumed ▆▆▆▆▆▆▆▅▅▅▅▅▆▆▆▆▆▆▅▅▄▄▃▃▃▃▃▃▃▄▄▄▄▃▃▃▃▃▃▃▄▄▅▅▆▆▆▆  11,902 records/s  │
└──────────────────────────────────────────────────────────────────────────────┘
┌ Sealed bytes by topic ──────────────┐ ┌ Signals ─────────────────────────────┐
│ orders    ████████████████  41.2 GB │ │ ✗ error    A range does not acce…  1 │
│ clicks    ███████           18.0 GB │ │ ◆ warning  A segment has fewer c…  3 │
│ payments  ███                9.6 GB │ │                                      │
│ audit     █                  4.1 GB │ │ Not measured: 1.                     │
└─────────────────────────────────────┘ └──────────────────────────────────────┘
┌ Nodes now ───────────────────────────────────────────────────────────────────┐
│   Node               Run queue        Memory     flush p50     flush p99     │
│ ▸ malachi@node-1             0       1.02 GB       1.10 ms       4.21 ms     │
│   malachi@node-2             1       0.98 GB       1.08 ms       4.05 ms     │
│   malachi@node-3  not measured  not measured  not measured  not measured     │
└──────────────────────────────────────────────────────────────────────────────┘

 1-0 section  / filter  enter open  p pause  : command  ? help  q quit
 ● live, updated 1 s ago                                     2/3 nodes answered
```

```text
 malachi  prod-1  1 Overview                                                                                                                ● live  ana (admin)
▸1 Overview    Nodes alive 2/3 ✗ a node is not alive   Topics 13   Active ranges 48/61   Sealed bytes 75.1 GB   Produced 12,480 records/s
 2 Topics      Consumed 11,902 records/s
 3 Ranges     ┌ Throughput ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── last 5 min ┐
 4 Segments   │ Produced   ▂▃▄▄▃▃▂▁  ▁▁▂▃▄▄▄▃▂                        ▁▂▃▄▃▃▂▁   ▁▂▃▄▄▄▄▃▁                        ▂▃▃▃▃▂▁▁  ▁▂▃▄▄▅▄▃▂        12,480 records/s  │
 5 Consumers  │          ▆█████████████████████▆▄▃▂▁▁▂▂▃▄▄▄▄▃▂▁▁▁▁▂▃▅▇████████████████████▇▅▄▂▂▁▂▂▃▄▄▅▄▃▂▁▁  ▁▂▄▆█████████████████████▆▄▃▂▂                    │
 6 Records    │          ██████████████████████████████████████████████████████████████████████████████████████████████████████████████████                    │
 7 Cluster    │ Consumed ▂▄▄▄▄▃▂▁▁  ▁▂▃▃▄▃▃▁                        ▁▃▄▄▄▃▂▁▁  ▁▂▃▃▄▄▃▂▁                        ▂▃▄▄▃▂▂▁  ▁▁▂▃▄▄▄▃▂          11,902 records/s  │
 8 Signals    │          ████████████████████▆▄▂▁▁▁▁▂▃▄▄▄▄▃▃▂▁▁▁▂▄▆█████████████████████▇▅▃▂▁▁▁▂▃▄▄▄▄▄▃▂▁▁▁▂▃▅▆█████████████████████▆▄▃▂▁▁▂                    │
 9 Access     │          ██████████████████████████████████████████████████████████████████████████████████████████████████████████████████                    │
 0 Settings   └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
              ┌ Sealed bytes by topic ───────────────────────────────────────────────┐ ┌ Signals ──────────────────────────────────────────────────────────────┐
              │ orders    █████████████████████████████████████████████████  41.2 GB │ │ ✗ error    A range does not accept records                          1 │
              │ clicks    █████████████████████                              18.0 GB │ │ ◆ warning  A segment has fewer copies than it should                3 │
              │ payments  ███████████                                         9.6 GB │ │                                                                       │
              │ audit     ████                                                4.1 GB │ │ Not measured: 1. Nobody could say whether these are well.             │
              │ shipments █                                                   1.3 GB │ │                                                                       │
              │ refunds   █                                                   0.9 GB │ │                                                                       │
              └──────────────────────────────────────────────────────────────────────┘ └───────────────────────────────────────────────────────────────────────┘
              ┌ Nodes now ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
              │   Node               Processes     Run queue        Memory  Flushes since start     flush p50     flush p99    flush p999                      │
              │ ▸ malachi@node-1           812             0       1.02 GB            1,204,331       1.10 ms       4.21 ms       9.80 ms                      │
              │   malachi@node-2           798             1       0.98 GB            1,187,020       1.08 ms       4.05 ms       9.12 ms                      │
              │   malachi@node-3  not measured  not measured  not measured         not measured  not measured  not measured  not measured                      │
              └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 1-0 section  / filter  enter open  p pause  : command  ? help  q quit
 ● live, updated 1 s ago                                                                                                                     2/3 nodes answered
```

## 2 Topics

```text
 malachi  prod-1  2 Topics                                  ● live  ana (admin)
 [Topics]   Policies
 Topics 13   Active ranges 48/61   Sealed segments 702   Sealed bytes 75.1 GB
┌ Topics ────────────────────────────────────────────────────────────────── 13 ┐
│   Topic      State     Policy   Ranges active  Sealed bytes  Consumers       │
│ ▸ orders     ● active  gold             16/22       41.2 GB          4       │
│   clicks     ● active  global           12/14       18.0 GB          2       │
│   payments   ● active  gold               8/9        9.6 GB          3       │
│   audit      ● active  keep-7y            4/4        4.1 GB          1       │
│   shipments  ● active  global             4/6        1.3 GB          1       │
│   refunds    ● active  global             2/2        0.9 GB          1       │
└──────────────────────────────────────────────────────────────────────────────┘


 enter open  n send  v records  b policy  d delete  : command  ? help  q quit
 read 4 s ago                                                3/3 nodes answered
```

```text
 malachi  prod-1  2 Topics                                                                                                                  ● live  ana (admin)
 1 Overview    [Topics]   Policies
▸2 Topics      Topics 13   Active ranges 48/61   Sealed segments 702   Sealed bytes 75.1 GB
 3 Ranges     ┌ Topics ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── 13 ┐
 4 Segments   │   Topic      State     Policy   Ranges active  Segments sealed  Sealed bytes  Consumers  In too few domains                                    │
 5 Consumers  │ ▸ orders     ● active  gold             16/22          310/326       41.2 GB          4                   0                                    │
 6 Records    │   clicks     ● active  global           12/14          188/200       18.0 GB          2                   0                                    │
 7 Cluster    │   payments   ● active  gold               8/9           96/104        9.6 GB          3                   2                                    │
 8 Signals    │   audit      ● active  keep-7y            4/4            51/55        4.1 GB          1                   0                                    │
 9 Access     │   shipments  ● active  global             4/6            22/26        1.3 GB          1                   0                                    │
 0 Settings   │   refunds    ● active  global             2/2            11/13        0.9 GB          1        not measured                                    │
              └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘


 enter open  n send  v records  b policy  d delete  : command  ? help  q quit
 read 4 s ago                                                                                                                                3/3 nodes answered
```

The view `Policies` lists each policy and what it sets.

### A topic

```text
 malachi  prod-1  2 Topics › orders                         ● live  ana (admin)
 [Overview]   Ranges   Segments   Consumers   Policy
┌ orders ──────────────────────────────────────────────────────────────────────┐
│ State               ● active                                                 │
│ Policy              gold                                                     │
│ Keyspace            4,294,967,296                                            │
│ Ranges active       16/22                                                    │
│ Segments sealed     310/326                                                  │
│ Segment formats     batch 326, record 0                                      │
│ Sealed bytes        41.2 GB                                                  │
│ In too few domains  0                                                        │
└──────────────────────────────────────────────────────────────────────────────┘


 [ ] view  n send  v records  b policy  d delete  esc back  ? help  q quit
 read 4 s ago                                                3/3 nodes answered
```

```text
 malachi  prod-1  2 Topics › orders                                                                                                         ● live  ana (admin)
 1 Overview    [Overview]   Ranges   Segments   Consumers   Policy
▸2 Topics     ┌ orders ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
 3 Ranges     │ State               ● active                                Segments sealed     310/326                                                        │
 4 Segments   │ Policy              gold                                    Segment formats     batch 326, record 0                                            │
 5 Consumers  │ Keyspace            4,294,967,296                           Sealed bytes        41.2 GB                                                        │
 6 Records    │ Ranges active       16/22                                   In too few domains  0                                                              │
 7 Cluster    └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 8 Signals
 9 Access
 0 Settings



 [ ] view  n send  v records  b policy  d delete  esc back  ? help  q quit
 read 4 s ago                                                                                                                                3/3 nodes answered
```

The other views are the topic's ranges, segments and consumer groups, with the columns of their own sections, and the
policy in force: field, value, and where the value comes from.

### Acting on a topic

The keys act on the row `▸` marks, or on the topic that is open. The footer, the help and the palette offer only what
the account may do.

| Key | What it does | Needs |
|---|---|---|
| `n` | Send a record | the `editor` role, and `produce` on the topic |
| `v` | See its records | the `editor` role, and `consume` on the topic |
| `b` | Bind a policy | the `editor` role |
| `d` | Delete the topic | the `admin` role |

`n`, `b` and `d` open one dialog, the same for the three: the form, what the node says it would do, and how it ended.

```text
       ┌ Send a record to orders ───────────────────────────────────────┐
       │ Key      [Text] Base64  No key                                 │
       │          order-10_____________________________________________ │
       │                                                                │
       │ Value    [Text] Base64                                         │
       │          {                                                     │
       │            "id": 10,                                           │
       │            "total": 99.90                                      │
       │          }                                                     │
       │                                                                │
       │ Headers  [Text] Base64                                         │
       │          trace-id____________ 4bf92f3577b34da6________________ │
       │          + Add a header                                        │
       │                                                                │
       │                                         [Cancel]    Preview    │
       └────────────────────────────────────────────────────────────────┘

 tab field  ← → choice  enter new line, or the button  esc cancel
```

`enter` breaks the line in the value, and text pasted there keeps its lines and tabs. In a field of one line it goes on
to the next. A header with nothing in it is not sent, and `backspace` takes it out.

```text
       ┌ Send a record to orders ───────────────────────────────────────┐
       │ Goes to  range 3                                               │
       │ Key      8 B                                                   │
       │ Value    32 B                                                  │
       │ Headers  1, 24 B                                               │
       │ Expires  in 7 d, from the policy                               │
       │                                                                │
       │ Stored as soon as you send. It cannot be undone.               │
       │                                                                │
       │                                    Edit    [Cancel]    Send    │
       └────────────────────────────────────────────────────────────────┘
```

The preview stores nothing. Going back to edit it asks for a new one. `Cancel` is what `enter` does until another button
is chosen, so no single key sends or deletes.

```text
       ┌ Delete the topic orders ───────────────────────────────────────┐
       │ - Discards 48,210 records                                      │
       │ - Deletes 41.2 GB of sealed data                               │
       │ - Deletes 22 ranges                                            │
       │ - Deletes 2 consumer groups: billing, fraud                    │
       │                                                                │
       │ This cannot be undone.                                         │
       │                                                                │
       │ Type orders to confirm  ord____________                        │
       │                                                                │
       │                                          [Cancel]    Delete    │
       └────────────────────────────────────────────────────────────────┘
```

Binding a policy asks for the name too when the new policy discards records. Then, how it ended:

```text
       ┌ Send a record to orders ───────────────────────────────────────┐
       │ ● Sent to range 3                                              │
       │   Cursor 3.7fB9~c02                                            │
       │                                                                │
       │                                        [Close]    Open it      │
       └────────────────────────────────────────────────────────────────┘

       ┌ Send a record to orders ───────────────────────────────────────┐
       │ ◌ The record may have been stored                              │
       │   Look for it before sending it again: a second send could     │
       │   store it twice.                                              │
       │                                                                │
       │                                [Close]    Look in Records      │
       └────────────────────────────────────────────────────────────────┘
```

Nothing is ever sent twice on its own. Quitting while a change is on its way says first that nobody will see how it
ended, and `ctrl+c` again quits. When the session ends meanwhile, the dialog stays until the outcome is read.

## 3 Ranges

```text
 malachi  prod-1  3 Ranges                                  ● live  ana (admin)
 Topic orders   Ranges 22   Active ranges 16   Lineage depth 3
┌ Range lineage ─────────────────────────────────────────────────────────── 22 ┐
│   Range  State     Keys                                   Came from          │
│   0      ■ sealed  ████████████  0x00000000 … 0xffffffff  -                  │
│ ▸ ├ 1    ● active  ██████······  0x00000000 … 0x7fffffff  0                  │
│   └ 2    ■ sealed  ······██████  0x80000000 … 0xffffffff  0                  │
│     ├ 3  ● active  ······███···  0x80000000 … 0xbfffffff  2                  │
│     └ 4  ● active  ·········███  0xc0000000 … 0xffffffff  2                  │
│                                                                              │
│ A child range numbers its own records from zero. After a split, a position   │
│ read in the parent names the same record in its children; after a merge, a   │
│ position of either range is refused in the merged one.                       │
└──────────────────────────────────────────────────────────────────────────────┘

 1-0 section  t topic  / filter  s sort  : command  ? help  q quit
 read 4 s ago                                                3/3 nodes answered
```

```text
 malachi  prod-1  3 Ranges                                                                                                                  ● live  ana (admin)
 1 Overview    Topic orders   Ranges 22   Active ranges 16   Lineage depth 3
 2 Topics     ┌ Range lineage ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── 22 ┐
▸3 Ranges     │   Range  State     Keys                                               Came from  Became                                                        │
 4 Segments   │   0      ■ sealed  ████████████████████████  0x00000000 … 0xffffffff  -          1, 2                                                          │
 5 Consumers  │ ▸ ├ 1    ● active  ████████████············  0x00000000 … 0x7fffffff  0          -                                                             │
 6 Records    │   └ 2    ■ sealed  ············████████████  0x80000000 … 0xffffffff  0          3, 4                                                          │
 7 Cluster    │     ├ 3  ● active  ············██████······  0x80000000 … 0xbfffffff  2          -                                                             │
 8 Signals    │     └ 4  ● active  ··················██████  0xc0000000 … 0xffffffff  2          -                                                             │
 9 Access     │                                                                                                                                                │
 0 Settings   │ A child range numbers its own records from zero. After a split, a position read in the parent names the same record in its children; after a   │
              │ merge, a position of either range is refused in the merged one.                                                                                │
              └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘

 1-0 section  t topic  / filter  s sort  : command  ? help  q quit
 read 4 s ago                                                                                                                                3/3 nodes answered
```

## 4 Segments

```text
 malachi  prod-1  4 Segments                                ● live  ana (admin)
 Topic orders   Segments 326   Active segments 16   Under replicated 3
 With a damaged copy 1
┌ Segments ─────────────────────────────────────────────────────────────── 326 ┐
│   Segment  State         Records       Bytes  Copies  Primary                │
│ ▸ 4:18     ◌ unknown   1,048,576      128 MB     2/3  malachi@node-3         │
│   3:41     ● active   still open  still open     3/3  malachi@node-1         │
│   3:40     ✗ damaged   1,048,576      131 MB     2/3  malachi@node-2         │
│   3:39     ▼ behind    1,048,576      129 MB     2/3  malachi@node-2         │
│   3:38     ■ sealed    1,048,576      130 MB     3/3  malachi@node-1         │
└──────────────────────────────────────────────────────────────────────────────┘



 1-0 section  t topic  / filter  enter open  m more  : command  ? help
 read 4 s ago                                                3/3 nodes answered
```

```text
 malachi  prod-1  4 Segments                                                                                                                ● live  ana (admin)
 1 Overview    Topic orders   Segments 326   Active segments 16   Under replicated 3   With a damaged copy 1
 2 Topics     ┌ Segments ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── 326 ┐
 3 Ranges     │   Segment  State         Records       Bytes  Format  Copies  Primary         Opened                                                           │
▸4 Segments   │ ▸ 4:18     ◌ unknown   1,048,576      128 MB  batch      2/3  malachi@node-3  2026-12-28 12:00:00                                              │
 5 Consumers  │   3:41     ● active   still open  still open  batch      3/3  malachi@node-1  2026-12-28 11:58:12                                              │
 6 Records    │   3:40     ✗ damaged   1,048,576      131 MB  batch      2/3  malachi@node-2  2026-12-28 11:21:40                                              │
 7 Cluster    │   3:39     ▼ behind    1,048,576      129 MB  batch      2/3  malachi@node-2  2026-12-28 10:47:03                                              │
 8 Signals    │   3:38     ■ sealed    1,048,576      130 MB  batch      3/3  malachi@node-1  2026-12-28 10:12:55                                              │
 9 Access     └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 0 Settings



 1-0 section  t topic  / filter  enter open  m more  : command  ? help
 read 4 s ago                                                                                                                                3/3 nodes answered
```

A segment opens with its facts and a table of its copies: node, state, and whether it is the primary.

## 5 Consumers

```text
 malachi  prod-1  5 Consumers                               ● live  ana (admin)
 Consumers 11   With members 9   Without members 2
┌ Consumers ─────────────────────────────────────────────────────────────── 11 ┐
│   Consumer group  Topic      Members  Behind                                 │
│ ▸ billing         orders           3  ● reserved 1,204 behind                │
│   fraud           payments         2  ▼ extended ~88,310 behind              │
│   reports         orders           0  ✗ lost 1,204,331 behind                │
│   search-index    clicks           4  ● reserved 0 behind                    │
│   warehouse       shipments        1  no position yet                        │
└──────────────────────────────────────────────────────────────────────────────┘




 1-0 section  / filter  enter open  s sort  : command  ? help  q quit
 read 4 s ago                                                3/3 nodes answered
```

```text
 malachi  prod-1  5 Consumers                                                                                                               ● live  ana (admin)
 1 Overview    Consumers 11   With members 9   Without members 2
 2 Topics     ┌ Consumers ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── 11 ┐
 3 Ranges     │   Consumer group  Topic      Members  Committed ranges  Generation  Behind                                                                     │
 4 Segments   │ ▸ billing         orders           3                16          41  ● reserved 1,204 behind                                                    │
▸5 Consumers  │   fraud           payments         2                 8          12  ▼ extended ~88,310 behind                                                  │
 6 Records    │   reports         orders           0                16           7  ✗ lost 1,204,331 behind                                                    │
 7 Cluster    │   search-index    clicks           4                12         118  ● reserved 0 behind                                                        │
 8 Signals    │   warehouse       shipments        1                 0           1  no position yet                                                            │
 9 Access     └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 0 Settings



 1-0 section  / filter  enter open  s sort  : command  ? help  q quit
 read 4 s ago                                                                                                                                3/3 nodes answered
```

How far behind a group is costs a request for each row, so only the rows in view ask, four at a time.

### A consumer group

```text
 malachi  prod-1  5 Consumers › reports                     ● live  ana (admin)
┌ reports on orders ───────────────────────────────────────────────────────────┐
│ Coordinator   malachi@node-1                                                 │
│ Generation    7                                                              │
│ Last commit   2 min ago                                                      │
└──────────────────────────────────────────────────────────────────────────────┘
┌ Positions ───────────────────────────────────────────────────────────────────┐
│   Range  Cursor      Headroom            Records         Bytes      Time lag │
│ ▸     1  1.8kQ2~a41  ● reserved            4,310        1.2 MB         3.1 s │
│       3  3.7fB9~c02  ✗ lost purged     1,200,021       ~310 MB           2 h │
│       4  start       ◌ unknown      not measured  not measured  not measured │
│                                                                              │
│ Headroom is what stands between the unread data and retention.               │
│ ~ marks an estimate.                                                         │
└──────────────────────────────────────────────────────────────────────────────┘
┌ Members ─────────────────────────────────────────────────────────────────────┐
│ Nobody is in this group now                                                  │
└──────────────────────────────────────────────────────────────────────────────┘

 1-0 section  tab panel  enter records from here  esc back  ? help
 read 4 s ago                                                3/3 nodes answered
```

```text
 malachi  prod-1  5 Consumers › reports                                                                                                     ● live  ana (admin)
 1 Overview   ┌ reports on orders ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
 2 Topics     │ Coordinator   malachi@node-1   Generation    7   Last commit   2 min ago                                                                       │
 3 Ranges     └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 4 Segments   ┌ Positions ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
▸5 Consumers  │   Range  Cursor      Headroom       Records behind  Bytes behind      Time lag                                                                 │
 6 Records    │ ▸     1  1.8kQ2~a41  ● reserved              4,310        1.2 MB         3.1 s                                                                 │
 7 Cluster    │       3  3.7fB9~c02  ✗ lost purged       1,200,021       ~310 MB           2 h                                                                 │
 8 Signals    │       4  start       ◌ unknown        not measured  not measured  not measured                                                                 │
 9 Access     │                                                                                                                                                │
 0 Settings   │ Headroom is what stands between the unread data and retention. ~ marks an estimate.                                                            │
              └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
              ┌ Members ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
              │ Nobody is in this group now                                                                                                                    │
              └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘

 1-0 section  tab panel  enter records from here  esc back  ? help
 read 4 s ago                                                                                                                                3/3 nodes answered
```

`enter` on a position fills the form of Records with its cursor. It does not search yet.

## 6 Records

Nothing is read until the operator asks: each search is written to the audit log.

```text
 malachi  prod-1  6 Records                                 ● live  ana (admin)
 Topic orders
┌ Find records ──────────────────────────────────────────────── enter searches ┐
│ Start  [Latest] Earliest  At a time  At a cursor  After a cursor             │
│ Match  [Exact key] Key prefix    Key    order-10__________________           │
│ Written as  [Text] Base64        Range  [every range]   Limit 50 [100] 500   │
└──────────────────────────────────────────────────────────────────────────────┘
┌ Results ──────────────────────────────────────────────────────────────── 100 ┐
│ ◆ Stopped at the limit   Matching 100   Scanned 48,210   Consumed 12.4 MB    │
│ Elapsed 0.41 s   x next records                                              │
│                                                                              │
│   Key       Written   Range    Size  Value                                   │
│ ▸ order-10  12:04:31      3   412 B  {"id":10,"total":99.90,"currency":"BRL… │
│   order-10  12:04:29      3   398 B  {"id":10,"total":99.90,"currency":"BRL… │
│   ┄ Records missing from range 3  removed by retention  1,204 records ┄      │
│   no key    11:58:02      4  2.1 KB  00 9f 92 96 ff 10                       │
│   order-10  11:57:40      4  1.4 MB  too large to show                       │
└──────────────────────────────────────────────────────────────────────────────┘

 tab field  enter search or open  x stop or next  w save value  ? help
 Looking at records never moves a consumer group.
```

```text
 malachi  prod-1  6 Records                                                                                                                 ● live  ana (admin)
 1 Overview    Topic orders
 2 Topics     ┌ Find records ────────────────────────────────────────────────────────────────────────────────────────────────────────────────── enter searches ┐
 3 Ranges     │ Start  [Latest] Earliest  At a time  At a cursor  After a cursor                                                                               │
 4 Segments   │ Match  [Exact key] Key prefix    Key  order-10__________________    Written as  [Text] Base64    Range  [every range]    Limit  50 [100] 500   │
 5 Consumers  └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
▸6 Records    ┌ Results ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── 100 ┐
 7 Cluster    │ ◆ Stopped at the limit   Matching 100   Scanned 48,210   Consumed 12.4 MB   Elapsed 0.41 s   x next records                                    │
 8 Signals    │                                                                                                                                                │
 9 Access     │   Key       Written       Range    Size  Value                                     Cursor                                                      │
 0 Settings   │ ▸ order-10  12:04:31.120      3   412 B  {"id":10,"total":99.90,"currency":"BRL"}  3.7fB9~c02                                                  │
              │   order-10  12:04:29.004      3   398 B  {"id":10,"total":99.90,"currency":"BRL"}  3.7fB8~b71                                                  │
              │   ┄ Records missing from range 3  removed by retention  1,204 records ┄                                                                        │
              │   no key    11:58:02.551      4  2.1 KB  00 9f 92 96 ff 10                         4.1aA0~0f3                                                  │
              │   order-10  11:57:40.009      4  1.4 MB  too large to show                         4.19zz~a10                                                  │
              └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘

 tab field  enter search or open  x stop or next  w save value  ? help
 Looking at records never moves a consumer group.
```

### A record

```text
 malachi  prod-1  6 Records › orders › 3.7fB9~c02           ● live  ana (admin)
┌ Record of orders ────────────────────────────────────────────────────────────┐
│ Written  2026-12-28 12:04:31.120 UTC   Range  3   Size  412 B                │
│ Cursor   3.7fB9~c02                                                          │
└──────────────────────────────────────────────────────────────────────────────┘
┌ Key ───────────────────────────────────────────────────────────── [Text] Hex ┐
│ order-10                                                                     │
└──────────────────────────────────────────────────────────────────────────────┘
┌ Value ────────────────────────────────────────────────────── Text [JSON] Hex ┐
│ {                                                                            │
│   "id": 10,                                                                  │
│   "total": 99.90,                                                            │
│   "currency": "BRL",                                                         │
│   "items": 3                                                                 │
│ }                                                                            │
└──────────────────────────────────────────────────────────────────────────────┘
┌ Headers ─────────────────────────────────────────────────────────────────────┐
│   Name      Value                                                            │
│ ▸ trace-id  4bf92f3577b34da6                                                 │
└──────────────────────────────────────────────────────────────────────────────┘

 [ ] form  tab panel  y copy  w save value  esc back  : command  ? help  q quit
 Each read is written to the audit log.
```

```text
 malachi  prod-1  6 Records › orders › 3.7fB9~c02                                                                                           ● live  ana (admin)
 1 Overview   ┌ Record of orders ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
 2 Topics     │ Written  2026-12-28 12:04:31.120 UTC   Range  3   Size  412 B   Cursor  3.7fB9~c02                                                             │
 3 Ranges     └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 4 Segments   ┌ Key ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── [Text] Hex ┐
 5 Consumers  │ order-10                                                                                                                                       │
▸6 Records    └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 7 Cluster    ┌ Value ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── Text [JSON] Hex ┐
 8 Signals    │ {                                                                                                                                              │
 9 Access     │   "id": 10,                                                                                                                                    │
 0 Settings   │   "total": 99.90,                                                                                                                              │
              │   "currency": "BRL",                                                                                                                           │
              │   "items": 3                                                                                                                                   │
              │ }                                                                                                                                              │
              └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
              ┌ Headers ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
              │   Name      Value                                                                                                                              │
              │ ▸ trace-id  4bf92f3577b34da6                                                                                                                   │
              └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘

 [ ] form  tab panel  y copy  w save value  esc back  : command  ? help  q quit
 Each read is written to the audit log.
```

`w` asks for a file name and writes the whole value to a new file. It never replaces a file.

`y` copies the panel in focus, whole and in the form shown: the key, the value, or the header `▸` marks. The terminal
does the copying, and it does not say whether it did:

```text
 Sent the value to the terminal's clipboard, 412 B. Not there? w saves it.
```

Above 74,994 bytes nothing is sent, since many terminals would drop it:

```text
 The value is too large to copy, 1.4 MB. w saves it to a file.
```

## 7 Cluster

```text
 malachi  prod-1  7 Cluster                                 ● live  ana (admin)
 [Nodes]   State machines   Compatibility   Ring   Producers
 Nodes alive 2/3   Releases running 2 ◆ an upgrade is under way
 Control plane sharded
┌ Nodes ──────────────────────────────────────────────────────────────────── 3 ┐
│   Node            State                  Release             Uptime          │
│ ▸ malachi@node-1  ● alive                0.30.0                12 d          │
│   malachi@node-2  ● alive                0.29.1                41 d          │
│   malachi@node-3  ✗ dead did not answer  not measured  not measured          │
└──────────────────────────────────────────────────────────────────────────────┘




 1-0 section  [ ] view  / filter  s sort  : command  ? help  q quit
 read 4 s ago                                                2/3 nodes answered
```

```text
 malachi  prod-1  7 Cluster                                                                                                                 ● live  ana (admin)
 1 Overview    [Nodes]   State machines   Compatibility   Ring   Producers
 2 Topics      Nodes alive 2/3   Releases running 2 ◆ an upgrade is under way   Control plane sharded
 3 Ranges     ┌ Nodes ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── 3 ┐
 4 Segments   │   Node            State                  Release             Uptime  Attributes  Advertised address  Storage format                            │
 5 Consumers  │ ▸ malachi@node-1  ● alive                0.30.0                12 d  rack=r1     10.0.0.1:4040       v3 · 0.30.0                               │
 6 Records    │   malachi@node-2  ● alive                0.29.1                41 d  rack=r2     10.0.0.2:4040       v3 · 0.29.1                               │
▸7 Cluster    │   malachi@node-3  ✗ dead did not answer  not measured  not measured  rack=r3     10.0.0.3:4040       not measured                              │
 8 Signals    └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 9 Access
 0 Settings



 1-0 section  [ ] view  / filter  s sort  : command  ? help  q quit
 read 4 s ago                                                                                                                                2/3 nodes answered
```

| View | What it shows |
|---|---|
| State machines | Each machine with its effective and supported versions, its state, and the nodes that hold a copy |
| Compatibility | The rollback floor, the segments of each format, and the feature flags |
| Ring | The ring and the lease, as facts, and the vnodes |
| Producers | The open producer streams; one opens with its window, what is in flight and its sequences |

## 8 Signals

```text
 malachi  prod-1  8 Signals                                 ● live  ana (admin)
 Errors firing 1   Warnings firing 1   not measured 1   Well 11
┌ Signals ───────────────────────────────────────────────────────────────── 14 ┐
│   Signal                                      State                  Count   │
│ ▸ A range does not accept records             ✗ error                    1   │
│   A segment has fewer copies than it should   ◆ warning                  3   │
│   A consumer group lost records to retention  ◌ not measured  not measured   │
│   Retention is not running                    ● ok                       0   │
│   A split is behind the load                  ● ok                       0   │
│                                                                              │
│ Counters are judged over 5 min.                                              │
└──────────────────────────────────────────────────────────────────────────────┘


 1-0 section  / filter  enter go there  : command  ? help  q quit
 read 4 s ago                                                3/3 nodes answered
```

```text
 malachi  prod-1  8 Signals                                                                                                                 ● live  ana (admin)
 1 Overview    Errors firing 1   Warnings firing 1   not measured 1   Well 11
 2 Topics     ┌ Signals ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── 14 ┐
 3 Ranges     │   Signal                                      State                  Count  Where                       Actions                                │
 4 Segments   │ ▸ A range does not accept records             ✗ error                    1  orders:4                    Open the ranges                        │
 5 Consumers  │   A segment has fewer copies than it should   ◆ warning                  3  orders:4:18 malachi@node-3  Open the segments                      │
 6 Records    │   A consumer group lost records to retention  ◌ not measured  not measured                              Open the consumers                     │
 7 Cluster    │   Retention is not running                    ● ok                       0                                                                     │
▸8 Signals    │   A split is behind the load                  ● ok                       0                                                                     │
 9 Access     │                                                                                                                                                │
 0 Settings   │ Counters are judged over 5 min.                                                                                                                │
              └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘


 1-0 section  / filter  enter go there  : command  ? help  q quit
 read 4 s ago                                                                                                                                3/3 nodes answered
```

`enter` goes to the section where the signal can be looked into, with its topic chosen.

## 9 Access

```text
 malachi  prod-1  9 Access                                  ● live  ana (admin)
 [Users]   Grants   Sessions   Lockouts
┌ Users ──────────────────────────────────────────────────────────────────── 3 ┐
│   User         Console role  Wire permissions       Grants                   │
│ ▸ ana          admin         admin produce consume       0                   │
│   billing-svc  -             consume                     2                   │
│   rui          viewer        -                           0                   │
└──────────────────────────────────────────────────────────────────────────────┘






 1-0 section  [ ] view  / filter  s sort  : command  ? help  q quit
 read 4 s ago                                                3/3 nodes answered
```

```text
 malachi  prod-1  9 Access                                                                                                                  ● live  ana (admin)
 1 Overview    [Users]   Grants   Sessions   Lockouts
 2 Topics     ┌ Users ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────── 3 ┐
 3 Ranges     │   User         Console role  Wire permissions       Grants  Created                                                                            │
 4 Segments   │ ▸ ana          admin         admin produce consume       0  2026-01-12 09:14:00                                                                │
 5 Consumers  │   billing-svc  -             consume                     2  2026-03-02 17:40:21                                                                │
 6 Records    │   rui          viewer        -                           0  2026-11-20 13:05:48                                                                │
 7 Cluster    └────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 8 Signals
▸9 Access
 0 Settings



 1-0 section  [ ] view  / filter  s sort  : command  ? help  q quit
 read 4 s ago                                                                                                                                3/3 nodes answered
```

The other views are the grants by topic, the open sessions, which say which ones are a terminal's, and the lockouts.
The terminal interface changes topics and nothing else, so it offers none of the actions the console has here.

## 0 Settings

```text
 malachi  prod-1  0 Settings                                ● live  ana (admin)
 [Appearance]   About   Keyboard
┌ Appearance ──────────────────────────────────────────────────────────────────┐
│ ▸ Theme        [auto] light  dark                                            │
│   Background   [terminal] painted                                            │
│   Color depth  [auto] truecolor 256 16 none                                  │
│   Shapes       nerd [unicode] ascii                                          │
│   Mouse        [on] off                                                      │
│   Language     [auto] English  Português                                     │
└──────────────────────────────────────────────────────────────────────────────┘



 tab next  ← → change  [ ] view  : command  ? help  q quit
 Kept in ~/.config/malachi/tui.json, without any secret.
```

```text
 malachi  prod-1  0 Settings                                                                                                                ● live  ana (admin)
 1 Overview   ┌ Appearance ──────────────────────────────────────────────────────────┐ ┌ Keyboard ─────────────────────────────────────────────────────────────┐
 2 Topics     │ ▸ Theme        [auto] light  dark                                    │ │ 1-9, 0   Sections                                                     │
 3 Ranges     │   Background   [terminal] painted                                    │ │ /        Filter the table                                             │
 4 Segments   │   Color depth  [auto] truecolor 256 16 none                          │ │ r        Read this screen again                                       │
 5 Consumers  │   Shapes       nerd [unicode] ascii                                  │ │ p        Pause or resume the live view                                │
 6 Records    │   Mouse        [on] off                                              │ │ [ ]      Previous view, next view                                     │
 7 Cluster    │   Language     [auto] English  Português                             │ │ t        Choose the topic                                             │
 8 Signals    │                                                                      │ │ s S      Sort by the next column, reverse                             │
 9 Access     └──────────────────────────────────────────────────────────────────────┘ │ m        Load more                                                    │
▸0 Settings   ┌ About ───────────────────────────────────────────────────────────────┐ │ x        Stop or continue the search                                  │
              │ Signed in as      ana                                                │ │ w        Save the value to a file                                     │
              │ Console role      admin                                              │ │ y        Copy the panel in focus                                      │
              │ Wire permissions  admin produce consume                              │ │ n        Send a record to the topic                                   │
              │ Times             UTC                                                │ │ v        See the topic's records                                      │
              │ Release           0.30.0 (malachi@node-1)                            │ │ b        Bind a policy to the topic                                   │
              │ malachi-tui       0.30.0                                             │ │ d        Delete the topic                                             │
              └──────────────────────────────────────────────────────────────────────┘ │ :        Commands                                                     │
                                                                                       │ ?        Help                                                         │
                                                                                       │ q        Quit                                                         │
                                                                                       └───────────────────────────────────────────────────────────────────────┘

 tab next  ← → change  : command  ? help  q quit
 Kept in ~/.config/malachi/tui.json, without any secret.
```

## Over any screen

The command palette, on `:`. It finds sections, topics, consumer groups and commands:

```text
          ┌ Go to ───────────────────────────────────────────────────┐
          │ : ord_                                                   │
          │ ▸ Topic            orders                                │
          │   Consumer group   order-export                          │
          │   Command          Reverse the order                  S  │
          └──────────────────────────────────────────────────────────┘
```

The help, on `?`, lists the keys that work on the screen under it.

What a panel says when it cannot show its data. The other panels stay as they are:

```text
┌ Access ──────────────────────────────────────────────────────────────────────┐
│ Requires the admin role                                                      │
│ Your account has the viewer role.                                            │
└──────────────────────────────────────────────────────────────────────────────┘

┌ Signals ─────────────────────────────────────────────────────────────────────┐
│ ✗ Could not load: Signals                                                    │
│ The cluster could not answer right now. Try again shortly.                   │
│ HTTP 503 · audit 01J9Z6                                          r try again │
└──────────────────────────────────────────────────────────────────────────────┘

┌ Topics ────────────────────────────────────────────────────────────────── 13 ┐
│ ◌ malachi@node-3 did not answer, so what it holds is missing here.           │
│   Topic          State      Policy   Ranges active  Sealed bytes  Consumers  │
│ ▸ orders         ● active   gold             16/22       41.2 GB          4  │
└──────────────────────────────────────────────────────────────────────────────┘

┌ Ranges ──────────────────────────────────────────────────────────────────────┐
│ No ranges                                                                    │
└──────────────────────────────────────────────────────────────────────────────┘

 malachi  prod-1  1 Overview                        ▼ reconnecting  ana (admin)
```

Below 60 columns or 16 rows, nothing is drawn but a request for a larger window.

## Shapes

| State | Unicode | ASCII |
|---|---|---|
| active | `●` | `o` |
| sealed | `■` | `#` |
| unknown | `◌` | `?` |
| behind | `▼` | `v` |
| fenced | `◆` | `+` |
| ahead | `▲` | `^` |
| blocked | `▬` | `=` |
| damaged | `✗` | `x` |

With `--glyphs ascii` the lines, the bars and the marks are ASCII too. Shapes from a Nerd Font are a third choice, off
unless asked for.

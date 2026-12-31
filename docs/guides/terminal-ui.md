# The terminal interface

`malachi-tui` is the web console in a terminal: the same ten sections, in the same order and under the same numbers,
for whoever reaches a node over SSH and has no browser there. It is one static binary for Linux, amd64 and arm64. It
needs neither Erlang nor any library on the host, and only an `https` address needs the certificates the host trusts.

It reads everything the web console does, and makes three changes to a topic: send a record, bind a policy and delete it.
Each shows first what the node says it would do, and [Operating topics](operating-topics.md) tells what each does. Reading records commits no consumer position.

## Getting it

**In the image.** Every image carries it:

```bash
docker exec -it malachi malachi-tui http://127.0.0.1:4041 --login-url http://localhost:4041
```

`--login-url` is the address at which *your browser* reaches the same node; the other one is how the container does. When
the node has TLS both are `https`: see [Over HTTPS](#over-https).

**From a release.** Each [release](https://github.com/malachi-hq/malachi/releases) has an archive for each architecture
and the digests of both:

```bash
VERSION=0.30.0
ARCH=$(uname -m)        # x86_64 or aarch64
BASE=https://github.com/malachi-hq/malachi/releases/download/v$VERSION
curl -fLO "$BASE/malachi-tui-$VERSION-$ARCH-linux-musl.tar.gz" -fLO "$BASE/SHA256SUMS"
sha256sum --check --ignore-missing SHA256SUMS
tar -xzf "malachi-tui-$VERSION-$ARCH-linux-musl.tar.gz"
sudo install "malachi-tui-$VERSION-$ARCH-linux-musl/malachi-tui" /usr/local/bin/
```

The archive also holds the licenses of everything the binary is built from.

**From source.** `make tui-build` leaves the binary under `tui/dist`. It compiles in a container, so the host needs
Docker and no Rust.

## Signing in

```bash
malachi-tui https://malachi-1.example.com
```

There is no password or token to give it, on the command line or anywhere else. The login is the web console's: you
approve the terminal in a browser where you are signed in, or sign in on the way.

- **On your own machine** the browser opens by itself, shows who is signing in and on which node, and asks for one
  click. It then hands a code to the program on a port of `127.0.0.1`.
- **Over SSH, in a container or without a display**, the program shows an address. Open it in any browser that reaches
  the node, approve, and paste the code the page shows. `--no-browser` asks for this, and `c` changes to it while the
  program waits for a browser.

A code works once, for 120 seconds, and only in the program that asked for it. Approve only a login you started
yourself, and never send a code to anyone.

The session lasts as long as one of the console (`MALACHI_SESSION_TIMEOUT_SEC`, an hour by default), has the console
role of whoever approved it, and can do everything that role can but approve another terminal. It lives in the program's memory, never in a file. Quitting
ends the session you are in. If the node cannot be told, the program says so as it leaves, and the session lasts there
until it expires. So does one that a login opened and lost the connection to, which the program may not know of. An
administrator sees each in Access like any other, and can revoke it.

**Point it at one node, not at a load balancer.** The code and the session live in the memory of one node, so the
program and the browser have to reach the same one. When the browser needs another address for it, pass that address as
`--login-url`.

**Plain HTTP** is accepted to this machine only. To another one the session would cross the network in the clear, so
the program refuses unless `--allow-plaintext` is given. Put the console behind TLS, or bring the port over SSH:

```bash
ssh -L 4041:127.0.0.1:4041 malachi-1.example.com     # then: malachi-tui http://localhost:4041
```

### Over HTTPS

It trusts the certificates the host trusts, and says so when it finds none. `--ca-file` adds the certificates of a PEM
file to them, for a node whose certificate comes from a CA of your own:

```bash
malachi-tui https://malachi-1.example.com:4041 --ca-file ca.crt
```

Nothing turns the check off. The address has to be a name the certificate carries, inside a container too: with
`--add-host malachi-1.example.com:127.0.0.1` on `docker run`, the program in the container reaches the node by that name.

```bash
docker exec -it malachi malachi-tui https://malachi-1.example.com:4041 --ca-file /certs/ca.crt
```

It ignores `HTTP_PROXY` and its relatives.

## Keys

Everything can be done from the keyboard. The bottom line shows the keys of the screen you are on, and `?` all of them.

| Key | What it does |
|---|---|
| `1` to `9`, `0` | Go to a section: Overview, Topics, Ranges, Segments, Consumers, Records, Cluster, Signals, Access, Settings |
| `[` `]`, or left and right | The view before and after, in a section that has more than one |
| `Tab`, `Shift+Tab` | The next and the previous panel or field |
| Up and down, or `k` `j` | Move by one row; `PgUp` and `PgDn` by a page, `g` and `G` to the ends |
| `Enter` | Open what is selected, or start the search in Records |
| `Esc` | Close the innermost thing that is open |
| `/` | Filter the list |
| `s`, `S` | Sort by the next column, and reverse the order |
| `m` | Read one more page of a list |
| `t` | Choose the topic, in the sections about one topic |
| `p`, `r` | Pause or resume the live view, and read the screen again |
| `x`, `w` | In Records: stop a search or go on with it, and save the value of a record |
| `y` | In an open record: copy the key, the value or the header in focus |
| `n`, `v` | On a topic, open or selected in the list: send a record to it, and see its records |
| `b`, `d` | On a topic: bind it to a policy, and delete it |
| `:` | Command palette: sections, topics, groups and every command by name |
| `?`, `q` | Help, and quit |

`y` copies all of what is in focus, in the form shown, and it reaches the clipboard of the machine you sit at even over
SSH. The program hands the text to the terminal (OSC 52), and a terminal does not say whether it took it: some do not
know how, others have it turned off, and in `tmux` it needs `set -g set-clipboard on`. Above 74,994 bytes it is not
sent. When it does not arrive, `w` saves the value to a file. What a producer wrote is copied as it is, line breaks
included, so look at it before you paste it into a shell: a line break there runs the line.

The keys the web console also has are the same ones there: both read them from one file.

**The mouse** is a shortcut to the same commands: click a section, a row, a column's title or a key on the bottom line,
and use the wheel in a list. While it is on, most terminals want `Shift` held to select text. `--no-mouse` leaves the
mouse to the terminal, and so does the command in the palette.

The window needs 60 columns and 16 rows. From 120 columns on, the sections are listed at the left.

## Colors and shapes

A state always has a word and a shape of its own, so nothing depends on color. The program finds out what the terminal
can show, and every guess can be overruled:

| Option | Values | |
|---|---|---|
| `--color` | `auto`, `truecolor`, `256`, `16`, `none` | `NO_COLOR`, when set and not empty, means `none` |
| `--theme` | `auto`, `light`, `dark` | `auto` asks the terminal for its background |
| `--background` | `terminal`, `painted` | `terminal` keeps the terminal's own background and its transparency |
| `--glyphs` | `unicode`, `nerd`, `ascii` | `nerd` needs a Nerd Font, version 3; `ascii` is for a font or a serial console without the rest |
| `--locale` | `auto`, `en_US`, `pt_BR` | |
| `--timezone` | a name of the time zone database, as in `America/Sao_Paulo` | `UTC` without it, whatever the host's own is |

An option holds for that run. What you choose in Settings (`0`), which has all of these but the time zone, is kept in `~/.config/malachi/tui.json`, or under
`$XDG_CONFIG_HOME`. That file has no address and no secret in it.

## What to expect of it

- **Only the section that is open asks the node for anything**, so leaving it on a wall costs what one browser tab
  does. Each one holds a live stream, and a user has 8 of those on a node
  (`MALACHI_CONSOLE_MAX_STREAMS_PER_USER`), shared with their browser tabs. Without one the header says
  `disconnected`, and the sections still work.
- **A search in Records never starts by itself.** It is audited, as in the web console, and needs the `editor` role and
  permission to consume the topic.
- **`Live` pulses** while the node takes reads and writes, and `Down` says what stopped. See
  [Live and Down](operating-topics.md#live-and-down).
- **A change is never sent twice.** When no answer settles whether it was applied, the dialog says so and offers to look.
- **A saved value** goes to a new file that only you can read. A file that exists is never overwritten.
- **What no node measured says so.** It is never shown as zero.
- **A panel that fails** says why and leaves the others alone. The bottom line says how many nodes answered.

## When it does not work

| What you see | Why |
|---|---|
| The code is refused | It is older than 120 seconds or was used, the browser session that approved it has ended, or the browser and the program reached different nodes |
| `plain HTTP reaches another machine in the clear` | See [Signing in](#signing-in) |
| `The certificate of the node is not trusted.` | It has expired, does not name the address you gave, or comes from a CA the host does not know: give that CA's file to `--ca-file` |
| The node does not answer at an `http` address | It may serve HTTPS alone, which every node with TLS does by default |
| `Nothing is served at this address.` and `HTTP 404` | The node runs with `MALACHI_CONSOLE_ENABLED=false`, which turns off the API this reads as well |
| Colors are wrong or missing | The terminal says less about itself than it can do, often inside `tmux` or `screen`. Try `--color 256` or `--color truecolor` |
| Boxes or question marks instead of shapes | The font lacks them: `--glyphs ascii` |
| The terminal is odd after the program was killed with `SIGKILL` | Nothing can clean up after that signal. Run `reset` |

How the screens are laid out is in [the design of the terminal interface](../design/terminal-ui.md), and the audit
entries of a terminal login are under [Authentication](authentication.md#signing-in-from-a-terminal).

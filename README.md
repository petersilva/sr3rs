# Sarracenia-Purpurea (MetPX-Sr4p)

The purple version of Sarracenia: PURP - Propagation Using Repeated Publication.
Sarracenia-Purpurea is a variety of the Sarracenia plant famous for it's deep 
vibrant purplish, almost rusty, hue. This project re-implements the metpx-sr3 
project implemented in Python as a starting point and starts over, building in 
rust with a lot of AI help. The idea is to get to parity first, and then add 
new features.

* For CLI, it copies the design and techniques of the python implementation.
   * replace *sr3 anything* by *sr4p anything* and it should do the same thing.
   * it uses the same configs, but under ~/.config/sr4p directory. Just copy and try them out.
   * state files are under ~/.cache/sr4p.

* what is implemented: 
   * Everything in the main sr3 package, except: AMQP-1.0, and wis postformat.  They will be ported over later.
   * Passes all the tests:
     * sr\_insects: static\_flow, flakey\_broker, restart\_flow, dynamic\_flow, partitioned\_flow, multi\_static\_flow
     * all the tests pass with both MQTT and AMQP-0.9
     * all the tests pass with AMD64 or ARM64.
   * Many of the configuration options that are implemented and do the same thing they do in python.
   * options that have not yet had use cases, are not implemented yet.
   * it is kind of essentialist... things needed to run certain use cases are implemented, but many options/details missing.
   * it should be able to run python flowcb plugins... but not really tested yet.  
   * Can write much quicker/faster/better rust plugins too, but then you have to add them to the rust package and build
     from source. Still thinking about how that should work.

* Rust version:
   * There is a GUI? really? there is!
   * There is a web ui too... it's the same as the GUI.
   * is completely async, using mature tokio crate.
   * was researched to be idiomatic rust, and use rust conventions.
     * internal vars do not use camel\_case for example.
   * improved directory tree walks:
     * properly 1 batch at a time... python walks the whole tree in one shot.
     * fileAgeMin implemented properly, ignoring files until old enough, then posting them.
     * detects hardlinks properly in looping cpost/post/walk.
   * there is a beautiful plugin architecture for rust plugins, but they need to be compiled in, so it´s kind of *built-in plugins*.
   * one of the built-in rust plugins is a plugin to run existing sr3 python flowcb plugins if it cannot find a rust one.
   * has little (no?) documentation yet.


* More Documentation:

  What little there is for now is here:  https://petersilva.github.io/Sarracenia-Purpurea

  Source is in the repo under docs/


## Getting Started


This should install compiled binaries in ~/.cargo/bin:

```shell

    git clone https://github.com/petersilva/Sarracenia-Purpurea sr4p
    cd sr4p
    cargo install --path="."
    cargo install --path="crates/sr4p-ui" --bin sr4p_ui
    cargo build --release -p sr4p-shim -p sr4p-post
    install -d "$HOME/.local/lib/sr4p"
    install -m 755 target/release/libsr4p_shim.so target/release/libsr4p_post.so "$HOME/.local/lib/sr4p"

   % git clone https://github.com/petersilva/Sarracenia-Purpurea.git sr4p
   % cd sr4p
   % install_path=`pwd`
   % cargo install --path=${install_path}
   % cargo install --path=crates/sr4p-ui --bin sr4p_ui

```
The main entry point is *sr4p*, but just like the python version, there is also *sr4p_post.*
when invoking cpost and cpump subscriptions, it treats them as components, but we didn't
bother with separate entry points, so configurations with with start|status|stop, but
there is no sr4p\_cpost (would be synonym of sr4p\_post anyways.)


### Native Graphical UI

If you are on linux or perhaps WSL, the local ui might work. to  try it out:

![A snapshot of the GUI with the static flow configurations](docs/gui_snapshot.png)

This is a view of the multi\_static\_flow from the sr\_insects repository, rendered
by version 0.1.1

```shell

   % git clone https://github.com/petersilva/Sarracenia-Purpurea.git sr4p
   % cd sr4p
   % cargo run -p sr4p-ui --bin sr4p_ui

```
That should start up the GUI, looking at the default location for the configuration tree: ~/.config/sr4p.
When it's running on the default configuration tree, it also looks at ~/.cache/sr4p, so you can do 
operations on configurations with the right click menu (edit|start|stop|enable|disable)


After that, entry points can be invoked in the shell with sr4p\_ui, or sr4p view.

Debian and RPM builds publish separate app, UI, posting-library, and libc-shim packages.
The posting package installs `libsr4p_post.so` and `sr4p_post.h` for C/C++
shims; its ABI is declared in
`crates/sr4p-post/include/sr4p_post.h`.
The preloadable Rust interposer is `libsr4p_shim.so` (Linux x86\_64/aarch64);
set `SR_POST_CONFIG` to a basename in `~/.config/sr4p/post` or a config-root-relative
group path such as `hpc_mirroring/small/post/shim_f63`, then add
the library to `LD_PRELOAD`.

Many deployments store the configuration tree for a cluster in a git repo, and editing happens
when it isn't in the normal place (eg. ~/sr\_config/ddsr ) so there is a  *configDir* option:

```

  % sr4p_ui --configDir=~/sr_config/ddsr


```
With the default `sr4p` backend, a non-standard configDir supports editing only.
Note that the configuration tree for the python and rust implementations are the same, so the
GUI can be used to browse python configuration trees as well.

In the GUI, one can move the nodes around, and the state file is stored under the configDir,
so a persistent arrangement of the boxes is kept. 

To manage a Python `sr3` installation instead of `sr4p`, launch the native UI directly with:

```
   % sr4p_ui --sr3
```

This uses `~/.config/sr3` by default, requires the Python `sr3` command on `PATH`, and uses it
for status, resolved-config display, and lifecycle actions. A custom local config tree can be
selected with `--configDir`. The `--sr3` switch is currently available on `sr4p_ui`; the
`sr4p view` wrapper does not forward it.



### To run the Web UI

It should work exactly the same as the native UI, but I mostly use the native one, so
bugs more likely to be seen here.

Note: there is no security on the web ui... so do this only where it is reasonably safe.

```shell

   # clone the source repo.
   % trunk build
   % cargo run webui --port=8080 --configTree=~/.config/sr4p

```

open a browser window for localhost:8080


## Shim Library Usage

Assuming metpx-sr4p is installed, in a shell:
Place an appropriate posting configuration file in: ~/.config/sr4p/post/your\_post.conf

export SR\_POST\_CONFIG="your\_post"

(or perhaps in ~/.config/sr4p/cpost/your\_post.conf... it should accept either, but might not.)
If libraries are not installed in a system area, for example by a debian package, then typically it is in ~/.local/lib/sr4p

export LD\_LIBRARY\_PATH="$HOME/.local/lib/sr4p${LD\_LIBRARY\_PATH:+:$LD\_LIBRARY\_PATH}"

then start up sub-processes and their calls should be intercepted and files written should be posted.


## Documentation

look under docs.  There are en and fr sub-dirs for the languages.
Just a place holder for now.

[ sr4p: [En](docs/en) [Fr](docs/fr) ]

only thing uptodate for now is hopefully: [status](docs/en/status.md)

All of the following documentation refers to the python version (to be gradually replaced:):

## English

[ [homepage (En)](https://metpx.github.io/sarracenia) ] [ `[(Fr) fr/](<https://metpx.github.io/sarracenia/fr>) ]

[ [Getting Started](https://metpx.github.io/sarracenia/How2Guides/subscriber.html>) ] [ [Source Guide](https://metpx.github.io/sarracenia/How2Guides/source.html>) ] 


MetPX-sr3 (Sarracenia v3) is a data duplication
or distribution pump that leverages
existing standard technologies (web
servers and Message queueing protocol
brokers) to achieve real-time message delivery
and end-to-end transparency in file transfers.
Data sources establish a directory structure
which is carried through any number of
intervening pumps until they arrive at a
client.

## Français

(docs/fr) ] [ [Un bon départ](https://metpx.github.io/sarracenia/fr/CommentFaire/subscriber.html>) ] [ [Guide de Source](https://metpx.github.io/sarracenia/fr/CommentFaire/source.html>) ]

MetPX-sr3 (Sarracenia v3) est un engin de copie et de
distribution de données qui utilise des
technologies standards (tel que les services
web et le courtier de messages AMQP) afin
d'effectuer des transferts de données en
temps réel tout en permettant une transparence
de bout en bout. Alors que chaque commutateur
Sundew est unique en soit, offrant des
configurations sur mesure et permutations de
données multiples, Sarracenia cherche à
maintenir l'intégrité de la structure des
données, tel que proposée et organisée par la
source jusqu'à destination.

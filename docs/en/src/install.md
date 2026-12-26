
# Installation

Installation procedures are, necessarily, completely different from sr3, as the rust build system
is quite different. There is a wide variety of installation methods available. The source depends
on rust >= 1.99, which is newer than the rustc included with ubuntu 26.04, and there are a 
few hundred dependencies which are impossible to get for older versions of the rust environment.
As a result, all the builds use rustup, which is a bit like venv for python, where the rust
environment is installed in the user account, and all the dependencies are downloaded
an build from source to build the packages, whether they put into debian packages
or just into ~/.cargo.

As a result, these methods are more likely to work on older operating systems.
We will be trying older ubuntu and redhat releases in the future.

## Debian packages 

The build produces three packages:

- `metpx-sr4p` — full CLI and standalone flow poster.
- `metpx-sr4p-post` — posting-only C ABI shared library and C header.
- `metpx-sr4p-shim` — the interposing/shim posting library that uses the post library.
- `metpx-sr4p-ui` — native configuration graphical UI.

## from Github

Download the required `.deb` files from the release. To install all components
from a local build, use:

```
sudo apt install ./metpx-sr4p*.deb
```

The posting packages install the C ABI library and its development files.
Link C/C++ applications with `-lsr4p_post`.

## local build


```

  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain none
  export PATH="$HOME/.cargo/bin:$PATH
  sudo apt-get install -y --no-install-recommends devscripts equivs
  sudo mk-build-deps --install --remove --tool "apt-get -y --no-install-recommends" debian/control

  git clone https://github.com/petersilva/Sarracenia-Purpurea sr4p
  cd sr4p
  debuild --prepend-path="$HOME/.cargo/bin" -us -uc -b

  dpkg -i ../metpx-sr4p*.deb

```

## RPM packages

RPM builds produce the corresponding three packages.


built on github.

   download the appropriate rpm file from github.

## local build 


```
    dnf install -y ca-certificates cmake curl gcc gcc-c++ git gzip libX11-devel libXcursor-devel libXext-devel \
        libXi-devel libXinerama-devel libXrandr-devel libxcb-devel libssh2-devel libxkbcommon-devel \
        libxkbcommon-x11-devel make mesa-libGL-devel nodejs openssl-devel pkgconf-pkg-config \
        python3-devel rpm-build tar wayland-devel zlib-devel

    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain none
    export PATH="$HOME/.cargo/bin:$PATH"
    rustup toolchain install 1.99.1 --profile minimal --no-self-update

    git clone https://github.com/petersilva/Sarracenia-Purpurea sr4p
    cd sr4p
    topdir="${RUNNER_TEMP}/rpmbuild"
    mkdir -p "$topdir"/{BUILD,BUILDROOT,RPMS,SOURCES,SPECS,SRPMS}

    git -c safe.directory="$GITHUB_WORKSPACE" archive --format=tar --prefix=metpx-sr4p-0.1.0/ HEAD | gzip -n > "$topdir/SOURCES/metpx-sr4p-0.1.0.tar.gz"
    cp packaging/rpm/metpx-sr4p.spec "$topdir/SPECS/"

    rpmbuild -bb --define "_topdir $topdir" "$topdir/SPECS/metpx-sr4p.spec"

```

## Source code


Obtain source, Compile and install the package.  Binaries will be in ~/.cargo/bin.  Need to adjust PATH to include it.

```
    git clone https://github.com/petersilva/Sarracenia-Purpurea sr4p
    cd sr4p
    cargo install --path="."
    cargo install --path="crates/sr4p-ui" --bin sr4p_ui
    cargo build --release -p sr4p-shim -p sr4p-post                                                                                                                                 
    install -d "$HOME/.local/lib/sr4p"                                                                                                                                               
    install -m 755 target/release/libsr4p_shim.so target/release/libsr4p_post.so "$HOME/.local/lib/sr4p"  
```

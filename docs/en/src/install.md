
# Installation

Installation procedures are, necessarily, completely different from sr3, as the rust build system
is quite different. There is a wide variety of installation methods available.

## Debian packages 


## from Github

   download the appropriate debian package file from github.

## local build


```

  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain none
  export PATH="$HOME/.cargo/bin:$PATH
  sudo apt-get install -y --no-install-recommends devscripts equivs
  sudo mk-build-deps --install --remove --tool "apt-get -y --no-install-recommends" debian/control

  git clone https://github.com/petersilva/sr3rs
  cd sr3rs
  debuild --prepend-path="$HOME/.cargo/bin" -us -uc -b

  dpkg -i ../metpx-sr3rs*.deb

```

## RPM packages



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

    git clone https://github.com/petersilva/sr3rs
    cd sr3rs
    topdir="${RUNNER_TEMP}/rpmbuild"
    mkdir -p "$topdir"/{BUILD,BUILDROOT,RPMS,SOURCES,SPECS,SRPMS}

    git -c safe.directory="$GITHUB_WORKSPACE" archive --format=tar --prefix=metpx-sr3rs-0.1.0/ HEAD | gzip -n > "$topdir/SOURCES/metpx-sr3rs-0.1.0.tar.gz"
    cp packaging/rpm/metpx-sr3rs.spec "$topdir/SPECS/"

    rpmbuild -bb --define "_topdir $topdir" "$topdir/SPECS/metpx-sr3rs.spec"

```

## Source code


Obtain source, Compile and install the package.  Binaries will be in ~/.cargo/bin.  Need to adjust PATH to include it.

```
    git clone https://github.com/petersilva/sr3rs
    cd sr3rs
    cargo install --path="." 

```

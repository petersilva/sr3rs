%global rust_toolchain 1.99.1

Name:           metpx-sr3rs
Version:        0.1.0
Release:        1%{?dist}
Summary:        Rust implementation of Sarracenia v3
License:        GPL-2.0-only
URL:            https://github.com/petersilva/sr3rs
Source0:        %{name}-%{version}.tar.gz

BuildRequires:  cmake
BuildRequires:  gcc
BuildRequires:  gcc-c++
BuildRequires:  libX11-devel
BuildRequires:  libXcursor-devel
BuildRequires:  libXext-devel
BuildRequires:  libXi-devel
BuildRequires:  libXinerama-devel
BuildRequires:  libXrandr-devel
BuildRequires:  libxcb-devel
BuildRequires:  libssh2-devel
BuildRequires:  libxkbcommon-devel
BuildRequires:  libxkbcommon-x11-devel
BuildRequires:  make
BuildRequires:  mesa-libGL-devel
BuildRequires:  openssl-devel
BuildRequires:  pkgconf-pkg-config
BuildRequires:  python3-devel
BuildRequires:  wayland-devel
BuildRequires:  zlib-devel

Requires:       python3
Recommends:     metpx-sr3rs-ui

%description
sr3rs publishes and consumes file-advertisement messages to distribute files
through configurable data flows. This package includes the full command-line
application and standalone flow poster.

%package post
Summary:        C ABI file-posting library for Sarracenia

%ifarch x86_64 aarch64
%package shim
Summary:        Rust libc interposition shim for Sarracenia
Requires:       metpx-sr3rs-post = %{version}-%{release}
%endif

%description post
Minimal AMQP/MQTT file-posting shared library for native applications and
libc-interposition shims. This package also provides the public C header.

%ifarch x86_64 aarch64
%description shim
Preloadable Rust shared library that announces selected file operations
through sr3rs. Configure with SR_POST_CONFIG and load with LD_PRELOAD.
%endif

%package ui
Summary:        Native configuration UI for Sarracenia
Requires:       metpx-sr3rs = %{version}-%{release}

%description ui
Standalone native graphical UI for viewing and editing Sarracenia
configurations.

%prep
%autosetup -n %{name}-%{version}

%build
rustup run %{rust_toolchain} cargo build --locked --release \
    -p sr3rs --bin sr3rs --bin sr3rs_post
rustup run %{rust_toolchain} cargo build --locked --release \
    -p sr3rs-ui --bin sr3rs_ui
rustup run %{rust_toolchain} cargo build --locked --release \
    -p sr3rs-post --lib
%ifarch x86_64 aarch64
rustup run %{rust_toolchain} cargo build --locked --release \
    -p sr3rs-shim --lib
%endif

%check
rustup run %{rust_toolchain} cargo test --locked --release --workspace --lib

%install
install -Dpm 0755 target/release/sr3rs \
    %{buildroot}%{_bindir}/sr3rs
install -Dpm 0755 target/release/sr3rs_post \
    %{buildroot}%{_bindir}/sr3rs_post
install -Dpm 0755 target/release/sr3rs_ui \
    %{buildroot}%{_bindir}/sr3rs_ui
install -Dpm 0755 target/release/libsr3rs_post.so \
    %{buildroot}%{_libdir}/libsr3rs_post.so.0
ln -s libsr3rs_post.so.0 %{buildroot}%{_libdir}/libsr3rs_post.so
install -Dpm 0644 crates/sr3rs-post/include/sr3rs_post.h \
    %{buildroot}%{_includedir}/sr3rs_post.h
%ifarch x86_64 aarch64
install -Dpm 0755 target/release/libsr3rs_shim.so \
    %{buildroot}%{_libdir}/libsr3rs_shim.so.0
ln -s libsr3rs_shim.so.0 %{buildroot}%{_libdir}/libsr3rs_shim.so
%endif

%files
%license LICENSE.txt
%doc README.md
%{_bindir}/sr3rs
%{_bindir}/sr3rs_post

%files post
%{_libdir}/libsr3rs_post.so.0
%{_libdir}/libsr3rs_post.so
%{_includedir}/sr3rs_post.h

%ifarch x86_64 aarch64
%files shim
%{_libdir}/libsr3rs_shim.so.0
%{_libdir}/libsr3rs_shim.so
%endif

%files ui
%{_bindir}/sr3rs_ui

%changelog
* Thu Dec 17 2026 Peter Silva <peter@bsqt.homeip.net> - 0.1.0-1
- Initial RPM packaging.

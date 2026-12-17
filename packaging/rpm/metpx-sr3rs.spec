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

%description
sr3rs publishes and consumes file-advertisement messages to distribute files
through configurable data flows. This package includes the command-line tools
and native configuration UI.

%prep
%autosetup -n %{name}-%{version}

%build
rustup run %{rust_toolchain} cargo build --locked --release \
    --bin sr3rs \
    --bin sr3rs_post \
    --bin sr3rs_ui

%check
rustup run %{rust_toolchain} cargo test --locked --release --lib

%install
install -Dpm 0755 target/release/sr3rs \
    %{buildroot}%{_bindir}/sr3rs
install -Dpm 0755 target/release/sr3rs_post \
    %{buildroot}%{_bindir}/sr3rs_post
install -Dpm 0755 target/release/sr3rs_ui \
    %{buildroot}%{_bindir}/sr3rs_ui

%files
%license LICENSE.txt
%doc README.md
%{_bindir}/sr3rs
%{_bindir}/sr3rs_post
%{_bindir}/sr3rs_ui

%changelog
* Thu Dec 17 2026 Peter Silva <peter@bsqt.homeip.net> - 0.1.0-1
- Initial Fedora RPM packaging.

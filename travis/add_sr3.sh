# Flow Test Add sr3
# given a test vm, add v03 versions on top, to be able to test them.

cd ${HOME}

# this branch has pclean python plugins with hardlink support.
git clone --branch sr3_tolerate_rust --single-branch https://github.com/metpx/metpx-sr3.git

pip install -U pip

pip install -e . --break-system-packages

# should install sr3 in ~/.local/bin/
# should have python modules available in ${HOME}/sr3

NovaPlus .deb Packaging Template
================================

How to use (summary):
1) Put your Laravel project into: opt/novaplus/laravel
2) Optionally replace opt/novaplus/calc_server.py with your Python file.
3) Build on Ubuntu with:  dpkg-deb --build novaplus_1.0.0
4) Install with:          sudo apt install ./novaplus_1.0.0.deb

Services:
- novaplus-laravel.service
- novaplus-python.service

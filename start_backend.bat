@echo off
cd /d %~dp0
if not defined HOST set HOST=127.0.0.1
python wsgi.py

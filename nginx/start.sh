#!/usr/bin/env bash
mkdir -p tmp
sudo systemctl disable --now nginx
nginx -p "$PWD" -c "$PWD/nginx.conf" -t
nginx -p "$PWD" -c "$PWD/nginx.conf"

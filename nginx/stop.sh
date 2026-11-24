#!/usr/bin/env bash
nginx -p "$PWD" -c "$PWD/nginx.conf" -s stop

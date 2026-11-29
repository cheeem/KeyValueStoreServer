# Key Value Store Server
Jackson Werner, Ali Imihy  
  
## Dependencies 
- Linux Kernel 6.14+ (`io_uring` file/socket ops)
- liburing v2.4+ (`liburing-dev`)
- picohttpparser (vendored in `lib/`)
- GCC / Clang C11+
- Go 1.21+
- Nginx

## Install

**Ubuntu / Debian (`apt`)**  
```bash
sudo apt update
sudo apt install -y build-essential gcc liburing-dev golang-go nginx
```
  
**Arch Linux (`pacman`)**  
```bash
sudo pacman -S --needed base-devel gcc liburing go nginx
```
  
**Fedora / RHEL (`dnf`)**  
```bash
sudo dnf install -y gcc make liburing-devel golang nginx
```
  
**Windows**  
Install WSL2 and a distribution with kernel version 6.14+ and see above.  
  
**MacOS**  
MacOS does not support io_uring. You must containerize this project whenever we
get around updating the Dockerfile to support NGINX, the coordinator, and
multiple nodes.  
  
## Build 
```bash
mkdir -p ../bin
gcc -O2 src/*.c lib/*.c -Wall -Wextra -luring -o bin/server` 
go build -o ../bin/coord
```

## Configure
Field by field break down coming soon!  
  
**cluster.json**: define nodes and the ports they listen on.  
```json
{ "nodes": 
  [
    {
      "id":"n0",
      "admin_addr":"127.0.0.1:10000",
      "nginx_addr":"127.0.0.1:9000",
      "replication_addr":"127.0.0.1",
      "replication_port":11000 
    },
    {
      "id":"n1",
      "admin_addr":"127.0.0.1:10001",
      "nginx_addr":"127.0.0.1:9001",
      "replication_addr":"127.0.0.1",
      "replication_port":11001
    },
    {
      "id":"n2",
      "admin_addr":"127.0.0.1:10002",
      "nginx_addr":"127.0.0.1:9002",
      "replication_addr":"127.0.0.1",
      "replication_port":11002
    }
  ] 
}
```
**config.json**: configure the coordinator and its failover and recovery behavior.  
```json
{ 
  "shards":100, 
  "poll_interval_ms":500, 
  "http_timeout_ms":1000, 
  "failure_threshold":3, 
  "recovery_threshold":2,
  "nginx_dir":"../nginx", 
  "nginx_binary":"nginx", 
  "state_file":"./state/map.json", 
  "reload_grace_ms":1000,
  "max_primary_skew":2, 
  "max_replica_skew":4, 
  "max_moves_per_cycle":2, 
  "rebalance_cooldown_sec":30,
  "replace_replica_after_sec":0, 
  "ready_lag_bytes":65536, 
  "require_synced_failover":false
}
```
**\[NOTE\]** Shards MUST be set to 100. Nodes use hard coded `#define` macros
and shard indexes are often encoded as 8-bit integers. If requested, we can
deliver configurable shard counts with changes to relevant types and macros in 
the KV store node codebase in `src/`.  
## Run 
```bash
./bin/server --dir [DIR] --nginx-addr [ADDR]:[PORT] --coord-addr [ADDR]:[PORT] --node-addr [ADDR]:[PORT] 
./bin/coord -cluster [CLUSTER] -config [CONFIG]
```
Example:  
```bash
mkdir -p tmp/n0 tmp/n1 tmp/n2`
./bin/server --dir tmp/n0 --nginx-addr 127.0.0.1:9000 --coord-addr 127.0.0.1:10000 --node-addr 127.0.0.1:11000 
./bin/server --dir tmp/n1 --nginx-addr 127.0.0.1:9001 --coord-addr 127.0.0.1:10001 --node-addr 127.0.0.1:11001 
./bin/server --dir tmp/n2 --nginx-addr 127.0.0.1:9002 --coord-addr 127.0.0.1:10002 --node-addr 127.0.0.1:11002 
./bin/coord -cluster coord/cluster.json -config coord/config.json
```
**\[NOTE\]** A directory listed by option `--dir` must exist, it will not be created by a worker node.  
**\[NOTE\]** Two nodes must not share the same `--dir` directory. Nodes open and
maintain files for primary and replica shards and for logging. If those files
are opened in the same directory, primary and replica shard files will clash. It
is recommended to make a separate directory for each node, separating files and
allowing for easy cleanup with `rm my_directory/*`.

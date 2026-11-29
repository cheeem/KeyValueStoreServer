## Assignment 3
Jackson Werner, Ali Imihy  

## Distributed KV Store Stack
**NGINX Reverse Proxy**  

**KV Store Nodes**  
- C11 (ISO/IEC 9899:2011)
- Libraries: `liburing`, `picohttpparser`  

**Cluster Coordinator**  
- Golang  
  
## Implementation Process
To implement consistent hashing across multiple KV store nodes, we first
explored different strategies of specifically where we could perform hashing
between user requests and KV store nodes. Through going to office hours we were
informed that we would not be able to implement client-side hashing, as clients
would be using traditional HTTP request libraries, and we were recommended NGINX
as an intermediary reverse proxy that could sit and consistently hash keys
between our clients and our KV store nodes. We were also informed that we would
be expected to introduce fault tolerance into our system, allowing for the KV
store to remain fully operation if a node were to stop responding. Given Jackson 
Werner's familiarity with NGINX and the time constraints from  other classes 
forcing our group to start the project late, we decided to use NGINX to 
distribute load across our nodes.  
  
Conveniently, NGINX features a consistent hash that can be enabled for a cluster 
of KV store nodes through defining an upstream with the `consistent` keyword. 
Our current implementation of the KV store would work well with this 
architecture for distributing load across our node cluster. Fault tolerance, 
however posed a bigger problem.  
  
Fault tolerance can be sufficiently addressed through first consistently 
replicating a node's KV store across other nodes while the node is operational,
and when the node goes down, distributing the keys in that replica back across
the system. To redistribute those keys and ensure that future operations on 
keys that were replicated and previously hosted on the inactive node work as
intended, we would likely be forced to send a POST request back to NGINX 
for each key value pair stored in the replica to distribute the keys among the
remaining nodes. During that redistribution period, the entire consistently 
hashed cluster of the KV store would likely have to be inaccessible, as we would
want to ensure all POSTs are complete to restore the KV store's state before
enabling future operations on redistributed keys. NGINX and the nodes themselves 
would not be aware of which keys would have to be migrated to conditionally 
delay access without hashing the keys first in a reasonable amount of 
computation time, meaning the cluster of nodes subject to the consistent hash 
would have to be frozen.  
  
We decided to address this challenge by instead separating the concept of
"shards" of the KV store from the nodes in a cluster. The cluster operates
with a fixed number of shards, distributed across a variable number of nodes.
Using NGINX's `split_clients` block, we could deterministically hash an equal 
fraction of the requests received by NGINX across the shards in our cluster.
Then by mapping each of the shard indices to nodes in our cluster, we could
assign fragments of traffic to each node to distribute load.  
  
This worked well with our existing KV store server, which used an 
append-only-log (AOL) / write-ahead-log (WAL) that was periodically flushed to a 
file and fsynced for persistent storage. To replicate data, we could just 
compare the offsets of a primary and replica WAL for a given shard and stream 
the data over a TCP connection across the two nodes. More importantly, when a
node became inactive, we could simply promote a shard replica to become a
primary, allowing it to accept KV store operations.  
  
If we distribute the replicas of a node's primaries evenly across the other 
nodes in the cluster, when that node goes down, the increase in load is evenly 
distributed across the remaining nodes as each of those replicas are promoted.
When that nodes recovers, we are faced with two options. If we simply make each
of the returning shards as replicas, the number of replicas of shard primaries
and primaries per node are unevenly distributed. If we redistribute all
necessary primaries and replicas, we transfer a lot of data to introduce our
ideal mapping of primaries and replicas.  
  
To balance these two solutions, when a node recovers, since the primaries its
previously held have shifted to other nodes, the nodes primaries start out as
replicas, resyncing with the new primaries. On an interval, we attempt to
balance primary and replica nodes if replica nodes have caught up with
primary nodes. This is tuned by setting a skew, the amount of difference in
primaries or replicas the node with the most primaries or replicas can have
between the node with the least. If this difference is greater than the skew, we
move a configurable amount of primaries and replicas from the "heaviest" to the
"lightest" node on each interval, ensuring the cost of full copies of primary
and replica nodes is spread out over time. As skews and those interval cooldowns
increase, less data moves, and our system load becomes less even.  
  
This policy is enforced by a "coordinator" which observes nodes in a defined
cluster, performing periodic checks, requesting the "lag" of each shard on a
node, computed as the difference between the fsynced file offset of a shard's 
primary and replica. Using its configuration, the Coordinator determines when a 
node is unhealthy from a series of missed or non-code-200 responses, beginning a 
failover response by promoting replicas. When a node is determined to be healthy 
successfully responding with its "lag", the coordinator begins recovery, 
reassigning replicas and redistributing shards to restore an even spread of 
replicas among the remaining nodes.  
  
Our most common issue with developing this cluster balancing system was
synchronization. We handled this by dropping and rebuilding primaries on 
unhealthy nodes, assuming they were ahead of their replicas. Since replicas
are promoted to primaries and begin accepting writes, the primaries and replicas
diverge from the point of failover. We handle this by prioritizing the most
recent writes and treating the new primary as the source of truth, rebuilding
the old primary, which has now been reintroduced as a replica. When a node goes
down and is marked as unhealthy, after a period of time its replicas are
dropped, distributed amongst the remaining nodes, and rebuilt. Full copies of
Append-Only-Log data will get more expensive the longer the cluster runs with
the same persistent data.  
  
It may be worth investigating how we can restore our original idea of tracking 
file offsets and recovering old primary nodes and old replicas by simply 
truncating and rebuilding the stores and persistent records from the point of 
failure. If that isn't possible, it may be beneficial to develop a snapshot 
system that resyncs dropped or new nodes by only sending the current keys and 
values in the system and executing appending new writes on top of that snapshot. 
This would cause the true file offset to diverge from what we  could call a 
"virtual" file offset that assumes the snapshot plus newly applied  writes is 
equal to a fully rebuilt persistent append only log, so despite the file 
containing less data, its virtual offset would indicate it contained all 
previous writes that were replaced by a snapshot, and could therefore be used
for replica-primary synchronization and replica-primary durable offset "lag".  
  
## Benchmarking
  
To test cluster's throughput and scalability, we found that testing with a
python program to time GET and POST requests would quickly lead to the python
program itself becoming a bottleneck. Using the wrk benchmarking tool, we were
able to derive more accurate numbers for the throughput and latency of our
cluster across various number of nodes at various stages between a node being
dropped and recovered. It should be noted that we are running this on a Lenovo
T460s, a dual-core processor laptop with support for up to 4 threads using
hyper-threading with 20GB of RAM, meaning we are CPU bound and limited to a
smaller number of independent execution units.  
  
The table below displays throughput and  latency measurements across a 1, 2, 3, 
4, 5, and 10 node cluster measured after setup, after the failover when a node 
process is killed, and after recovery when a node process is re-spawned. GET and 
POST requests are tested separately and there are no mixed workloads in this 
benchmark.  
  
|Nodes | Phase           | POST req/s | POST p50 | POST p99 |  GET req/s |  GET p50 |  GET p99 |
|------|-----------------|------------|----------|----------|------------|----------|----------|
|    1 | After Setup     |      35501 |   1.69ms |   3.98ms |      39258 |   1.59ms |   2.50ms | 
|    2 | After Setup     |      27453 |   2.04ms |   5.26ms |      38170 |   1.64ms |   2.90ms |
|    2 | After Failover  |      37815 |   1.60ms |   2.82ms |      39257 |   1.59ms |   2.36ms | 
|    2 | After Recovery  |      28351 |   2.04ms |   4.44ms |      39616 |   1.57ms |   2.49ms | 
|    3 | After Setup     |      25400 |   2.35ms |   5.52ms |      37389 |   1.62ms |   3.12ms | 
|    3 | After Failover  |      32986 |   1.77ms |   4.33ms |      38174 |   1.64ms |   2.65ms | 
|    3 | After Recovery  |      25944 |   2.23ms |   6.45ms |      38378 |   1.63ms |   2.79ms | 
|    4 | After Setup     |      26726 |   2.07ms |   5.67ms |      36753 |   1.66ms |   2.99ms | 
|    4 | After Failover  |      31293 |   1.82ms |   4.53ms |      37792 |   1.63ms |   2.66ms | 
|    4 | After Recovery  |      26855 |   2.06ms |   6.23ms |      37687 |   1.63ms |   2.78ms | 
|    5 | After Setup     |      16708 |   3.50ms |   8.25ms |      26850 |   2.35ms |   4.09ms | 
|    5 | After Failover  |      19342 |   3.00ms |   8.03ms |      27535 |   2.24ms |   3.78ms | 
|    5 | After Recovery  |      15803 |   3.62ms |   9.80ms |      24272 |   2.53ms |   7.31ms | 
|   10 | After Setup     |      15096 |   3.82ms |   9.44ms |      24678 |   2.40ms |   6.81ms |
|   10 | After Failover  |      16034 |   3.62ms |  10.41ms |      25897 |   2.35ms |   4.12ms | 
|   10 | After Recovery  |      14264 |   4.05ms |  11.80ms |      25465 |   2.44ms |   4.16ms | 
  
The throughput of GET operations appears to remain relatively steady until the
cluster grows the 5+ nodes, where GET throughput decreases by \~30%. A CPU with 
support for 4 threads would have to resort of concurrent scheduling of 
operations of KV store nodes under load. Since the NGINX reserve proxy 
distributes the load evenly across the 5 nodes, any number of nodes past 4 will 
have KV stores contending for CPU time while they each race to respond to their 
respective HTTP requests.  
  
The throughput of POST operations highlights the performance cost of our 
implementation of replication through node-to-node append only log streaming.
POST request throughput decreases by ~22% as the cluster grows from hosting 1
node to 2 nodes. Replicas and primaries always hosted on separate nodes, so a
single KV store node will hold all shards in the cluster, and will not:
1. Maintain any node-to-node TCP connections.
2. Send any primary shard records.
3. Replay received primary shard records for the node's replica shards.
3. Write and synchronize the node's replica shards.  

In a 2 node cluster, when a single node is dropped, the coordinator's failover
mapping shifts all primaries back onto a single node. With no replicas, those
replications costs are gone and the POST request throughput rises after failover
by ~37% from 27,453 to 37,815 req/s, decreasing back down to 28,351 req/s after
recovery, where shards are shared and replicated across 2 nodes. Subsequent 
tests on other counts of nodes plateau similarly to the throughput of GET 
requests excluding post-failover POST request throughput measurements. In this 
test, the coordinator is configured to not rebalance or generate new replicas, 
so replicas of the dropped node's primary shards become primaries, decreasing 
the total number of replicas and the overhead they incur. Similarly to GET
throughput, POST throughput decreases dramatically by \~38% across 5+ nodes as
nodes are forced contend with each other for CPU time. We suspect the \~38%
decrease for POST requests is greater than the \~30% decrease observed in GET
request throughput due to the increased number of CPU bound operations performed
during replication.  
  
Replication copying occurs over TCP streams maintained between nodes and does 
not stand in the critical path of incoming POST requests. Rather, since POST 
requests are modifications to the in-memory KV store, they are logged in the 
append only log used for persistent storage. Once those writes are flushed from 
in-memory buffers to files and those file writes are fsynced calls, a shard's 
durable offset increases past the acknowledgement offset last sent by the 
replica. This incurs 2 additional copies of key and value data for KV store PUT
requests, a small PUT request replay cost, and additional file writes and fsyncs 
as the replica shards grow to synchronize with their primary. We believe there
is significant room for further tuning of and larger structural improvements in 
file and replica synchronization that could reduce these performance penalties
of KV store persistence and replication, from replication window sizing to
multithreading. Further work will benchmarking will need to be performed testing 
the performance of failover policies of different configurations.  
  
The median latency (p50) of GET and POST requests appears to mirror that of its
throughput. GET medium latency plateaus between 1-4 nodes and spikes past 5
nodes. POST medium latency increases as replication increases and again past 5 
nodes, with 1-node clusters and post failover clusters demonstrating the lowest
medium latency. The 99th percentile latency (p99) follows the same pattern for
GET requests, plateauing and increasing past 5 nodes, however POST requests
appear more nuanced, seeing the same decreases after failover but observing an
overall steady rise as increased node-to-node traffic and leading to longer 
worst-case stalls for incoming requests.  
  
This table repeated the same tests between 1-4 node clusters, but increased the
number of NGINX worker processes from 2 to 4.  
  
|Nodes | Phase           | POST req/s | POST p50 | POST p99 |  GET req/s |  GET p50 |  GET p99 | 
|------|-----------------|------------|----------|----------|------------|----------|----------|
|    1 | After Setup     |      38587 |   1.48ms |   3.78ms |      42776 |   1.36ms |   3.42ms |
|    2 | After Setup     |      28678 |   2.00ms |   5.30ms |      38275 |   1.49ms |   5.58ms |
|    2 | After Failover  |      39742 |   1.44ms |   3.37ms |      42870 |   1.34ms |   3.31ms |
|    2 | After Recovery  |      29040 |   1.99ms |   4.71ms |      42276 |   1.35ms |   3.40ms |
|    3 | After Setup     |      26383 |   2.12ms |   7.21ms |      38248 |   1.53ms |   4.40ms |
|    3 | After Failover  |      34687 |   1.63ms |   4.32ms |      39963 |   1.44ms |   4.08ms |
|    3 | After Recovery  |      27799 |   2.04ms |   6.08ms |      38655 |   1.47ms |   4.78ms |
|    4 | After Setup     |      25444 |   2.09ms |  10.06ms |      30879 |   1.75ms |  17.39ms |
|    4 | After Failover  |      23746 |   2.28ms |  11.77ms |      32634 |   1.68ms |   7.92ms |
|    4 | After Recovery  |      15121 |   3.58ms |  27.86ms |      24511 |   2.27ms |  14.40ms |

Along with increasing GET p99 latency, the marginal increase in GET throughput
from \~39,000 req/s to \~42,000 req/s indicates KV stores are CPU bottlenecked 
on reads, not purely by NGINX or wrk.  
  
In summary, we find that compared to GET requests, POST requests on a single 
node that write to a buffer in the critical path and write and sync a file 
outside the critical path reduces performance by \~10%. Replication appears to 
decrease performance by \~40%. Performance decreases as the number of KV store 
nodes increases, leading to greater sharing between NGINX workers, capping the 
failover throughput of 3-node and 4-node clusters at ~31-32,000 req/s. 
Performance dramatically decreases on a 4-thread laptop with clusters of 5 or
more nodes, with performance dropping by 30% on GET requests and 38% on POST
requests.  

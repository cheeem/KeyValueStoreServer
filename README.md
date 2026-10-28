# Key Value Store Server
Author: Jackson Werner  
  
## Concurrency Model
- io_uring
- Multishot
    
**Design**  
This server uses the io_uring through the liburing library to asynchronously
hand off I/O operations to the kernel, reducing syscall overhead that comes with
epoll, select, and poll. This enables the server to concurrently handle many
client connections at once. I/O operations for networking and logging and 
storage files are handed off to kernel workers. Connection state machines, http
request parsing, http response formatting, and key value store operations, and
server state machines are handled by the user-space server.  
  
For accept and recv operations this server uses multishot io_uring operations,
enabling socket file descriptors and each connection's direct file descriptor to
receive multiple completion events from io_uring as long as the multishot
request remains armed. This streamlines the process of the server receiving many
new connections and receiving network packets from those connections, requiring
only one syscall when arming and disarming, and no syscalls for receiving events
whie armed. This speeds up receiving of accept and recv events compared to
standard oneshot implementations that require one syscall per event.  
  
## Connection Management
- Direct File Descriptors
- Connection Generations
- io_uring Managed Buffer Pools for Receive Calls
    
**Design**   
This server manages connections through maintaining a connection array that are
indexed by io_uring managed direct file descriptors. Since these file entries
are handled by a table in io_uring rather than the standard file descriptor
table, they eliminate allocation, lookup, and reference counting overhead, and
start from index 0, meaning they can be used to directly index into the
connection array.  
  
This server also uses io_uring managed buffer pools for receive calls. This was
originally introduced to reduce the complexity of maintaining buffer pools for
recv calls made by the server, but with the introduction of the connection array
and direct file descriptors, buffers can be chosen by directly referencing the
connection's struct's "request" buffer. Since the number of possible connections
never changes, each connection struct acts as a potential slot for an incoming
connection, and choosing of those slots is already managed by io_uring's direct
file descriptor table and direct indexing of the connection array. A future
implementation should eliminate the buffer pool and rely on the connection array
to provide the destination for incoming bytes from recv calls.  
  
**Challenges**  
With in-memory connections being handled concurrently and especially when
attempting to originally introduce message queues for a multithreaded
implementation of this server, connections would often be referenced by worker
threads after they had already been closed, reusing invalid direct file
descriptors and memory buffers.  
  
**Solutions**  
These connection invalidation issues were addressed by adding a generation
counter to the connection struct, and by encoding the generation in a io_uring
completion event. If the event returned an old generation for an indexed
connection struct, the event would be ignored as that connection had aleady been
closed.
## KV Store
- Copying Directly From the Resp Buffer
    
**Design**  
This server implements a kv store that hashes keys to index into "entries" using
open addressing with linear probing. The entry table maintains a size double
that of its entry count and grows accordingly. Each entry points to sections of 
a large memory arena containing its key and value strings.  
  
This implementation was introduced for its relative simplicity, future research
into hashing may prove to find better solutions or libraries this kv store
server could use.  
## Persistent Storage
- Append-Only File
- Log Record Checksums
- Timed File Flushes and Syncs
- KV Store Mutation Replay
    
**Design**  
Similar to Redis, this server uses an append-only file, writing each mutation
based kv store operation to an in-memory buffer that periodically flushes new
operations in the in-memory buffer (write) and periodically flushes written data 
to non-volatile storage in the file system (fsync). Writes protect against lost
data due to crashes, fsync protects against lost data due to power outages. This
is implemented in the wal.c and wal.h files. The name "wal" is a result of the 
definition of a Write-Ahead Log and a Append-Only File getting confused during 
development.  
  
When the server initializes, it reads the append-only file, serializing each kv
store operation and replaying each mutation to the kv store to restore the kv 
store state.  
  
**Challenges**  
Implementing append-only files for persistent storage led to three different
issues.
1. Executing file writes with io_uring while actively appending to the buffer 
creates "holes" of unused memory after the write completes.
Addressing this with a circular buffer may require writes that stretch from the
end of the buffer to the beginning, requiring vectored writes and logic to
handle all those edge cases.
2. Requesting file fsyncs per request at high request volumes is likely to lead
to a performance bottleneck.
3. It's difficult to determine if append-only file records are corrupted on
their own since they're written directly as binary data. If a record had its key
only partially written, the replay loop may jump farther than the start of the
next record when parsing and begin interpreting values incorrectly.  
  
**Solutions**  
To address these issues, the following solutions were implemented.  
1. Dual file buffers were introduced. One buffer is written to while handling
requests while the other is read from to write to the file. This was inspired by
dual buffer rendering.
2. Fysncs and file reads are performed periodically on separate intervals, 
handled by a timer event fired by io_uring and counting of "ticks".  
3. Introducing checksums to records greatly reduces the chance of a single
corrupted record from naively parsing records after it with the wrong offset or
with corrupted data.  
  
## Logging
- Timestamp Serialization
- Timed File Writes  
    
**Design**  
Logging functions very similarly to the Append-Only Log, writing human readable
store operation information instead of binary store operation data.  
  
**Challenges**  
With the 3 issues discussed with the Append-Only-Log addressed, the main issue
that log files were timestamp generation and serialization overhead on each log.
With many requests, this cost adds up.  
  
**Solutions**  
To generate timestamps and serialize them into strings, "tick" counts are
maintained in use with the timer event to generate new timestamps and a new 
string for that timestamp outside of the critical path of connections' requests
and responses.  
  
## Project Assumptions
**Kernel Version 6.14+, io_uring Support, liburing Version 2.4+**
It is assumed this server is running on or containerized for linux kernel
version 6.14+. It also assumes with io_uring is not disabled. This is often done 
for security reasons as past io_uring releases have included various security 
vulnerabilities and create new areas for container escape vulnerabilities when
working with things like Docker. It also assumes liburing-dev version 2.4+ is 
installed for compliation.  
  
**HTTP Version 1.1 and Methods**  
It is assumed that clients will only communicate using the HTTP 1.1 protocol.
HTTP 1.0 compatibility has been attempted to be implemented alongside that, but
that hasn't be tested either. Additionally, it is assumed that users will use
POST requests specifically to perform "put" operations on the kv store, not PUT 
requests.  
  
**JSON Format**  
Requests and responses will send and expect the same json format provided in the
kv_benchmark.py http requests.  
  
**No Pipelined Requests**  
This server does not allow pipelined http requests and denies additional
pipelined requests.  
  
**No Percent Encoded URLs**  
This server does not properly decode percent encoded values in urls, such as %20
for space characters, or encode values to percent encoded representations. This
means keys with percent encoded values will be stored and logged with the 
percent encoding.

## Potential Improvements
**Key Deletion**  
Since kv store key deletion was outlined as a non requirement for the 
assignment's submission, key deletion has not been implemented to avoid the
additional development time required to carefully adjust and test the current
http parser, format responses, and develop a key-deletion algorithm. Since
linear this kv store uses linear probing with open addressing, key deletion
would likely be approached using backward shift deletion.  
  
**Multithreading, Message Passing**  
Originally, this server was planned to handle concurrent http requests through a
combination of io_uring's asynchronous I/O "framework" and mulithreading with
pthreads. Each worker thread would own their own io_uring sharing the same port, 
with the kernel balancing the network load among threads, and maintaining their 
own shard/partition of the kv store. If a worker was sent a request with a key 
from the wrong thread, it would use a single producer single consumer lockless 
message queue between it and the thread that owns that key to ask that thread to 
perform the kv store operation on that key, and return results back to the 
original worker so that worker could format an http response.  
  
You can 
see the remnants of this in queue.c/h and the kv store's jump hashing algorithm 
function, with worker handlers long deleted now. Despite attempts to design 
this system to work solely on atomics, io_uring wakeups, and through direct 
pointers into request buffers to avoid memory copies, this approach was not
chosen for this current implementation of the server. If evenly hashed, keys
would have a (WORKER_COUNT-1)/WORKER_COUNT chance of requiring message passing,
and it was expected that this performance cost may not be justified compared to
a single threaded implementation and did not justify figuring out all of the 
message passing edge cases to meet the project deadline.  
  
This assumption may be incorrect, however, and a low number of threads may
outperform a single threaded implementation. Implementing these changes on a
separate fork / library file could be useful to A/B test against for optimal
throughput.  
  
**Client Side Shard Routing**  
Client side routing could be implemented to have clients compute the shard id
for a given key in order to send client requests to the node that manages the
partition of the kv store that owns that key. This way there's no additional
networking cost of a client having to interact with a proxy node before requests
hit servers, or for nodes to reroute requests with keys they don't own to the
node that manages the partition that owns that key.  
  
**Multi-node Sharding**  
This KV store's implementation has the capacity to partition its store across
multiple shards by accepting a number of shards and an id between 
0..shards_len-1. Those values are currently hard coded, so an ideal future
implementation would accept main() argv and worker arguments to set up workers
to individually partition shards with information passed by a process spawning
nodes.  
  
**URL Percent Decoding and Encoding**  
Since keys are included in URLs, this server should ideally expect to handle
percent encoded values by decoding them in request lines and encoding them into
response lines.  
  
**JSON Validation Hardening**  
Currently, while a specific json format is strictly enforced by the parser, no
validation is done on individual bytes to determine if those characters are
valid. Checking for control codes and other ascii anomalies would help
strengthen this server from malicious or irregular user input.  
  
**HTTP Parsing Libraries**  
Libraries such as picohttpparser and llhttp could parse incoming http requests
significantly faster with vectorization and fine tuned parsing that wasn't
implemented for this server.  
  
**Token Based Request Parsing**  
If custom http parsing were chosen with no libraries used, developing a token
based parser would improve the readability of http parsing code and make it
easier to extend parsing functionality for future http methods, json formats, or
even parsing other text-based request bodies.  
  
**Removing io_uring Buffer Pools, Avoiding Request Buffer Copies**  
Currently, this server maintains separate "request" and "recv" buffers. "Recv" 
buffers are currently chosen by the kernel through io_uring's buf_ring functions 
as targets for io_uring recv calls. Connection structs contain their own 
"request" buf that copies values from the "recv" buf as they arrive. By removing 
"recv" buffer pools and appending all received data directly to the connection's 
"request" buffer, this server can avoid an additional copy of request bytes as 
they arrive from an open connection. This is probably the single biggest
performance improvement that can be made outside of http parsing assuming
maintains the same server behavior.  
  
**Function Refactoring**  
Multiple functions definitely need refactoring for purposes like naming
consistency and code style. Many functions were written with certain assumptions
and later altered, leaving them in somewhat "ugly" states, or sprinkled with
to-do comments and logging reminders.  

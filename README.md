# gRPC Projects – Overview

## Adaptive Load Balancer

Developed a **look-aside load balancer** that allows clients to query the server before deciding which backend to interact with.  

Implemented multiple selection strategies:

- **First Available** → picks the first active server.  
- **Round Robin** → cycles requests evenly among servers.  
- **Least Loaded** → chooses the server currently handling the fewest requests, updated via periodic server load reports.

The setup includes backend servers that register themselves and report load status, alongside clients that check with the load balancer before sending requests.  
Tested extensively with several clients and servers to measure **latency**, **throughput**, and **fair resource distribution**.

---

## Lightweight MapReduce Framework

Created a minimal **distributed MapReduce system** with a master node orchestrating several worker nodes.  

Responsibilities:

- Master assigns **map** and **reduce** tasks.  
- Workers execute tasks and report results back to the master via gRPC.

Two sample applications were implemented:

- **Word Count** → counts the frequency of words across multiple files.  
- **Inverted Index** → builds a mapping of words to the documents they appear in.

Workers generate intermediate files, which reducers then process to produce the final aggregated outputs.

---

## Strife – Mini Payment Processing System

Designed a **payment gateway simulation** inspired by Stripe, involving clients, the gateway, and multiple bank servers.  

Core functionalities:

- **Secure Access** → TLS encryption combined with username/password authentication and gRPC interceptors.  
- **Request Logging** → all requests, responses, and errors are logged through interceptors.  
- **Idempotency Handling** → ensures retries do not result in duplicate transactions.  
- **Offline Payment Support** → clients can queue transactions and send them later when online.  
- **2-Phase Commit with Timeout** → ensures transactions are coordinated between banks and automatically aborted on timeout or failure.

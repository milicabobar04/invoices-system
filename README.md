Automated Invoice Processing System

Project Overview
Distributed event-driven system for automated XML invoice processing across multi-stage microservices using TCP sockets, RMI, Message Queues, Redis, and UDP Multicast.

Features

Watcher Service

* Monitors directory `/invoices/inbox` for incoming XML files


* Calculates SHA-256 hashes for data integrity


* Streams binary payload over TCP socket connection


* Moves processed files to `/invoices/processed`


Parser Service

* TCP Socket server receiving raw binary streams


* Integrates SHA-256 byte verification


* Checks duplicate invoice IDs against Redis cache


* Triggers validation via RMI and routes JSON messages to MQ topics



Validator Service

* RMI-based business logic validation


* Validates JIB format (13 digits), date constraints, sum boundaries, and emails


* Returns detailed validation results with error lists



Enrichment & Retry Service

* Consumes validated invoices from MQ


* Fetches currency exchange rates via REST API with a 1-hour Redis cache


* Calculates total BAM amounts


* Asynchronous retry queue handling up to 3 failed attempts



Approval Service & Client GUI

* Automatic approval for invoices $\le 100$ BAM


* Routes invoices $> 100$ BAM for manual inspection


* Desktop GUI for inspecting, approving, or rejecting invoices with mandatory reason logging



Aggregator & Monitor Client

* Persists final invoice data and client metrics into Redis


* Broadcasts transaction events via UDP Multicast (`239.0.0.1:4446`)


* GUI Monitor client for tracking live system activity



REST API Service

* HTTP server serving read-only data from Redis


* Endpoints for invoice details, status filtering, client summaries, and system statistics



Business Logic

* Automated multi-stage invoice pipeline


* Redis deduplication and exchange rate caching


* Automatic threshold approval and manual workflow routing


* Real-time multicast broadcast stream



Output

* Real-time monitoring feed via GUI


* JSON REST API query responses


* Structured execution audit logs

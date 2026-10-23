# Architecture

<img alt="image" src="https://github.com/user-attachments/assets/17e75ab9-af9b-4425-ae84-4371445e220d" />

# Concepts

## Apache Kafka

Apache Kafka is an open-source, distributed event streaming platform designed to handle high-volume, real-time data feeds. Think of Kafka as a central nervous system for modern software architectures: it ingests, stores, and processes streams of data records as they happen across different applications and microservices.

<img alt="image" src="https://github.com/user-attachments/assets/87f6f942-b202-4c77-9b81-3a8108913813" />

## Kafka Connect

Kafka Connect is a free, open-source component of Apache Kafka designed to reliably integrate Kafka with external systems—such as databases, key-value stores, search indexes, and cloud object stores—without writing custom code.
* Instead of writing custom producer or consumer code from scratch using the Kafka API, Kafka Connect provides a declarative, configuration-driven runtime for moving large volumes of data into and out of Kafka topics.

## Apache ZooKeeper

Apache ZooKeeper is a centralized service for maintaining configuration information, naming, providing distributed synchronization, and offering group services across distributed systems.
* In your architecture diagram, ZooKeeper acts as the coordination engine for the Kafka cluster—ensuring all components (the Kafka Broker, Kafka Connect workers, and connectors) maintain a synchronized state.

## Debezium 

Debezium is an open-source, distributed platform for Change Data Capture (CDC) built on top of Apache Kafka. It monitors source databases in real time and streams every row-level insert, update, and delete operation as structured event streams into Kafka topics.
* In your data architecture flow, Debezium acts as the source connector (DEBEZIUM POSTGRES CONNECTOR) that captures CDC logs directly from your operational PostgreSQL database and pushes them into the pg-cdc-users topic.

## debezium-connector-postgres-2.5.4

debezium-connector-postgres-2.5.4 refers to the artifact package for Debezium’s PostgreSQL Change Data Capture (CDC) Connector, specifically version 2.5.4.Final (released in early 2024).
* It is an open-source Kafka Connect plugin used to continuously stream database row-level changes (inserts, updates, deletes) from PostgreSQL into Apache Kafka or downstream event-driven platforms with near-zero latency.

## WSL Ubuntu

WSL Ubuntu refers to running the Ubuntu Linux distribution on top of the Windows Subsystem for Linux (WSL) feature in Windows 10 and 11.
* Instead of setting up a dual-boot system or running a resource-heavy virtual machine (like VirtualBox or VMware), WSL Ubuntu gives developers a full, native Bash terminal and Linux environment operating directly inside Windows alongside their regular Windows apps.

## Docker

Docker is an open-source containerization platform that allows you to package an application along with all of its dependencies, libraries, configuration files, and runtime into a single lightweight executable called a Container.
* In your streaming architecture setup (PostgreSQL $\rightarrow$ Kafka $\rightarrow$ Snowflake Connect), Docker is the technology powering the container runtime that allows PostgreSQL, Kafka Brokers, ZooKeeper, and Kafka Connect to spin up in isolated environments on your local machine using docker-compose.

## Docker Container

Docker Container is a lightweight, standalone, executable package that includes everything needed to run a single piece of software: application code, runtime libraries, system tools, and settings.
* Think of a Docker Image as an immutable blueprint (or class definition) stored on disk, and a Docker Container as a live, instantiated process running in memory based on that image.

## Docker Compose

Docker Compose is an orchestration tool used to define, configure, and manage multi-container Docker applications using a single YAML configuration file (typically docker-compose.yml).
* While docker run starts one container at a time from the command line, Docker Compose lets you define your entire infrastructure stack—databases, message brokers, connectors, and web services—so you can launch, stop, and manage them all together with a single command (docker compose up).

## Snowpipe

Snowpipe is Snowflake's continuous data ingestion service that loads data from external stages (S3, Azure Blob, or Google Cloud Storage) into Snowflake tables as soon as files are uploaded or staged.
* In your streaming architecture diagram, Snowpipe acts as the final ingestion mechanism that receives micro-batches of data written to cloud storage by the Snowflake Streaming Sink connector and loads them directly into your USERS_RAW table.

# Use Kafka to stream data from PostgreSQL to Snowflake

## Create configuration files

config\connect-standalone.properties
config\connect-postgres-source.properties
config\connect-snowflake-sink.properties

## Create Docker Compose

docker-compose.yml

## Create "debezium-connector-postgres-2.5.4" plugin

<img alt="image" src="https://github.com/user-attachments/assets/0b695ff8-b370-4d4e-ae38-6ed870bcf8a6" />

**Download the Debezium 2.5.4.Final Archive.**

> wget https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/2.5.4.Final/debezium-connector-postgres-2.5.4.Final-plugin.tar.gz

**Extract directly into your plugins Directory.**

> tar -xzf debezium-connector-postgres-2.5.4.Final-plugin.tar.gz -C plugins/

**Clean up the Downloaded Archive.**

> rm debezium-connector-postgres-2.5.4.Final-plugin.tar.gz

**Verify the Extracted Files.**

> ls -l plugins/debezium-connector-postgres/

## Create Docker containers

Note: Run the following commands on WSL/Ubuntu.

Step 1: Launches or switches into your Ubuntu Linux environment within Windows Subsystem for Linux (WSL).

> ubuntu

Step 2: Changes your working directory to the specified folder containing your Docker setup files.

> cd docker-project/logbasedcdc

Step 3: Stops and removes all running containers, networks, and persistent volume data created by Docker Compose using administrator privileges.

> sudo docker-compose down -v

Step 4: Builds, creates, and starts all defined Docker containers in background (detached) mode.

> sudo docker-compose up -d

Step 5: Lists all currently active and running Docker containers along with their status and mapped ports.

> sudo docker ps

## Create "users" table on PostgreSQL

Step 1: Opens an interactive Linux command line (bash) inside the running Docker container named postgres-source-1 with root privileges.

> sudo docker exec -it  postgres-source-1 /bin/bash

Step 2: Logs into the PostgreSQL database console using the default superuser account named postgres.

> psql -U postgres

Step 3: A PostgreSQL meta-command that lists all existing tables in the current database.

> \dt

Step 4: Creates a new table named users with three columns: user_id (integer primary key), first_name, and last_name (text up to 200 characters).
```sql
> CREATE TABLE users(user_id INTEGER, first_name VARCHAR(200), last_name VARCHAR(200), PRIMARY KEY (user_id));
```
Step 5: Adds individual record rows into the users table (inserting user ID 1 for 'bao nguyen' and user ID 2 for 'john brown').
```sql
> INSERT INTO users VALUES(1, 'bao', 'nguyen');
> INSERT INTO users VALUES(2, 'john', 'brown');
```
## Launch Kafka Connect

This command launches Kafka Connect in standalone mode inside a running Docker container to stream data continuously from PostgreSQL to Snowflake.
```bash
> sudo docker exec -it connect connect-standalone \
>   /etc/kafka-connect/connect-standalone.properties \
>   /etc/kafka-connect/connect-postgres-source.properties \
>   /etc/kafka-connect/connect-snowflake-sink.properties

* sudo docker exec -it connect — Opens an interactive session in the running Docker container named connect.
* connect-standalone — Runs the Kafka Connect engine in single-worker mode (useful for development/testing).
* /etc/kafka-connect/connect-standalone.properties — Specifies the core Kafka Connect configuration (Kafka broker address, key/value converters).
* /etc/kafka-connect/connect-postgres-source.properties — Configures the Source Connector (Debezium) to capture data changes from PostgreSQL.
* /etc/kafka-connect/connect-snowflake-sink.properties — Configures the Sink Connector to take those changes from Kafka and write them into Snowflake.
```
## Check Snowflake

<img alt="image" src="https://github.com/user-attachments/assets/36c85aa4-34b8-4861-a7f2-1831a845e18b" />


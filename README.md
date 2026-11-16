# OpenMessaging Benchmark with Apache Iggy

[![License](https://img.shields.io/badge/license-Apache%202-4EB1BA.svg)](https://www.apache.org/licenses/LICENSE-2.0.html)

This repository is a fork of the [OpenMessaging Benchmark](https://github.com/openmessaging/benchmark) (OMB) framework.
It adds a driver for [Apache Iggy](https://iggy.apache.org/) and the workloads of the Iggy benchmark suite.
The [Iggy benchmark dashboard](https://benchmarks.iggy.apache.org/omb) shows the published runs of that suite.

## What the fork adds

|                                  Path                                  |                                                    Content                                                     |
|------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------|
| [`driver-iggy`](driver-iggy/README.md)                                 | The Iggy driver. It connects over TCP through the Iggy Java SDK 0.10.0 and needs `iggy-server` 0.10.0 or later |
| [`driver-iggy/iggy-cluster*.yaml`](driver-iggy/README.md#driver-files) | The two driver files of the suite: `Iggy` and `Iggy-persisted`                                                 |
| [`workloads/iggy`](workloads/iggy/README.md)                           | The 25 workloads of the suite                                                                                  |
| `bin/benchmark-worker`                                                 | A JVM property for the copy of netty that the Iggy driver shades                                               |
| `driver-kafka`                                                         | `kafka-clients` 4.4.0, and a fix that lets the coordinator process exit after a Kafka run                      |

The benchmark framework schedules the load and records the latencies for every driver.
Its code is the code of upstream commit `5b1fa70`.
The fork adds the Iggy driver to its dependencies, and five of its files differ only in formatting.

## Run the Iggy driver

The [driver guide](driver-iggy/README.md#running-against-a-local-server) shows how to build the distribution and run a workload against a local server.
It also describes every driver key and how the driver maps the benchmark onto Iggy.

## Build

Requirements:

* JDK 17
* Maven 3.8.6+

Common build actions:

|             Action              |                 Command                  |
|---------------------------------|------------------------------------------|
| Full build and test             | `mvn clean verify`                       |
| Skip tests                      | `mvn clean verify -DskipTests`           |
| Skip Jacoco test coverage check | `mvn clean verify -Djacoco.skip`         |
| Skip Checkstyle standards check | `mvn clean verify -Dcheckstyle.skip`     |
| Skip Spotless formatting check  | `mvn clean verify -Dspotless.check.skip` |
| Format code                     | `mvn spotless:apply`                     |
| Generate license headers        | `mvn license:format`                     |

[docker/README.md](docker/README.md) shows how to build a container image.

## Other drivers

The fork keeps the drivers of upstream OMB:

* [Apache ActiveMQ Artemis](https://activemq.apache.org/components/artemis/)
* [Apache Bookkeeper](https://bookkeeper.apache.org)
* [Apache Kafka](https://kafka.apache.org)
* [Apache Pulsar](https://pulsar.apache.org)
* [Apache RocketMQ](https://rocketmq.apache.org)
* Generic [JMS](https://javaee.github.io/jms-spec/)
* [KoP (Kafka-on-Pulsar)](https://github.com/streamnative/kop)
* [NATS JetStream](https://docs.nats.io/nats-concepts/jetstream)
* [NATS Streaming (STAN)](https://docs.nats.io/legacy/stan/intro)
* [NSQ](https://nsq.io)
* [Pravega](https://pravega.io/)
* [RabbitMQ](https://www.rabbitmq.com/)
* [Redis](https://redis.com/)
* [MQTT](https://mqtt.org/)

The [OMB documentation](http://openmessaging.cloud/docs/benchmarks/) describes the framework and these drivers.

## License

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

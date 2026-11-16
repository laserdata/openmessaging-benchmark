# Iggy benchmark suite

These 25 workloads make up the Iggy benchmark suite for OpenMessaging Benchmark (OMB).
A cell is one workload with one driver file.
The suite runs each workload with the driver files of [`driver-iggy`](../../driver-iggy/README.md#driver-files):
`iggy-cluster.yaml` for the default durability, and `iggy-cluster-persisted.yaml` for durable acknowledgements.

Every workload sends random payloads (`randomBytesRatio: 0.5`) without message keys (`NO_KEY`).
A rate is the total of all producers.
MB/s is decimal: messages per second times the message size, divided by 1,000,000.
A workload with `producerRate: 0` lets the OMB rate controller look for the highest rate that the system sustains.
Its `name` ends in `max rate`.
Use the throughput of such a cell, because its latency is the latency of an overloaded system.

Keep the file names.
OMB writes the workload file name into the result file name, and the [Iggy benchmark dashboard](https://benchmarks.iggy.apache.org/omb) reads the workload from there.

## Shapes

| Shape  |                                        Topics and clients                                         |
|--------|---------------------------------------------------------------------------------------------------|
| pp-12  | 12 topics with one partition each, one producer and one consumer per topic                        |
| bp-48  | One topic with 48 partitions, 12 producers and one consumer group of 12 consumers                 |
| part-N | One topic with N partitions, 4 producers and one consumer group of 4 consumers                    |
| rp-N   | The part-N shape with 1 KiB messages (`messageSize: 1024`), the shape of the Redpanda fork of OMB |

## Cells

In the driver column, "both" means one run with `iggy-cluster.yaml` and one run with `iggy-cluster-persisted.yaml`.
"default" means one run with `iggy-cluster.yaml`.

|   Cell    |         Workload         |              Shape               | Message size |    Rate     | Warm-up / test (min) | Driver files |
|-----------|--------------------------|----------------------------------|--------------|-------------|----------------------|--------------|
| S-50      | `omb-pp-12-50`           | pp-12                            | 1000 B       | 50 MB/s     | 1 / 3                | both         |
| S-150     | `omb-pp-12-150`          | pp-12                            | 1000 B       | 150 MB/s    | 1 / 3                | both         |
| S-300     | `omb-pp-12-300`          | pp-12                            | 1000 B       | 300 MB/s    | 3 / 5                | both         |
| S-450     | `omb-pp-12-450`          | pp-12                            | 1000 B       | 450 MB/s    | 1 / 3                | both         |
| S-600     | `omb-pp-12-600`          | pp-12                            | 1000 B       | 600 MB/s    | 1 / 3                | both         |
| S-800     | `omb-pp-12-800`          | pp-12                            | 1000 B       | 800 MB/s    | 1 / 3                | both         |
| S-MAX     | `omb-pp-12-max`          | pp-12                            | 1000 B       | max rate    | 1 / 5                | both         |
| B-300     | `omb-bp-48-300`          | bp-48                            | 1000 B       | 300 MB/s    | 3 / 5                | both         |
| B-MAX     | `omb-bp-48-max`          | bp-48                            | 1000 B       | max rate    | 1 / 5                | both         |
| M-100-MAX | `omb-pp-12-100b-max`     | pp-12                            | 100 B        | max rate    | 1 / 5                | default      |
| M-100-FIX | `omb-pp-12-100b-fix`     | pp-12                            | 100 B        | 195 MB/s    | 1 / 3                | default      |
| M-4K-MAX  | `omb-pp-12-4kb-max`      | pp-12                            | 4 KiB        | max rate    | 1 / 5                | default      |
| M-4K-FIX  | `omb-pp-12-4kb-fix`      | pp-12                            | 4 KiB        | 1007.6 MB/s | 1 / 3                | default      |
| M-64K-MAX | `omb-pp-12-64kb-max`     | pp-12                            | 64 KiB       | max rate    | 1 / 5                | default      |
| P-48      | `omb-part-48-300`        | part-48                          | 1000 B       | 300 MB/s    | 1 / 3                | default      |
| P-144     | `omb-part-144-300`       | part-144                         | 1000 B       | 300 MB/s    | 1 / 3                | default      |
| P-288     | `omb-part-288-300`       | part-288                         | 1000 B       | 300 MB/s    | 1 / 3                | both         |
| T-100     | `omb-topics-100-300`     | 100 topics, otherwise pp-12      | 1000 B       | 300 MB/s    | 1 / 3                | default      |
| F-3       | `omb-pp-12-fanout-3-200` | pp-12 with three consumer groups | 1000 B       | 200 MB/s    | 1 / 3                | default      |
| C-DRAIN   | `omb-drain-48-300`       | part-48 with a 200 GiB backlog   | 1000 B       | 300 MB/s    | 1 / 2                | default      |
| R-200K    | `omb-rp-100-1kb-200k`    | rp-100                           | 1 KiB        | 204.8 MB/s  | 1 / 5                | both         |
| R-500K    | `omb-rp-100-1kb-500k`    | rp-100                           | 1 KiB        | 512 MB/s    | 1 / 5                | both         |
| R-1000K   | `omb-rp-100-1kb-1000k`   | rp-100                           | 1 KiB        | 1024 MB/s   | 1 / 5                | both         |
| R-MAX     | `omb-rp-100-1kb-max`     | rp-100                           | 1 KiB        | max rate    | 1 / 5                | both         |
| R-288     | `omb-rp-288-1kb-1000k`   | rp-288                           | 1 KiB        | 1024 MB/s   | 1 / 5                | both         |

M-100-FIX and M-4K-FIX run at half of the M-100-MAX and M-4K-MAX results of iggy-server 0.10.0 on three `i4i.4xlarge` nodes, rounded down.
On other hardware, set `producerRate` to half of your own result and change the MB/s figure in `name` to match.

In C-DRAIN, OMB pauses the consumers after the warm-up until the producers wrote 200 GiB.
Then the consumers read the backlog while the producers keep writing, and the test time counts from the end of the drain.
The coordinator log gives the drain time in the line `Completed backlog draining in N s`.

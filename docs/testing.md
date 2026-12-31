<h1 align = 'center'>
  Asyncio Tests
</h1>

<p align = 'center'>
  How to run the tests , the stress tests and the benchmarks , online or offline , on Revolt and on Swoole
</p>

* * *

## 🧩 Overview

The suite needs no test framework and no network , `tests/run.php` is the whole runner

- Every protocol is tested against a mock server that runs inside the test process : DNS , TLS , SOCKS5 and HTTP proxies , HTTP/1.1 , HTTP/2 , WebSocket , NATS with JetStream , MQTT , AMQP and Kafka
- Tests that need a real server ( MySQL , MariaDB , PostgreSQL , MongoDB , Redis , NATS , MQTT , AMQP , Kafka ) look for it on `127.0.0.1` and are **skipped** when it does not answer
- The same files run on **Revolt** and on **Swoole** , one option picks the driver
- Composer is not needed , see [Running offline](#-running-offline)

| File | What it covers |
|------------|------------|
| `tests/ConcurrencyTest.php` | futures , tasks , cancellation , task groups , combinators , flows and the `Sync` primitives |
| `tests/LoopTest.php` | timers , queued and deferred callbacks , stream and signal watchers , suspensions , `exit` , the error handler and running the loop more than once |
| `tests/FileTest.php` | the file helpers on plain paths , stream wrappers and phar archives , inside and outside of a task |
| `tests/SocketTest.php` | TCP , UDP , unix sockets , TLS , the server , buffered connections , proxies , the connector and the pool |
| `tests/DnsTest.php` | the resolver , the wire format , caching , search domains , TCP fallback , DNS over TLS and DNSSEC |
| `tests/HttpTest.php` | the HTTP client and server , HPACK , HTTP/2 , cookies , authentication , multipart , the router , middleware and WebSocket |
| `tests/ProcessTest.php` | processes , their streams , signals , limits and the worker pool |
| `tests/MessagingTest.php` | the NATS , MQTT , AMQP and Kafka clients against mock brokers and real brokers |
| `tests/MySQLTest.php` , `PostgreSQLTest.php` , `RedisTest.php` , `MongoDBTest.php` , `PoolTest.php` | the database drivers against real servers |
| `tests/SQLiteTest.php` | the SQLite engine , compared with `ext-sqlite3` when it is installed , the text of floats only when that is SQLite 3.53 or newer |
| `tests/StressTest.php` | thousands of tasks , timers , connections , requests and messages at once |

* * *

## 🏁 Running the tests

```bash
php tests/run.php

php tests/run.php --driver=both
```

The last line of a run is the summary

```
Revolt driver , PHP 8.4.1
103 passed , 0 failed , 58 skipped , 8183 assertions , 59.74 s , 172.3 MB
```

The exit code is `0` when nothing failed , `1` when a test failed and `2` when the runner could not start

### Options

| Option | Meaning |
|------------|------------|
| `filter ...` | Only the tests whose name contains one of the given texts , `php tests/run.php 'http : ' kafka` |
| `--driver=NAME` | `revolt` , `swoole` or `both` , without it the loop picks Swoole when the extension is loaded and Revolt otherwise |
| `--swoole=PATH` | The Swoole extension to load when PHP does not load it itself , `--swoole=/path/to/swoole.so` |
| `--file=NAMES` | Only these test files , `--file=Http,Messaging` |
| `--exclude=TEXTS` | Skip the tests whose name contains one of these texts , separated by commas |
| `--timeout=SECONDS` | The time limit of one test , `60` by default |
| `--repeat=TIMES` | Run every selected test several times , useful to catch a flaky test |
| `--stress=FACTOR` | Multiply the size of the stress tests , `1` by default , `0.1` for a quick run and `5` for a heavy one |
| `--stop` | Stop after the first failure |
| `--list` | Print the names of the selected tests and run nothing |
| `--services` | Print the real servers the tests look for and whether they answer |
| `--verbose` | Print the trace of every failure |
| `--help` | Print the options |

```bash
php tests/run.php --list --file=Process,Stress

php tests/run.php 'nats : ' 'mqtt : ' --driver=swoole --stop --verbose

php tests/run.php --file=Stress --stress=3 --timeout=180

php tests/run.php --exclude=curl,sqlite --repeat=5
```

`--driver=both` runs the suite twice in two PHP processes , first on Revolt and then on Swoole , and fails when one of them fails

`--driver=swoole` starts PHP again with the extension when it is not loaded yet , so `php tests/run.php --driver=swoole --swoole=/usr/lib/php/modules/swoole.so` works with a plain `php` binary

### Environment

| Variable | Meaning |
|------------|------------|
| `ASYNCIO_TEST_DRIVER` | Same as `--driver` |
| `ASYNCIO_TEST_TIMEOUT` | Same as `--timeout` |
| `ASYNCIO_STRESS` | Same as `--stress` |
| `ASYNCIO_SWOOLE` | Same as `--swoole` |
| `ASYNCIO_REVOLT` | The directory of a copy of `revolt/event-loop` when it is not in `vendor` |
| `ASYNCIO_DRIVER` | Read by the library itself , `revolt` or `swoole` , see [Revolt and Swoole](../README.md#-revolt-and-swoole) |

### Windows

The `windows` job of `.github/workflows/tests.yml` runs the whole suite on Revolt with PHP 8.4

- A connection to a closed port is refused only after about 2 seconds there , the tests that wait for a refusal give it `Suite::REFUSAL` more seconds
- Timers are as coarse as the system clock , about 15 ms , the tests that count ticks ask for fewer when `Suite::WINDOWS` is set
- Signals and resource limits are not available there , their tests are skipped

* * *

## 📴 Running offline

Nothing in the suite opens a connection to the internet , the mock servers listen on `127.0.0.1` with a random port and the certificates for TLS are generated in the temporary directory

Composer is not needed either. `tests/bootstrap.php` loads the library straight from `src` and the helper files listed in `composer.json` , so the code that is tested is always the code in this folder

- With `ext-swoole` loaded nothing else is needed
- On Revolt the event loop is taken from `vendor/revolt/event-loop` when it is there , otherwise point `ASYNCIO_REVOLT` at any copy of `revolt/event-loop` on your disk , its root or its `src` folder

```bash
php tests/run.php

ASYNCIO_REVOLT=/path/to/revolt/event-loop php tests/run.php

php -d extension=swoole tests/run.php --driver=swoole
```

A copy of `revolt/event-loop` is a plain directory of PHP files , downloading its archive once is enough. Worker processes of the tests load the same `tests/bootstrap.php` , so they need no Composer either

* * *

## 🗄️ Real servers

A test of a real server connects to the address from its variable , or to the default , and is skipped when nothing answers there

| Variable | Default |
|------------|------------|
| `ASYNCIO_MYSQL` | `mysql://asyncio:secret@127.0.0.1:3306/asyncio` |
| `ASYNCIO_MARIADB` | `mysql://asyncio:secret@127.0.0.1:3307/asyncio` |
| `ASYNCIO_POSTGRESQL` | `postgresql://asyncio:secret@127.0.0.1:5432/asyncio` |
| `ASYNCIO_MONGODB` | `mongodb://127.0.0.1:27017/asyncio` |
| `ASYNCIO_REDIS` | `redis://127.0.0.1:6379` |
| `ASYNCIO_REDIS_AUTH` | `redis://:secret@127.0.0.1:6380/2` |
| `ASYNCIO_REDIS_TLS` | `rediss://:secret@127.0.0.1:6381?verify=0` |
| `ASYNCIO_NATS` | `nats://127.0.0.1:4222` |
| `ASYNCIO_MQTT` | `mqtt://127.0.0.1:1883` |
| `ASYNCIO_AMQP` | `amqp://guest:guest@127.0.0.1:5672` |
| `ASYNCIO_KAFKA` | `kafka://127.0.0.1:9092` |

```bash
php tests/run.php --services

ASYNCIO_NATS=nats://127.0.0.1:14222 ASYNCIO_KAFKA=kafka://127.0.0.1:19092 php tests/run.php 'real'

docker run -d -p 4222:4222 nats:2 -js
docker run -d -p 1883:1883 eclipse-mosquitto:2 mosquitto -c /mosquitto-no-auth.conf
docker run -d -p 5672:5672 rabbitmq:3
docker run -d -p 9092:9092 apache/kafka:3.9.0
```

RabbitMQ only lets `guest` in from its own machine , so through a published container port create a user with `-e RABBITMQ_DEFAULT_USER=asyncio -e RABBITMQ_DEFAULT_PASS=secret` and set `ASYNCIO_AMQP=amqp://asyncio:secret@127.0.0.1:5672`

The interoperability test of the HTTP stack uses `curl` and `node` when they are installed and is skipped otherwise

The workflow in `.github/workflows/tests.yml` runs the whole suite on PHP 8.4 with the Revolt driver and with the Swoole driver against containers of all of these servers

* * *

## 🏋️ Stress tests

`tests/StressTest.php` is part of the normal run , with the default size it takes about five seconds

| Test | Default size |
|------------|------------|
| tasks and timers | 5000 tasks , 5000 timers of which half are cancelled , 5000 sleeping tasks cancelled at once |
| a slow task never holds back the fast ones | 2000 fast tasks beside a slow one , a worker that blocks for 300 ms , a slow peer on a socket |
| queues , channels , semaphores and mutexes | 40 producers with 250 items each on a queue of 16 , 2000 hand overs on a channel , 600 jobs on 8 permits |
| TCP and TLS connections | 300 connections , 128 at once , 5 round trips of 4 KB each , 60 TLS connections |
| HTTP/1.1 and HTTP/2 | 600 requests per protocol , 32 at once , beside a slow request |
| processes and workers | 24 commands , 400 tasks on 4 workers |
| messaging | 3000 NATS messages and 1000 messages each over MQTT , AMQP and Kafka |
| memory | 20 rounds of queue and HTTP work that must not keep more than 1 MB |

Every stress test also measures how long the loop was held and fails when a timer of 5 ms fires more than half a second late

```bash
php tests/run.php --file=Stress

php tests/run.php --file=Stress --stress=5 --timeout=300 --driver=both

ASYNCIO_STRESS=0.1 php tests/run.php
```

With the Revolt driver and without `ext-ev` , `ext-event` or `ext-uv` the loop uses `stream_select` , which can not watch descriptors above 1024. Keep `--stress` low enough for that , install one of the extensions or use Swoole for more connections at once

* * *

## 📈 Benchmarks

`tests/bench.php` measures the library on `127.0.0.1` , the clients and the servers share one process and one loop , so the numbers are the cost of both sides together

```bash
php tests/bench.php

php tests/bench.php --driver=both --swoole=/path/to/swoole.so

php tests/bench.php http1 http2 --rounds=5

php tests/bench.php --scale=0.2 --json
```

| Option | Meaning |
|------------|------------|
| `name ...` | Only these benchmarks , see `--list` |
| `--driver=NAME` | `revolt` , `swoole` or `both` , `both` prints the two side by side with the ratio |
| `--swoole=PATH` | The Swoole extension to load when PHP does not load it itself |
| `--scale=FACTOR` | Multiply the amount of work , `1` by default , also `ASYNCIO_BENCH_SCALE` |
| `--rounds=TIMES` | Run every benchmark several times and keep the best round , `3` by default |
| `--json` | Print the numbers as JSON |
| `--list` | Print the names of the benchmarks |

| Benchmark | What it measures |
|------------|------------|
| `tasks` | spawning , suspending and waking tasks and the memory one suspended task keeps |
| `switch` | context switches through a channel and through the loop |
| `timers` | scheduling and firing one shot timers |
| `latency` | how late a task sleeping for 5 ms wakes up while two thousand tasks keep the loop busy |
| `queue` | items through a bounded queue with four producers and four consumers |
| `connections` | TCP connections opened per second and the memory of connections kept open |
| `tcp` | bytes echoed over TCP and small request and reply round trips |
| `tls` | TLS handshakes per second and encrypted bytes echoed |
| `http1` | requests per second and body throughput over HTTP/1.1 with keep-alive |
| `http2` | requests per second and body throughput over HTTP/2 on one connection |
| `database` | queries per second on SQLite and on every real database server that answers |
| `workers` | tasks through the worker pool and processes started per second |
| `messaging` | messages published and delivered by the NATS , MQTT , AMQP and Kafka clients through the mock brokers |

### A reference run

Measured with `php tests/bench.php --driver=both --rounds=2` on a virtual machine with 4 cores of an Intel Xeon at 2.3 GHz , PHP 8.3.6 without JIT , Swoole 6.0.2 and Revolt on `stream_select`. The numbers only say how the two drivers compare on that machine , run the script on your own hardware before relying on any of them

| Benchmark | Metric | Revolt | Swoole |
|------------|------------|------------:|------------:|
| tasks | spawn and await ( tasks/s ) | 610 631 | 700 083 |
| | wake and finish ( tasks/s ) | 77 422 | 379 139 |
| | memory of a suspended task ( KB ) | 19.6 | 11.3 |
| switch | through a channel ( switches/s ) | 966 416 | 2 159 730 |
| | through the loop ( switches/s ) | 289 059 | 3 554 |
| timers | scheduled and fired ( timers/s ) | 168 388 | 290 121 |
| latency | median delay of a wake up ( ms ) | 12.6 | 3.1 |
| | 99th percentile ( ms ) | 23.6 | 5.4 |
| queue | items ( items/s ) | 2 427 800 | 969 697 |
| connections | connect , one byte each way , close ( conn/s ) | 5 362 | 9 766 |
| | kept open at once | 400 | 1 000 |
| | memory of an open pair ( KB ) | 21.3 | 82.0 |
| tcp | echoed over 1 connection ( MB/s ) | 1 044 | 1 124 |
| | round trips of 32 bytes ( trips/s ) | 32 768 | 83 241 |
| tls | handshake , one byte each way , close ( conn/s ) | 234 | 260 |
| | echoed over 4 connections ( MB/s ) | 449 | 590 |
| http1 | requests , 64 at once ( req/s ) | 3 534 | 5 314 |
| | requests , one at a time ( req/s ) | 5 126 | 7 892 |
| | download , 4 bodies ( MB/s ) | 547 | 461 |
| http2 | requests , 64 at once on 1 connection ( req/s ) | 7 229 | 4 774 |
| | requests , one at a time ( req/s ) | 6 346 | 6 277 |
| | download , 4 bodies ( MB/s ) | 407 | 415 |
| database | sqlite inserts in one transaction ( rows/s ) | 41 709 | 22 095 |
| | sqlite lookups , 32 tasks ( queries/s ) | 33 262 | 32 260 |
| workers | small tasks on 4 workers ( tasks/s ) | 6 833 | 6 459 |
| | processes started and reaped ( proc/s ) | 487 | 573 |
| messaging | nats delivered ( msg/s ) | 157 220 | 126 338 |
| | mqtt qos 1 delivered ( msg/s ) | 11 796 | 13 043 |
| | amqp confirmed delivered ( msg/s ) | 10 597 | 10 566 |
| | kafka acks all delivered ( msg/s ) | 13 809 | 17 627 |

What the run shows

- A sleep of zero seconds costs a millisecond on Swoole because its timers have that resolution , that is the `through the loop` line. Hand overs through a `Channel` or a `Queue` do not go through a timer
- The latency of the loop under two thousand busy tasks stays in the low milliseconds on Swoole and around a dozen milliseconds on Revolt with `stream_select`
- HTTP/2 answers 64 concurrent requests on a single connection , HTTP/1.1 needs 64 connections for the same work
- The messaging numbers include the mock broker , which is written in PHP and shares the loop , a real broker on another core is faster
- The held connections stop at 400 on Revolt in this run because `stream_select` can not go past descriptor 1024

* * *

## ✍️ Writing a test

A test is a name and a closure in any `tests/*Test.php` file , it runs inside a task so it can await anything

```php
<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use function Tak\Asyncio\delay;

test('example : a delay takes about as long as it says',function() : void {
    $started = microtime(true);
    delay(0.05);
    truthy(microtime(true) - $started >= 0.04);
    same(4,2 + 2);
    throws(\LogicException::class,fn() : never => throw new \LogicException('boom'),'boom');
});
```

| Helper | Purpose |
|------------|------------|
| `test($name,$callback)` | Register a test |
| `skip($reason)` | Skip the current test |
| `truthy($value,$message)` , `same($expected,$actual,$message)` | Assertions |
| `throws($class,$callback,$contains)` | Expect an exception , returns it |
| `eventually($condition,$timeout,$message)` | Wait until a condition holds |
| `serve($handler)` | Start a TCP mock server and return its port |
| `relay($dsn,$chunk,$pause,$tap)` | Put a slow or cutting proxy in front of a real server |
| `certificates()` | A certificate authority , server and client certificates for TLS tests |
| `Suite::dsn($name)` | The address of a real server , skips the test when it does not answer |
| `Suite::scale($amount,$minimum)` | An amount multiplied by `--stress` |
| `Suite::$servers []= $object` | Anything with a `close()` method that must be closed after the test |

The mock brokers live in `tests/fixtures/brokers.php` ( `NatsBroker` , `MqttBroker` , `AmqpBroker` , `KafkaBroker` ) and the tasks of the worker tests in `tests/fixtures/tasks.php`
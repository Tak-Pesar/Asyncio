<p align = 'center'>
  <img src = 'https://skillicons.dev/icons?i=php' alt = 'Asyncio'>
</p>

<h1 align = 'center'>
  Asyncio
</h1>

<p align = 'center'>
  <strong>Modern Async Foundations for PHP</strong>
</p>

<p align = 'center'>
  High-performance asynchronous framework for PHP with support for
  <strong>Revolt</strong> and <strong>Swoole</strong>
</p>

<p align = 'center'>
  <img src = 'https://img.shields.io/github/license/TakNone/asyncio?style=for-the-badge'>
  <img src = 'https://img.shields.io/packagist/php-v/taknone/asyncio?style=for-the-badge&logo=php'>
  <img src = 'https://img.shields.io/packagist/v/taknone/asyncio?style=for-the-badge&logo=composer'>
  <img src = 'https://img.shields.io/github/stars/TakNone/asyncio?style=for-the-badge'>
</p>

* * *

## ✨ Features

- High-performance asynchronous execution for modern PHP projects
- Event-loop driven architecture
- Compatible with **Revolt** and **Swoole** , one API on Fibers and on Coroutines
- Structured concurrency : tasks , cancellation , task groups , combinators , flows and synchronization primitives
- Non-blocking sockets with **TLS** , servers , proxies , connection pools and a native **DNS** resolver
- **HTTP/1.1** and **HTTP/2** client and server with routing , middleware and **WebSocket**
- Child processes with non-blocking streams and a **worker pool** for blocking work
- Native async drivers for **MySQL / MariaDB** , **PostgreSQL** , **Redis** , **MongoDB** and **SQLite** written in pure PHP
- Native async clients for **NATS** , **MQTT** , **RabbitMQ** and **Kafka** written in pure PHP
- Non-blocking file and stream utilities
- No third-party runtime library besides `revolt/event-loop` , no cURL , no PDO , no FFI and no external binary
- MIT licensed and easy to integrate into existing codebases

* * *

## 🛠️ Requirements

- PHP **8.4** or higher
- `revolt/event-loop : ^1.0`
- `ext-sockets`
- Optional : `ext-swoole` for high-performance coroutine support
- Optional : `ext-openssl` for TLS , DNSSEC and the SHA-2 based database authentication
- Optional : `ext-pcntl` and `ext-posix` for better signal handling and resource limits of child processes
- Optional : `ext-zlib` for compressed HTTP bodies and Kafka batches
- Optional : `ext-ev` , `ext-event` or `ext-uv` for Revolt with more than 1024 open descriptors

* * *

## 📦 Installation

Install via Composer :

```bash
composer require taknone/asyncio
```

### Optional Extensions

```bash
pecl install swoole
```

| Extension | Purpose |
|------------|------------|
| Swoole | High-performance coroutine runtime |
| OpenSSL | TLS everywhere |
| PCNTL / POSIX | Better signal handling and process limits |

* * *

## 🏁 Getting Started

The library is designed to be used with async-friendly code, event loops, Fibers, and non-blocking I/O

```php
<?php

require 'vendor/autoload.php';

use function Tak\Asyncio\async;
use function Tak\Asyncio\delay;

use Tak\Asyncio\TimeoutCancellation;

$future = async(function () : void {
    echo 'Background task initialized' , PHP_EOL;
    delay(1.5);
    echo 'Background task completed' , PHP_EOL;
});

echo 'Main execution continues without blocking.' , PHP_EOL;

$future->await(new TimeoutCancellation(2));

echo 'Future resolved successfully' , PHP_EOL;
```

* * *

## 📚 Documentation

| Guide | Covers |
|------------|------------|
| [docs/concurrency.md](docs/concurrency.md) | Futures , tasks , cancellation , `TaskGroup` , `all()` / `race()` / `map()` / `retry()` , `Flow` , `Mutex` , `Semaphore` , `Queue` , `Channel` and the loop |
| [docs/network.md](docs/network.md) | Sockets , TLS , `Server` , buffered connections , the connector , SOCKS and HTTP proxies , pools and DNS with DNSSEC |
| [docs/http.md](docs/http.md) | The HTTP client and server , HTTP/2 , the router , middleware , cookies , uploads and WebSocket |
| [docs/process.md](docs/process.md) | Child processes , their streams , limits and the worker pool |
| [docs/messaging.md](docs/messaging.md) | NATS with JetStream , MQTT 3.1.1 and 5.0 , AMQP 0-9-1 and Kafka |
| [docs/database.md](docs/database.md) | MySQL / MariaDB , PostgreSQL , Redis , MongoDB and SQLite |
| [docs/testing.md](docs/testing.md) | Running the tests , every option of the runner , offline use , stress tests and benchmarks |

Every guide ends with what is **not** supported , nothing is claimed that the code does not do

* * *

## 🧵 Concurrency

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\TaskGroup;

use Tak\Asyncio\Sync\Semaphore;

use function Tak\Asyncio\map;

use function Tak\Asyncio\async;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\timeout;

async(function() : void {
    $squares = map(range(1,100),function(int $number) : int {
        delay(0.01);
        return $number * $number;
    },concurrency : 10);

    $pair = TaskGroup::scope(function(TaskGroup $group) : array {
        $first = $group->spawn(fn() : string => 'one');
        $second = $group->spawn(fn() : string => 'two');
        return [$first->await(),$second->await()];
    });

    $limit = new Semaphore(2);
    $limit->use(fn() : null => delay(0.1));

    echo timeout(fn() : string => 'fast enough',1.5) , PHP_EOL;
});

Loop::run();
```

A slow task never holds the others , a failed task of a group cancels its siblings , and every wait takes a timeout and a `Cancellation`. More in [docs/concurrency.md](docs/concurrency.md)

* * *

## 🔌 Network

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\Socket\Server;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Socket\StreamSocket;

use function Tak\Asyncio\async;

use function Tak\Asyncio\Dns\resolve;

use function Tak\Asyncio\Socket\connectTls;

async(function() : void {
    $server = Server::listen('127.0.0.1',9000,maxConnections : 1000);
    $server->start(function(StreamSocket $client) : void {
        $client->write(strtoupper(strval($client->read(null,5))));
    });

    print_r(resolve('example.org'));

    $socket = connectTls('example.org',443,new TlsContext(alpn : ['http/1.1']),10);
    $socket->write("HEAD / HTTP/1.1\r\nHost: example.org\r\nConnection: close\r\n\r\n");
    echo $socket->read(null,10);
    $socket->close();
    $server->close();
});

Loop::run();
```

TCP , UDP , unix sockets , TLS 1.2 and 1.3 with ALPN , SNI and client certificates , SOCKS5 / SOCKS4 / HTTP proxies and chains , and a resolver that speaks UDP , TCP , DNS over TLS and DNS over HTTPS. More in [docs/network.md](docs/network.md)

* * *

## 🌍 HTTP

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\Http\Router;

use Tak\Asyncio\Http\Request;

use Tak\Asyncio\Http\WebSocket;

use function Tak\Asyncio\async;

use function Tak\Asyncio\Http\get;

use function Tak\Asyncio\Http\serve;

async(function() : void {
    $router = new Router;
    $router->get('/',fn() : string => 'hello');
    $router->get('/users/{id:\d+}',fn(Request $request) : array => ['id'=>intval($request->getParam('id'))]);
    $router->websocket('/echo',function(WebSocket $socket) : void {
        foreach($socket as $message){
            $socket->send($message);
        }
    });
    $server = serve($router,'127.0.0.1',8080);

    $response = get('http://127.0.0.1:8080/users/7');
    echo $response->getStatus() , ' ' , $response->read() , PHP_EOL;
    $server->close();
});

Loop::run();
```

The client pools connections , follows redirects , keeps cookies , retries , authenticates and multiplexes over HTTP/2. The server streams bodies in both directions , enforces limits and closes gracefully. More in [docs/http.md](docs/http.md)

* * *

## ⚙️ Processes and Workers

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use function Tak\Asyncio\async;

use function Tak\Asyncio\Process\run;

use function Tak\Asyncio\Process\offload;

async(function() : void {
    echo run(['php','-v'],timeout : 5)->stdout;

    echo offload('hash_file','sha256',__FILE__) , PHP_EOL;
});

Loop::run();
```

`offload()` runs a blocking function in a worker process , so the loop keeps serving while it computes. Closures can not be sent to a worker , use a function name , a static method or an invokable object. More in [docs/process.md](docs/process.md)

* * *

## 📨 Messaging

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\Messaging\Message;

use function Tak\Asyncio\async;

use function Tak\Asyncio\Messaging\connect;

async(function() : void {
    $client = connect('nats://127.0.0.1:4222');
    $client->subscribe('events',function(Message $message) : void {
        echo $message->topic , ' ' , $message->body , PHP_EOL;
        $message->ack();
    });
    $client->publish('events','hello');
});

Loop::run();
```

Replace the address with `mqtt://127.0.0.1:1883` , `amqp://guest:guest@127.0.0.1:5672` or `kafka://127.0.0.1:9092` and the code stays the same. A Kafka consumer starts at the `latest` offset , pass `offset : 'earliest'` to `subscribe()` to also read what was published before it was assigned its partitions

| Broker | Scheme | Highlights |
|------------|------------|------------|
| NATS | `nats://` , `tls://` | Wildcards , queue groups , headers , requests , reconnect with a bounded buffer , JetStream streams and pull consumers |
| MQTT | `mqtt://` , `mqtts://` | Versions 5.0 and 3.1.1 , QoS 0 / 1 / 2 , retained messages , wills , persistent sessions |
| RabbitMQ | `amqp://` , `amqps://` | AMQP 0-9-1 , publisher confirms , returns , transactions , prefetch , recovery of the topology after a reconnect |
| Kafka | `kafka://` , `kafkas://` | Batching producer , consumer groups with rebalancing , SASL `PLAIN` and `SCRAM` , gzip |

More in [docs/messaging.md](docs/messaging.md)

* * *

## 🗄️ Databases

The database layer speaks every wire protocol natively , it needs no `PDO` , `mysqli` , `pgsql` , `mongodb` , `redis` or `sqlite3` extension and no extra Composer package

| Database | Scheme | Highlights |
|------------|------------|------------|
| MySQL / MariaDB | `mysql://` | `mysql_native_password` , `caching_sha2_password` , TLS , prepared statements , multiple result sets |
| PostgreSQL | `postgresql://` | `SCRAM-SHA-256` , MD5 , TLS , simple and extended protocol , `LISTEN` / `NOTIFY` |
| Redis | `redis://` , `rediss://` | RESP2 and RESP3 , pipelining , `MULTI` , Pub/Sub , push messages |
| MongoDB | `mongodb://` | `OP_MSG` , native BSON , `SCRAM-SHA-1` / `SCRAM-SHA-256` , CRUD , cursors , bulk writes |
| SQLite 3 | `sqlite:` | Pure PHP engine on the real file format , rollback journal , a subset of SQL |

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\Database\Transaction;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\Database\connect;

use function Tak\Asyncio\Database\pool;

async(function() : void {
    $db = connect('mysql://user:secret@127.0.0.1:3306/app');
    $db->query('INSERT INTO users (name,age) VALUES (?,?)',['Tak',25]);
    $statement = $db->prepare('SELECT name FROM users WHERE id = :id');
    echo $statement->execute(['id'=>1])->value() , PHP_EOL;
    $db->transaction(function(Transaction $transaction) : void {
        $transaction->query('UPDATE accounts SET balance = balance - 10 WHERE id = ?',[1]);
        $transaction->query('UPDATE accounts SET balance = balance + 10 WHERE id = ?',[2]);
    });
    $db->close();

    $pool = pool('postgresql://user:secret@127.0.0.1/app',max : 5);
    $futures = array();
    foreach(range(1,10) as $number){
        $futures []= async(fn() : mixed => $pool->query('SELECT $1::int , pg_sleep(0.2)',[$number])->value());
    }
    var_dump(await($futures));
    $pool->close();

    $redis = connect('redis://127.0.0.1:6379');
    $redis->set('key','value','EX',60);
    echo $redis->get('key') , PHP_EOL;
    $redis->close();
});

Loop::run();
```

The same code runs unchanged on **Revolt** and on **Swoole**

Known limits in short : the SQLite engine is cooperative rather than truly non-blocking on Revolt and supports a subset of SQL , the MongoDB driver talks to a single server without sessions or transactions , Redis Cluster and Sentinel are not handled

Everything else , including configuration , TLS , streaming , cancellation , errors , the limits of every driver and what has been verified so far is described in [docs/database.md](docs/database.md)

* * *

## 🔁 Revolt and Swoole

The driver is picked when the loop is used for the first time : **Swoole** when the extension is loaded in the CLI and **Revolt** otherwise. To choose yourself :

```php
use Tak\Asyncio\Loop;

Loop::set('revolt');

echo Loop::name() , PHP_EOL;
```

```bash
ASYNCIO_DRIVER=revolt php app.php
```

- `Loop::set()` takes `revolt` , `swoole` or a `Driver` and must be called before anything else touches the loop
- Every feature in this README works on both drivers and is tested on both
- Use **Revolt** when you want a standards-friendly event loop , with `ext-ev` , `ext-event` or `ext-uv` once more than 1024 descriptors are open
- Use **Swoole** when you want coroutine-based high-performance execution
- On Swoole a task runs at once until it suspends for the first time and the shortest sleep is one millisecond , on Revolt a task starts on the next tick
- On Swoole waiting is only possible inside a coroutine , so put the code in `async()` and call `Loop::run()` , awaiting at the top level of a script works on Revolt only

* * *

## 🧪 Tests

```bash
php tests/run.php

php tests/run.php --driver=both

php tests/run.php 'http : ' kafka --stop --verbose

php tests/run.php --file=Stress --stress=3

php tests/bench.php --driver=both
```

- The suite needs no test framework and no network , every protocol is tested against a mock server inside the test process
- Tests of real servers ( databases and brokers ) are skipped when the server does not answer on `127.0.0.1` , `php tests/run.php --services` shows which ones do
- Composer is not needed : the runner loads the library from `src` and Revolt from `vendor/revolt/event-loop` or from `ASYNCIO_REVOLT=/path/to/revolt/event-loop` , with `ext-swoole` not even that
- `php tests/run.php --help` lists every option , [docs/testing.md](docs/testing.md) explains them , the stress tests and the benchmarks

* * *

## 🚧 Limits

The short list , every guide has the long one

- One thread : code that blocks or computes for long holds every task , move it to a worker with `Process\offload()`
- HTTP/3 , QUIC , Brotli , HTTP/2 server push and the `h2c` upgrade are not implemented
- DNSSEC validates positive answers only
- TLS 1.0 and 1.1 are refused
- No pseudo terminals and no process groups for child processes , on Windows only the Revolt loop is available and signals and resource limits are not
- NATS without NKey / JWT , MQTT without enhanced authentication , Kafka with gzip only and without the idempotent or transactional producer
- The SQLite engine is cooperative rather than truly non-blocking on Revolt and supports a subset of SQL , the MongoDB driver talks to a single server without sessions or transactions , Redis Cluster and Sentinel are not handled

* * *

## 💈 Project Structure

This package is autoloaded through PSR-4 with the `Tak\\Asyncio\\` namespace and includes helper files for :

- `src/functions.php`
- `src/File/functions.php`
- `src/Socket/functions.php`
- `src/Dns/functions.php`
- `src/Http/functions.php`
- `src/Process/functions.php`
- `src/Messaging/functions.php`
- `src/ByteStream/functions.php`
- `src/Database/functions.php`

That layout is ideal for helper-based async APIs that cover core runtime, file, socket, DNS, HTTP, process, messaging, stream, and database operations

* * *

## ⁉️ Why Asyncio

Asyncio is built for developers who want a clean async layer without sacrificing PHP performance or portability. It is a good fit for :

- async services
- background workers
- socket servers
- HTTP APIs and WebSocket services
- message consumers and producers
- file streaming
- database-heavy services without blocking extensions
- high-concurrency I/O
- coroutine-based applications

* * *

## ⚡ Usage Notes

- Keep I/O non-blocking to get the best results
- Prefer async helpers instead of direct blocking calls inside loop-driven code
- Give queues , pools and task groups a bound when the producer can be faster than the consumer
- Pass a timeout or a `Cancellation` to calls that wait on the network

* * *

## Contributing

Contributions are welcome. Please keep changes consistent with the existing architecture, naming style, and async-first design

* * *


## 📜 License

This project is licensed under the [MIT License](LICENSE)
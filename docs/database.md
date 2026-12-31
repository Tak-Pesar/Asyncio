<h1 align = 'center'>
  Asyncio Database
</h1>

<p align = 'center'>
  Native asynchronous database drivers written in pure PHP on top of the Asyncio loop
</p>

* * *

## 🧩 Overview

Every driver in `Tak\Asyncio\Database` speaks the wire protocol of its database by itself

- No `PDO` , `mysqli` , `pgsql` , `mongodb` , `redis` or `sqlite3` extension is used
- No Composer package besides `revolt/event-loop` is required
- No external binary , shell command or FFI is involved
- All network traffic goes through `Tak\Asyncio\Socket\StreamSocket` , so the same code runs on **Revolt** and on **Swoole**

| Database | Class | Scheme | Transport |
|------------|------------|------------|------------|
| MySQL / MariaDB | `Database\MySQL` | `mysql://` , `mariadb://` | TCP , unix socket , TLS |
| PostgreSQL | `Database\PostgreSQL` | `postgresql://` , `postgres://` , `pgsql://` | TCP , TLS , unix socket ( untested ) |
| Redis | `Database\Redis` | `redis://` , `rediss://` | TCP , TLS , unix socket ( untested ) |
| MongoDB | `Database\MongoDB` | `mongodb://` | TCP , TLS |
| SQLite 3 | `Database\SQLite` | `sqlite:` | local file , memory |

* * *

## 🛠️ Requirements

- PHP **8.4** or higher
- `revolt/event-loop : ^1.0`
- `ext-openssl` for TLS , `caching_sha2_password` over plain TCP and `sha256_password`
- Optional : `ext-swoole` , the Swoole driver is picked automatically when the extension is loaded in the CLI

* * *

## 🔌 Connecting

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use function Tak\Asyncio\async;

use function Tak\Asyncio\Database\connect;

async(function() : void {
    $db = connect('mysql://user:secret@127.0.0.1:3306/app');
    $result = $db->query('SELECT id , name FROM users WHERE age > ?',[18]);
    foreach($result as $row){
        echo $row['id'] , ' ' , $row['name'] , PHP_EOL;
    }
    $db->close();
});

Loop::run();
```

`connect()` opens the connection right away , `create()` returns a lazy connection which connects on its first operation

```php
use Tak\Asyncio\Database\Config;

use Tak\Asyncio\Database\MySQL;

use Tak\Asyncio\Socket\TlsContext;

use function Tak\Asyncio\Database\create;

$lazy = create('postgresql://user:secret@db.internal/app');

$direct = new MySQL(new Config(
    driver : 'mysql',
    host : 'db.internal',
    username : 'user',
    password : 'secret',
    database : 'app',
    tls : new TlsContext(caFile : '/etc/ssl/ca.pem'),
    connectTimeout : 5,
    timeout : 30
));
```

### DSN reference

```
scheme://user:password@host:port/database?option=value
```

| Option | Applies to | Meaning |
|------------|------------|------------|
| `tls` / `ssl` | all network drivers | `1` to require TLS , `rediss://` implies it |
| `verify` | all network drivers | `0` to skip certificate and peer name verification |
| `ca` , `cert` , `key` , `peer` | all network drivers | CA file , client certificate , private key , expected peer name |
| `socket` | MySQL , PostgreSQL , Redis | Path of a unix domain socket |
| `connect_timeout` | all | Seconds to wait for the connection and the handshake , default `10` |
| `timeout` | all | Default timeout in seconds of every operation , default none |
| `max_packet_size` | all | Upper bound of a single protocol message , default 64 MiB |
| `charset` , `collation` | MySQL | Connection charset , default `utf8mb4` |
| `multi_statements` , `found_rows` | MySQL | Client capability flags |
| `statement_cache` | MySQL , PostgreSQL | Number of server side statements kept per connection , default `256` |
| `application_name` , `search_path` , `timezone` | PostgreSQL | Startup parameters |
| `protocol` | Redis | `3` ( default , falls back to RESP2 automatically ) or `2` |
| `client_name` , `subscription_buffer` | Redis | Client name and the bounded queue size of a subscription |
| `authSource` , `authMechanism` , `appName` | MongoDB | Authentication database , `SCRAM-SHA-256` or `SCRAM-SHA-1` , application name |
| `readonly` , `busy_timeout` , `synchronous` , `page_size` , `cache_size` , `slice` | SQLite | See the SQLite section |

User names , passwords and database names are URL decoded , so special characters must be passed through `rawurlencode()`

* * *

## 📑 Queries and results

The three SQL drivers share the same API

```php
$result = $db->query('INSERT INTO users (name,age) VALUES (?,?)',['Tak',25]);

echo $result->affectedRows , PHP_EOL;

echo $result->insertId , PHP_EOL;

$db->query('INSERT INTO users (name,age) VALUES (:name,:age)',['name'=>'None','age'=>30]);

$result = $db->query('SELECT id , name , age FROM users');

$result->all();

$result->first();

$result->column('name');

$result->value();

count($result);
```

- Positional `?` and named `:name` placeholders work on every SQL driver , PostgreSQL also accepts its native `$1`
- Positional and named placeholders can not be mixed in one query
- A query with parameters is sent through the binary / extended protocol , values are never interpolated into the SQL text
- A query without parameters is sent through the text / simple protocol , when it produces several results the following ones are reachable through `nextResult()`
- Values are decoded to PHP types : integers , floats and `null` on every driver , booleans , `bytea` and arrays on PostgreSQL , everything else such as decimals , dates and JSON stays a string
- PHP arrays bound as PostgreSQL parameters are sent as JSON , booleans as `t` / `f`

### Prepared statements

```php
$statement = $db->prepare('SELECT name FROM users WHERE id = ?');

$first = $statement->execute([1])->value();

$second = $statement->execute([2])->value();

$statement->close();
```

### Streaming large results

`query()` buffers the whole result , `stream()` returns a `Cursor` which reads rows from the socket while you iterate , so memory stays flat no matter how many rows are sent

```php
foreach($db->stream('SELECT * FROM events') as $row){
    handle($row);
}
```

A cursor keeps its connection busy until it is exhausted or closed

### Transactions

```php
$transaction = $db->begin();

try {
    $transaction->query('UPDATE accounts SET balance = balance - 10 WHERE id = ?',[1]);
    $transaction->query('UPDATE accounts SET balance = balance + 10 WHERE id = ?',[2]);
    $transaction->commit();
} catch(\Throwable $error){
    $transaction->rollback();
    throw $error;
}
```

```php
use Tak\Asyncio\Database\Transaction;

$total = $db->transaction(function(Transaction $transaction) : mixed {
    $transaction->query('UPDATE users SET age = age + 1');
    $inner = $transaction->begin();
    $inner->query('DELETE FROM users');
    $inner->rollback();
    return $transaction->query('SELECT SUM(age) FROM users')->value();
},'REPEATABLE READ');
```

- `transaction()` commits when the callback returns and rolls back when it throws
- `$transaction->run($callback)` does the same for a transaction that was started with `begin()`
- A nested `begin()` is a savepoint
- While a transaction is open , other fibers that use the same connection wait until it ends , they never slip in between its statements
- A transaction that is dropped without `commit()` is rolled back

* * *

## 🏊 Connection pool

```php
use Tak\Asyncio\Database\Connection;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\Database\pool;

$pool = pool('postgresql://user:secret@127.0.0.1/app',max : 5,min : 1,idleTimeout : 60,healthInterval : 30);

$futures = array();

foreach(range(1,10) as $number){
    $futures []= async(fn() : mixed => $pool->query('SELECT $1::int , pg_sleep(0.2)',[$number])->value());
}

$numbers = await($futures);

$pool->transaction(fn(Transaction $transaction) : mixed => $transaction->query('SELECT 1')->value());

$version = $pool->use(fn(Connection $connection) : string => $connection->getServerVersion());

$pool->close();
```

- At most `max` connections exist , further callers wait in a FIFO queue and can give up through a `Cancellation`
- Idle connections above `min` are closed after `idleTimeout` seconds
- A connection that was idle for longer than `healthInterval` seconds is pinged before it is handed out , broken connections are replaced
- `close()` waits for the busy connections , `close(5)` waits at most five seconds and then drops them
- Redis and MongoDB connections are multiplexed , a single connection already serves many fibers at once , a pool of them is only needed for blocking commands and subscriptions

* * *

## ⏱️ Timeouts , cancellation and errors

Every operation accepts a `Cancellation` as its last argument

```php
use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\Database\Errors\CancelledError;

use Tak\Asyncio\Database\Errors\QueryError;

try {
    $db->query('SELECT SLEEP(5)',[],new TimeoutCancellation(0.3));
} catch(CancelledError $error){
    echo $error->getMessage() , PHP_EOL;
}

try {
    $db->query('SELECT * FROM missing');
} catch(QueryError $error){
    echo $error->getCode() , ' ' , $error->getState() , ' ' , $error->getMessage() , PHP_EOL;
}
```

- A cancelled MySQL query is killed through a second connection ( `KILL QUERY` ) , a cancelled PostgreSQL query through a `CancelRequest` , so the connection stays usable
- When the server does not answer the cancel within five seconds the connection is closed instead of being left in an unknown state
- A cancelled Redis or MongoDB command stops waiting , its late reply is read and thrown away , other commands on the connection are not affected

| Exception | Raised when |
|------------|------------|
| `Errors\DatabaseError` | Base class of everything below |
| `Errors\ConnectionError` | The server is unreachable , refused the connection or the connection was lost |
| `Errors\AuthenticationError` | The credentials or the authentication exchange were rejected |
| `Errors\QueryError` | The server answered with an error , carries the code , SQLSTATE , query and details |
| `Errors\ProtocolError` | A malformed or oversized message was received |
| `Errors\CancelledError` | The operation was cancelled or timed out |
| `Errors\PoolError` | The pool is closed or can not serve the request |
| `Errors\UnsupportedError` | The feature is known but not implemented |

### Reconnecting

- A connection that was lost while it was idle is established again by its next operation , before anything of that operation is sent
- Once a request has left the client and the connection breaks , a `ConnectionError` is raised and nothing is retried , because the server may already have executed it
- A lost connection inside a transaction always fails the transaction
- A connection closed through `close()` stays closed until `connect()` is called again

* * *

## 🐬 MySQL / MariaDB

Verified against MySQL 8.0 and MariaDB 10.11

- Protocol 4.1 handshake with `mysql_native_password` and `caching_sha2_password` ( fast and full path , RSA key exchange without TLS )
- `sha256_password` and `mysql_clear_password` ( only over TLS or a unix socket ) are implemented but not covered by the tests
- TLS upgrade in the handshake
- Text protocol and binary protocol prepared statements with a per connection statement cache
- Multiple result sets , stored procedures , `multi_statements`
- Streaming of large results and packets above 16 MiB
- Query cancellation through `KILL QUERY`

Not supported : `LOAD DATA LOCAL INFILE` , compression , the MariaDB `client_ed25519` plugin , `auth_gssapi`

* * *

## 🐘 PostgreSQL

Verified against PostgreSQL 16

- Protocol 3.0 startup with `SCRAM-SHA-256` , MD5 , cleartext and trust authentication
- TLS negotiation through `SSLRequest`
- Simple and extended query protocol with a named statement cache per connection
- Text decoding of integers , floats , booleans , `bytea` and arrays
- `LISTEN` / `NOTIFY` through `onNotification()` , notices through `onNotice()`
- Query cancellation through `CancelRequest`

Not supported : `COPY` , SCRAM channel binding ( `SCRAM-SHA-256-PLUS` ) , GSSAPI / SSPI , replication protocol

* * *

## 🟥 Redis

Verified against Redis 7.0

```php
$redis = connect('redis://127.0.0.1:6379');

$redis->set('key','value','EX',60);

$redis->get('key');

$replies = $redis->pipeline([['SET','a',1],['INCR','a'],['GET','a']]);

$replies = $redis->multi([['INCR','a'],['INCR','a']]);

$subscription = $redis->subscribe('news');

foreach($subscription as $message){
    echo $message['channel'] , ' ' , $message['payload'] , PHP_EOL;
    $subscription->unsubscribe();
}
```

- RESP3 with automatic fallback to RESP2 , password and ACL authentication , `SELECT` from the DSN path
- Every command is available as a method , `call()` and `execute()` accept raw arguments
- Concurrent fibers share one connection , their commands are written together and answered in order
- `pipeline()` returns the replies in order , a failed command is returned as a `QueryError` instead of being thrown
- `multi()` wraps the commands in `MULTI` / `EXEC`
- `subscribe()` , `psubscribe()` and `ssubscribe()` return a bounded `Subscription` , on RESP3 the same connection keeps serving commands , on RESP2 the server refuses ordinary commands on a subscribed connection , so subscribe on a connection of its own
- Other unsolicited push messages ( client side caching invalidation for example ) are delivered to `onPush()`

Not supported : Sentinel and Cluster redirection , RESP3 streamed aggregates , subscriptions are not restored after a reconnect , a blocking command such as `BLPOP` delays the other commands of the same connection , so run it on its own connection

* * *

## 🍃 MongoDB

```php
$mongo = connect('mongodb://user:secret@127.0.0.1:27017/app?authSource=admin');

$users = $mongo->collection('users');

$id = $users->insertOne(['name'=>'Tak','age'=>25]);

$user = $users->findOne(['_id'=>$id]);

foreach($users->find(['age'=>['$gt'=>18]],['sort'=>['age'=>1],'batchSize'=>100]) as $document){
    echo $document['name'] , PHP_EOL;
}

$users->updateOne(['_id'=>$id],['$set'=>['age'=>26]]);

$users->bulkWrite([
    ['insertOne'=>[['name'=>'None']]],
    ['updateMany'=>[['age'=>['$lt'=>18]],['$set'=>['minor'=>true]]]],
    ['deleteOne'=>[['name'=>'None']]]
]);

$reply = $mongo->command(['ping'=>1]);
```

- `OP_MSG` framing with document sequences , native BSON encoder and decoder
- `hello` handshake , `SCRAM-SHA-256` and `SCRAM-SHA-1` authentication
- CRUD , `findAndModify` , aggregation , distinct , counts , indexes , bulk writes split by the server limits
- Cursors fetch their batches lazily through `getMore` and are killed when they are closed early
- Concurrent fibers share one connection , replies are matched by their request id
- BSON types : `ObjectId` , `Binary` , `UTCDateTime` , `Timestamp` , `Regex` , `Decimal128` , `Int64` , `Code` , `MinKey` , `MaxKey`

Not supported : replica set and sharded topology discovery , sessions and multi document transactions , retryable writes , `OP_COMPRESSED` , `MONGODB-X509` , `MONGODB-AWS` , `GSSAPI` , change streams helpers , GridFS

> The MongoDB driver is covered by tests against a scripted in-process server which implements the wire protocol , the SCRAM exchange and a small query engine. The same tests run against a real `mongod` when one is reachable through `ASYNCIO_MONGODB`

* * *

## 🪶 SQLite

SQLite is a library , not a server , so there is no protocol to speak. `Database\SQLite` is a storage engine and a SQL executor written in PHP which reads and writes the real SQLite 3 file format

```php
$db = connect('sqlite:/var/data/app.db?busy_timeout=5000');

$db->query('CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY AUTOINCREMENT,body TEXT NOT NULL,created INTEGER)');

$db->query('INSERT INTO notes (body,created) VALUES (:body,:created)',['body'=>'first','created'=>time()]);

$note = $db->query('SELECT * FROM notes ORDER BY id DESC LIMIT 1')->first();

$memory = connect('sqlite::memory:');
```

### What is implemented

- Pager with a bounded page cache , freelist , rollback journal , hot journal recovery after a crash
- Table and index B-trees with overflow pages , page splits and page reuse
- Record format with type affinity , files are interchangeable with the native library , both directions pass `PRAGMA integrity_check` of the native library in the tests
- A float becomes text the way SQLite 3.53 and newer write it , with up to 17 significant digits so that the text reads back as the same float ( `0.1 + 0.2` gives `0.30000000000000004` ). Older versions of the native library stop at 15 digits and give `0.3` there
- `SELECT` with inner , cross and left joins , `WHERE` , `GROUP BY` , `HAVING` , `ORDER BY` , `DISTINCT` , `LIMIT` / `OFFSET` , aggregates and the common scalar functions
- `INSERT` ( `OR REPLACE` / `IGNORE` / ... , `ON CONFLICT DO UPDATE` / `DO NOTHING` , `INSERT ... SELECT` ) , `UPDATE` , `DELETE`
- `CREATE` / `DROP TABLE` , `CREATE` / `DROP INDEX` , `ALTER TABLE ... ADD COLUMN`
- `PRIMARY KEY` , `UNIQUE` , `NOT NULL` , `DEFAULT` , `CHECK` , `AUTOINCREMENT`
- Transactions , savepoints , `PRAGMA table_info` , `index_list` , `integrity_check` and friends
- Rowid and index lookups , range scans , hash joins for equality joins

### What is honestly not asynchronous

PHP has no non-blocking API for regular files , neither `stream_select()` nor an event loop can wait for a disk. This is how the engine deals with it

| Aspect | Revolt | Swoole |
|------------|------------|------------|
| Page reads and writes | Ordinary blocking syscalls , one page at a time | Offloaded to the Swoole thread pool by the runtime file hooks |
| `fsync` on commit | Blocking | Offloaded by the runtime file hooks |
| Waiting for a locked database | Non-blocking `flock()` attempts with `delay()` in between , never a blocking wait | Same |
| Long scans , joins and sorts | The engine yields to the loop every `slice` rows ( default `2048` ) | Same |
| Cancellation | Checked at every yield | Same |

So on Revolt a single page read can stall the loop for as long as the disk takes , the engine is cooperative rather than truly non-blocking. A slow query does not starve other fibers , a slow disk can

### Limitations

- Locking uses `flock()` , PHP can not take the byte range locks of the native library. Several Asyncio processes can share a database file safely , but a native SQLite process must not use the same file **at the same time**. Using the file one after the other is safe
- A write transaction keeps its changed pages in memory until it commits
- The following is refused with an `UnsupportedError` instead of risking a damaged file : WAL mode databases , auto vacuum databases , UTF-16 databases , `WITHOUT ROWID` tables , views , generated columns , and writes to tables with triggers , `STRICT` tables , descending , partial or expression indexes
- Not implemented in SQL : subqueries , common table expressions , `UNION` and other compound selects , window functions , `RETURNING` , `VACUUM` , `ATTACH` , foreign key enforcement , `RIGHT` / `FULL` / `NATURAL` joins , `USING` , collations other than `BINARY` , some date and JSON functions
- It is much slower than the C library , roughly nine thousand inserts per second inside one transaction on the machine the tests were written on

| Option | Default | Meaning |
|------------|------------|------------|
| `readonly` | `0` | Open the file read only |
| `busy_timeout` | `5000` | Milliseconds to wait for a lock before failing with `database is locked` |
| `synchronous` | `1` | `0` skips `fsync` , faster but not crash safe |
| `page_size` | `4096` | Page size of newly created databases |
| `cache_size` | `2000` | Number of pages kept in memory |
| `slice` | `2048` | Rows processed between two yields to the loop |

* * *

## 🔁 Revolt and Swoole

Nothing changes in user code , `Tak\Asyncio\Loop` picks the Swoole driver when `ext-swoole` is loaded in the CLI and the Revolt driver otherwise

```php
use Tak\Asyncio\Loop;

echo Loop::name() , PHP_EOL;
```

- On Revolt the sockets are non-blocking streams watched through `Loop::onReadable()` and `Loop::onWritable()` , fibers are parked with a `Suspension`
- On Swoole the same `StreamSocket` runs on coroutine sockets inside the `SwooleDriver`
- No driver starts its own loop , sleeps or polls

* * *

## 🧩 Adding a driver

```php
use function Tak\Asyncio\Database\register;

register('mydb',MyDriver::class);

$db = connect('mydb://127.0.0.1:1234/app');
```

The class has to implement `Tak\Asyncio\Database\Connection` , SQL drivers can extend `Tak\Asyncio\Database\Sql` and only provide the protocol part

* * *

## 🧪 Tests

```bash
php tests/run.php

php tests/run.php mysql
```

The runner needs no test framework and no Composer , it works offline. `tests/bootstrap.php` loads the library straight from `src` , so the code that is tested is always the code in this folder

- With `ext-swoole` loaded nothing else is needed
- On Revolt the event loop is taken from `vendor/revolt/event-loop` when it is there , otherwise point `ASYNCIO_REVOLT` at the `src` folder of any copy of `revolt/event-loop` on your disk

```bash
ASYNCIO_REVOLT=/path/to/revolt/event-loop/src php tests/run.php
```

Servers are taken from the environment and tests of unreachable servers are skipped , the tests never talk to anything outside `127.0.0.1` unless you point them there , every option of the runner is described in [testing.md](testing.md)

| Variable | Default |
|------------|------------|
| `ASYNCIO_MYSQL` | `mysql://asyncio:secret@127.0.0.1:3306/asyncio` |
| `ASYNCIO_MARIADB` | `mysql://asyncio:secret@127.0.0.1:3307/asyncio` |
| `ASYNCIO_POSTGRESQL` | `postgresql://asyncio:secret@127.0.0.1:5432/asyncio` |
| `ASYNCIO_MONGODB` | `mongodb://127.0.0.1:27017/asyncio` |
| `ASYNCIO_REDIS` | `redis://127.0.0.1:6379` |
| `ASYNCIO_REDIS_AUTH` | `redis://:secret@127.0.0.1:6380/2` |
| `ASYNCIO_REDIS_TLS` | `rediss://:secret@127.0.0.1:6381?verify=0` |
| `ASYNCIO_REVOLT` | `src` folder of `revolt/event-loop` when it is not in `vendor` |
| `ASYNCIO_TEST_DRIVER` | `revolt` , `swoole` or `both` , the same as `--driver` |
| `ASYNCIO_TEST_TIMEOUT` | Seconds per test , default `60` |

The SQLite tests compare the engine with `ext-sqlite3` when it is installed , the extension is only a reference in the tests and is never used by the library

The workflow in `.github/workflows/tests.yml` runs the whole suite on PHP 8.4 with the Revolt driver and with the Swoole driver against MySQL , MariaDB , PostgreSQL , MongoDB and Redis containers

* * *

## ✅ Verification status

What the test suite has actually been run against

| Target | Status |
|------------|------------|
| Revolt driver | Whole suite passes on PHP 8.3 , the code only uses syntax that is also valid there |
| MySQL 8.0 , MariaDB 10.11 , PostgreSQL 16 , Redis 7.0 | Real servers , TCP and TLS , MySQL and MariaDB also over a unix socket |
| SQLite | Compared statement by statement with the native library , files checked in both directions |
| MongoDB | Scripted in-process server only , a real `mongod` was not reachable while the driver was written |
| Swoole driver | Not run locally , the extension could not be installed while the drivers were written , covered by the CI workflow |
| PHP 8.4 | Not run locally , covered by the CI workflow |

Until the workflow is green on a target , treat that target as unverified
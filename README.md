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
- Compatible with **Revolt** and **Swoole**
- Fiber-friendly async design
- Non-blocking file, socket, and stream utilities
- Native async drivers for **MySQL / MariaDB** , **PostgreSQL** , **Redis** , **MongoDB** and **SQLite** written in pure PHP
- Lightweight helpers for building async-first applications
- MIT licensed and easy to integrate into existing codebases

* * *

## 🛠️ Requirements

- PHP **8.4** or higher
- `revolt/event-loop : ^1.0`
- Optional : `ext-swoole` for high-performance coroutine support
- Optional : `ext-pcntl` for better signal handling
- Optional : `ext-openssl` for TLS connections and the SHA-2 based MySQL authentication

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
| PCNTL | Better signal handling |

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

## 💈 Project Structure

This package is autoloaded through PSR-4 with the `Tak\\Asyncio\\` namespace and includes helper files for :

- `src/functions.php`
- `src/File/functions.php`
- `src/Socket/functions.php`
- `src/ByteStream/functions.php`
- `src/Database/functions.php`

That layout is ideal for helper-based async APIs that cover core runtime, file, socket, stream, and database operations

* * *

## ⁉️ Why Asyncio

Asyncio is built for developers who want a clean async layer without sacrificing PHP performance or portability. It is a good fit for :

- async services
- background workers
- socket servers
- file streaming
- database-heavy services without blocking extensions
- high-concurrency I/O
- coroutine-based applications

* * *

## ⚡ Usage Notes

- Use **Revolt** when you want a standards-friendly event loop
- Use **Swoole** when you want coroutine-based high-performance execution
- Keep I/O non-blocking to get the best results
- Prefer async helpers instead of direct blocking calls inside loop-driven code

* * *

## Contributing

Contributions are welcome. Please keep changes consistent with the existing architecture, naming style, and async-first design

* * *


## 📜 License

This project is licensed under the [MIT License](LICENSE)
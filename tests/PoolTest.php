<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\Database\Config;

use Tak\Asyncio\Database\Pool;

use Tak\Asyncio\Database\Connection;

use Tak\Asyncio\Database\Transaction;

use Tak\Asyncio\Database\MySQL;

use Tak\Asyncio\Database\PostgreSQL;

use Tak\Asyncio\Database\SQLite;

use Tak\Asyncio\Database\MongoDB;

use Tak\Asyncio\Database\Redis;

use Tak\Asyncio\Database\Errors\PoolError;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\CancelledError;

use Tak\Asyncio\Database\Errors\ConnectionError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\Socket\resolve;

use function Tak\Asyncio\Database\create;

use function Tak\Asyncio\Database\connect;

use function Tak\Asyncio\Database\pool;

use function Tak\Asyncio\Database\register;

use function Tak\Asyncio\Database\drivers;

function descriptors() : ? int {
	return is_dir('/proc/self/fd') ? count(scandir('/proc/self/fd')) : null;
}

test('config : parses DSNs , options and TLS settings for every driver',function() : void {
	$config = Config::parse('mysql://us%40er:p%3Ass@db.example.com:3307/app?tls=1&verify=0&connect_timeout=2.5&timeout=9&max_packet_size=1024&collation=255');
	same(array('mysql','db.example.com',3307,'us@er','p:ss','app',2.5,9.0,1024,'255'),array($config->driver,$config->host,$config->port,$config->username,$config->password,$config->database,$config->connectTimeout,$config->timeout,$config->maxPacketSize,$config->option('collation')));
	truthy(is_null($config->tls) === false);
	same(array('mysql','postgresql','postgresql','postgresql','mongodb','redis','sqlite'),array_map(static fn(string $dsn) : string => Config::parse($dsn)->driver,array('mariadb://h/d','postgres://h/d','pgsql://h/d','pg://h/d','mongo://h/d','rediss://h','sqlite3:file.db')));
	same(array(3306,5432,27017,6379),array_map(static fn(string $dsn) : ? int => Config::parse($dsn)->port,array('mysql://h/d','postgresql://h/d','mongodb://h/d','redis://h')));
	truthy(is_null(Config::parse('redis://h')->tls) and is_null(Config::parse('rediss://h')->tls) === false);
	same(array('/var/run/mysqld.sock','localhost'),array(Config::parse('mysql://u:p@localhost/d?socket=/var/run/mysqld.sock')->socket,Config::parse('mysql://u:p@localhost/d')->host));
	same(array('/tmp/a b.db',':memory:','relative.db','/abs/x.db','150'),array(Config::parse('sqlite:/tmp/a%20b.db')->database,Config::parse('sqlite::memory:')->database,Config::parse('sqlite:relative.db?busy_timeout=1')->database,Config::parse('sqlite:///abs/x.db')->database,Config::parse('sqlite:x.db?busy_timeout=150')->option('busy_timeout')));
	truthy(Config::parse('mysql://h/d?flag=on')->flag('flag') and Config::parse('mysql://h/d')->flag('flag',true) and Config::parse('mysql://h/d?flag=0')->flag('flag',true) === false);
	truthy(str_contains(print_r(Config::parse('mysql://user:topsecret@h/d'),true),'topsecret') === false);
	throws(\InvalidArgumentException::class,fn() : object => Config::parse('not a dsn'));
	throws(\InvalidArgumentException::class,fn() : object => create('oracle://h/d'));
	same(array(MySQL::class,PostgreSQL::class,SQLite::class,MongoDB::class,Redis::class),array_map(static fn(string $dsn) : string => get_class(create($dsn)),array('mysql://h/d','postgres://h/d','sqlite::memory:','mongodb://h/d','redis://h')));
	throws(\InvalidArgumentException::class,fn() : null => register('broken',\stdClass::class));
	register('lite',SQLite::class);
	truthy(drivers()['lite'] === SQLite::class and create(new Config(driver : 'lite',database : ':memory:')) instanceof SQLite);
});

test('socket : resolves host names without blocking the loop',function() : void {
	same(array('127.0.0.1'),resolve('127.0.0.1'));
	same(array('::1'),resolve('::1'));
	truthy(in_array('127.0.0.1',resolve('localhost'),true) or in_array('::1',resolve('localhost'),true));
	$ticks = 0;
	$ticker = async(function() use(&$ticks) : void {
		for($i = 0;$i < 20;$i++){
			delay(0.005);
			$ticks++;
		}
	});
	$started = microtime(true);
	throws(\RuntimeException::class,fn() : array => resolve('asyncio-does-not-exist.invalid',0.5),'Could not resolve host');
	truthy(microtime(true) - $started < 3);
	$ticker->await();
	throws(ConnectionError::class,fn() : null => connect('mysql://u:p@asyncio-does-not-exist.invalid/d?connect_timeout=1'));
});

test('pool : limits , queues and reuses connections under stress',function() : void {
	$path = scratch('pool-limits');
	$created = 0;
	$pool = new Pool('sqlite:'.$path.'?busy_timeout=20000&synchronous=off',3,0,60,30,function(Config $config) use(&$created) : Connection {
		$created++;
		return create($config);
	});
	$pool->query('CREATE TABLE p (id INTEGER PRIMARY KEY, task INT)');
	$peak = 0;
	$waiting = 0;
	await(array_map(function(int $task) use($pool,&$peak,&$waiting) : object {
		return async(function() use($pool,$task,&$peak,&$waiting) : void {
			$pool->use(function(Connection $connection) use($pool,$task,&$peak,&$waiting) : void {
				$peak = max($peak,$pool->getBusyCount());
				$waiting = max($waiting,$pool->getWaitingCount());
				$connection->query('INSERT INTO p (task) VALUES (?)',array($task));
				delay(0.002);
			});
		});
	},range(1,60)));
	same(array(60,3,3,3,0,0),array($pool->query('SELECT count(DISTINCT task) FROM p')->value(),$peak,$created,$pool->getSize(),$pool->getBusyCount(),$pool->getWaitingCount()));
	truthy($waiting >= 50 and $pool->getIdleCount() === 3);
	$held = array($pool->acquire(),$pool->acquire(),$pool->acquire());
	$started = microtime(true);
	$alive = async(fn() : null => delay(0.2));
	throws(CancelledError::class,fn() : object => $pool->acquire(new TimeoutCancellation(0.05)),'waiting for a connection');
	truthy(microtime(true) - $started < 1 and $pool->getWaitingCount() === 0);
	$queued = async(fn() : int => $pool->query('SELECT count(*) FROM p')->value());
	delay(0.01);
	truthy($queued->isComplete() === false and $pool->getWaitingCount() === 1);
	$pool->release($held[0]);
	same(60,$queued->await());
	$transaction = $pool->begin();
	$transaction->execute('DELETE FROM p WHERE task > ?',array(30));
	same(array(3,0),array($pool->getBusyCount(),$pool->getIdleCount()));
	$transaction->rollback();
	same(2,$pool->getBusyCount());
	$cursor = $pool->stream('SELECT task FROM p ORDER BY task');
	same(array(3,array('task'=>1)),array($pool->getBusyCount(),$cursor->fetch()));
	$cursor->close();
	same(2,$pool->getBusyCount());
	$statement = $pool->prepare('SELECT count(*) FROM p WHERE task <= ?');
	same(10,$statement->execute(array(10))->value());
	same(30,$pool->transaction(fn(Transaction $transaction) : int => $transaction->query('SELECT count(*) FROM p WHERE task % 2 = 0')->value()));
	throws(QueryError::class,fn() : object => $pool->query('SELECT * FROM missing'));
	same(2,$pool->getBusyCount());
	$closing = async(fn() : null => $pool->close());
	delay(0.02);
	truthy($closing->isComplete() === false and $pool->isClosed());
	throws(PoolError::class,fn() : object => $pool->acquire(),'closed');
	$pool->release($held[1]);
	$pool->release($held[2]);
	$closing->await();
	same(array(0,0,0),array($pool->getSize(),$pool->getBusyCount(),$pool->getIdleCount()));
	truthy($held[1]->isClosed() and $held[2]->isClosed());
	$forced = pool('sqlite:'.$path,2);
	$stuck = $forced->acquire();
	$started = microtime(true);
	$forced->close(0.05);
	truthy(microtime(true) - $started < 1 and $stuck->isClosed());
	throws(\InvalidArgumentException::class,fn() : object => new Pool('sqlite::memory:',0));
	throws(\InvalidArgumentException::class,fn() : object => new Pool('sqlite::memory:',2,3));
});

foreach(array('mysql'=>'SELECT CONNECTION_ID()','postgresql'=>'SELECT pg_backend_pid()') as $driver => $identity){
	test('pool ( '.$driver.' ) : survives concurrent load , killed connections and idle reaping',function() use($driver,$identity) : void {
		$dsn = Suite::dsn($driver);
		$before = descriptors();
		$pool = new Pool($dsn,4,1,0.2,0);
		$pool->query('DROP TABLE IF EXISTS asyncio_pool');
		$pool->query('CREATE TABLE asyncio_pool (id INT PRIMARY KEY, worker INT, total INT)');
		$ticks = 0;
		$ticker = async(function() use(&$ticks) : void {
			for($i = 0;$i < 30;$i++){
				delay(0.005);
				$ticks++;
			}
		});
		$identities = array();
		await(array_map(function(int $worker) use($pool,$identity,&$identities) : object {
			return async(function() use($pool,$worker,$identity,&$identities) : void {
				for($i = 0;$i < 10;$i++){
					$pool->transaction(function(Transaction $transaction) use($worker,$i,$identity,&$identities) : void {
						$identities[$transaction->query($identity)->value()] = true;
						$transaction->execute('INSERT INTO asyncio_pool (id,worker,total) VALUES (?,?,?)',array($worker * 100 + $i,$worker,0));
						$transaction->execute('UPDATE asyncio_pool SET total = total + ? WHERE id = ?',array($i,$worker * 100 + $i));
					});
				}
			});
		},range(1,20)));
		$ticker->await();
		same(array(200,900),array_map(intval(...),array_values($pool->query('SELECT count(*) AS n, sum(total) AS s FROM asyncio_pool')->first())));
		truthy(count($identities) <= 4 and count($identities) >= 2 and $pool->getSize() <= 4 and $ticks === 30);
		throws(QueryError::class,fn() : mixed => $pool->transaction(function(Transaction $transaction) : void {
			$transaction->execute('INSERT INTO asyncio_pool (id,worker,total) VALUES (?,?,?)',array(1,1,1));
			$transaction->execute('INSERT INTO asyncio_pool (id,worker,total) VALUES (?,?,?)',array(1,1,1));
		}));
		same(0,intval($pool->query('SELECT count(*) FROM asyncio_pool WHERE id = 1')->value()));
		$victim = $pool->acquire();
		$id = $victim->query($identity)->value();
		$pool->release($victim);
		$killer = connect($dsn);
		$killer->query($driver === 'mysql' ? 'KILL '.intval($id) : 'SELECT pg_terminate_backend('.intval($id).')');
		$killer->close();
		delay(0.05);
		$seen = array();
		for($i = 0;$i < 8;$i++){
			$seen []= $pool->query($identity)->value();
		}
		truthy(in_array($id,$seen) === false);
		delay(0.6);
		same(array(1,1,0),array($pool->getSize(),$pool->getIdleCount(),$pool->getBusyCount()));
		$pool->query('DROP TABLE asyncio_pool');
		$pool->close();
		same(0,$pool->getSize());
		delay(0.05);
		is_null($before) or same($before,descriptors());
	});
}

test('pool : shares multiplexed clients and cleans up every driver',function() : void {
	$before = descriptors();
	$pool = new Pool(Suite::dsn('redis'),2);
	$pool->del('asyncio:pool');
	await(array_map(fn(int $i) : object => async(fn() : mixed => $pool->incr('asyncio:pool')),range(1,100)));
	same('100',$pool->get('asyncio:pool'));
	same(array(true,'PONG',1),array($pool->ping(),$pool->use(fn(Redis $redis) : mixed => $redis->execute(array('PING'))),$pool->del('asyncio:pool')));
	truthy($pool->getSize() <= 2);
	$pool->close();
	$connections = array();
	foreach(array('mysql','postgresql','redis') as $driver){
		$connection = connect(Suite::dsn($driver));
		truthy($connection->ping() and $connection->isAlive() and $connection->isIdle());
		$connections []= $connection;
	}
	$memory = connect('sqlite::memory:');
	truthy($memory->ping());
	$connections []= $memory;
	foreach($connections as $connection){
		$connection->close();
		truthy($connection->isClosed() and $connection->isAlive() === false);
		same(false,$connection->ping());
	}
	unset($connection,$connections,$memory,$pool);
	delay(0.05);
	is_null($before) or same($before,descriptors());
});

?>
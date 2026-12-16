<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Sync\Event;

use Tak\Asyncio\Sync\Queue;

use Tak\Asyncio\Sync\Channel;

use Tak\Asyncio\Dns\Resolver;

use Tak\Asyncio\Socket\Server;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Http\Client;

use Tak\Asyncio\Http\Router;

use Tak\Asyncio\Http\Request;

use Tak\Asyncio\Http\Response;

use Tak\Asyncio\Http\Server as HttpServer;

use Tak\Asyncio\Process\WorkerPool;

use Tak\Asyncio\Messaging\Nats;

use Tak\Asyncio\Messaging\Mqtt;

use Tak\Asyncio\Messaging\Amqp;

use Tak\Asyncio\Messaging\Kafka;

use Tak\Asyncio\Messaging\Message;

use Tak\Asyncio\Tests\Brokers\NatsBroker;

use Tak\Asyncio\Tests\Brokers\MqttBroker;

use Tak\Asyncio\Tests\Brokers\AmqpBroker;

use Tak\Asyncio\Tests\Brokers\KafkaBroker;

use function Tak\Asyncio\map;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\Socket\connect;

use function Tak\Asyncio\Socket\connectTls;

use function Tak\Asyncio\Process\run as execute;

use function Tak\Asyncio\Database\pool as database;

use function Tak\Asyncio\Database\connect as open;

error_reporting(E_ALL);

ini_set('display_errors','1');

ini_set('memory_limit','-1');

set_error_handler(fn(int $level,string $message,string $file,int $line) : bool => (error_reporting() & $level) ? throw new \ErrorException($message,0,$level,$file,$line) : false);

$options = array('driver'=>getenv('ASYNCIO_TEST_DRIVER') ?: null,'swoole'=>getenv('ASYNCIO_SWOOLE') ?: 'swoole','scale'=>getenv('ASYNCIO_BENCH_SCALE') ?: '1','rounds'=>'3','json'=>false,'list'=>false,'help'=>false);

$names = array();

foreach(array_slice($argv,1) as $argument){
	if(preg_match('/^--([a-z]+)(?:=(.*))?$/',$argument,$match) === 1 and array_key_exists($match[1],$options)){
		$options[$match[1]] = is_bool($options[$match[1]]) ? true : strval($match[2] ?? null);
	} else if(str_starts_with($argument,'--')){
		fwrite(STDERR,'The option '.$argument.' is not known , see --help'.PHP_EOL);
		exit(2);
	} else if($argument !== strval(null)){
		$names []= strtolower($argument);
	}
}

$catalog = array(
	'tasks'=>'spawning , suspending and waking tasks and the memory one suspended task keeps',
	'switch'=>'context switches through a channel and through the loop',
	'timers'=>'scheduling and firing one shot timers',
	'latency'=>'how late a task sleeping for 5 ms wakes up while two thousand tasks keep the loop busy',
	'queue'=>'items through a bounded queue with four producers and four consumers',
	'connections'=>'TCP connections opened per second and the memory of connections kept open',
	'tcp'=>'bytes echoed over TCP and small request and reply round trips',
	'tls'=>'TLS handshakes per second and encrypted bytes echoed',
	'http1'=>'requests per second and body throughput over HTTP/1.1 with keep-alive',
	'http2'=>'requests per second and body throughput over HTTP/2 on one connection',
	'database'=>'queries per second on SQLite and on every real database server that answers',
	'workers'=>'tasks through the worker pool and processes started per second',
	'messaging'=>'messages published and delivered by the NATS , MQTT , AMQP and Kafka clients'
);

if($options['help']){
	echo implode(PHP_EOL,array(
		'Usage : php tests/bench.php [ options ] [ name ... ]',
		strval(null),
		'  name                 only these benchmarks , see --list',
		'  --driver=NAME        revolt , swoole or both , both prints the two side by side',
		'  --swoole=PATH        the swoole extension to load when php does not load it itself',
		'  --scale=FACTOR       multiply the amount of work , 1 by default',
		'  --rounds=TIMES       run every benchmark several times and keep the best round , 3 by default',
		'  --json               print the numbers as JSON',
		'  --list               print the names of the benchmarks',
		strval(null),
		'Environment : ASYNCIO_TEST_DRIVER , ASYNCIO_BENCH_SCALE , ASYNCIO_SWOOLE , ASYNCIO_AUTOLOAD , ASYNCIO_REVOLT , ASYNCIO_NO_COMPOSER',
		strval(null),
		'Everything runs on 127.0.0.1 , the clients and the servers share one process and one loop'
	)),PHP_EOL;
	exit(0);
}

if($options['list']){
	foreach($catalog as $name => $about){
		printf('%-13s%s'.PHP_EOL,$name,$about);
	}
	exit(0);
}

if(empty($unknown = array_diff($names,array_keys($catalog))) === false){
	fwrite(STDERR,'The benchmark '.implode(' , ',$unknown).' is not known , see --list'.PHP_EOL);
	exit(2);
}

$driver = is_null($options['driver']) ? null : strtolower($options['driver']);

if(in_array($driver,array(null,'revolt','swoole','both'),true) === false){
	fwrite(STDERR,'The driver must be revolt , swoole or both'.PHP_EOL);
	exit(2);
}

$format = static function(float $value) : string {
	return match(true){
		$value >= 100 => number_format($value,0,chr(46),chr(32)),
		$value >= 10 => number_format($value,1,chr(46),chr(32)),
		default => number_format($value,3,chr(46),chr(32))
	};
};

if($driver === 'both' or ($driver === 'swoole' and extension_loaded('swoole') === false)){
	$rest = array_values(array_filter(array_slice($argv,1),static fn(string $argument) : bool => str_starts_with($argument,'--driver=') === false and str_starts_with($argument,'--swoole=') === false and $argument !== '--json'));
	$reports = array();
	foreach($driver === 'both' ? array('revolt','swoole') : array('swoole') as $name){
		$command = array(PHP_BINARY);
		if($name === 'swoole' and extension_loaded('swoole') === false){
			exec(escapeshellarg(PHP_BINARY).' -d extension='.escapeshellarg($options['swoole']).' -r '.escapeshellarg('exit(extension_loaded("swoole") ? 0 : 1);').' 2>&1',$output,$status);
			if($status !== 0){
				fwrite(STDERR,'The swoole extension could not be loaded from '.$options['swoole'].' , install it or pass --swoole=/path/to/swoole.so'.PHP_EOL);
				exit(2);
			}
			array_push($command,'-d','extension='.$options['swoole']);
		}
		array_push($command,__FILE__,'--driver='.$name,'--json',...$rest);
		fwrite(STDERR,'Running the benchmarks on '.$name.' ...'.PHP_EOL);
		$process = proc_open($command,array(STDIN,array('pipe','w'),STDERR),$pipes,null,array('ASYNCIO_SWOOLE'=>$options['swoole']) + getenv());
		$report = is_resource($process) ? json_decode(strval(stream_get_contents($pipes[1])),true) : null;
		if(is_resource($process) === false or proc_close($process) !== 0 or is_array($report) === false){
			fwrite(STDERR,'The benchmarks failed on '.$name.PHP_EOL);
			exit(1);
		}
		$reports[$name] = $report;
	}
	if($options['json']){
		echo json_encode($reports,JSON_PRETTY_PRINT),PHP_EOL;
		exit(0);
	}
	$first = reset($reports);
	printf('PHP %s , scale %s , best of %d rounds'.PHP_EOL.PHP_EOL,$first['php'],$first['scale'],$first['rounds']);
	printf('%-13s%-52s'.str_repeat('%14s',count($reports)).'%s'.PHP_EOL,'benchmark','metric',...array_merge(array_map(ucfirst(...),array_keys($reports)),array(count($reports) > 1 ? '   swoole / revolt' : strval(null))));
	foreach($first['results'] as $bench => $metrics){
		$title = $bench;
		foreach($metrics as $label => $metric){
			$values = array_map(static fn(array $report) : ? float => isset($report['results'][$bench][$label]) ? floatval($report['results'][$bench][$label][0]) : null,$reports);
			$ratio = (count($values) > 1 and empty($values['revolt']) === false and is_null($values['swoole']) === false) ? sprintf('%17.2fx',$values['swoole'] / $values['revolt']) : strval(null);
			printf('%-13s%-52s'.str_repeat('%14s',count($values)).'%s'.PHP_EOL,$title,$label.' ( '.$metric[1].' )',...array_merge(array_values(array_map(static fn(? float $value) : string => is_null($value) ? chr(45) : $format($value),$values)),array($ratio)));
			$title = strval(null);
		}
	}
	echo PHP_EOL;
	foreach($reports as $name => $report){
		printf('%s peak memory %.1f MB , %.1f s'.PHP_EOL,ucfirst($name),$report['memory'],$report['seconds']);
	}
	exit(0);
}

$autoload = getenv('ASYNCIO_AUTOLOAD') ?: __DIR__.DIRECTORY_SEPARATOR.'autoload.php';

if(is_file($autoload) === false){
	fwrite(STDERR,'The autoloader '.$autoload.' was not found'.PHP_EOL);
	exit(2);
}

require $autoload;

if(class_exists(\Revolt\EventLoop::class) === false and extension_loaded('swoole') === false){
	fwrite(STDERR,'The revolt/event-loop sources were not found and the swoole extension is not loaded , run composer install once , point ASYNCIO_REVOLT at a copy of revolt/event-loop or load the swoole extension'.PHP_EOL);
	exit(2);
}

if(is_null($driver) === false){
	Loop::set($driver);
}

require __DIR__.DIRECTORY_SEPARATOR.'Support.php';

require __DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'tasks.php';

require __DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'brokers.php';

Suite::$stress = max(0.01,floatval($options['scale']));

function rate(int $amount,float $started) : float {
	return $amount / max(1e-9,microtime(true) - $started);
}

function keep(object $resource) : object {
	Suite::$servers []= $resource;
	return $resource;
}

function echoServer(? TlsContext $tls = null) : Server {
	$server = keep(Server::listen('127.0.0.1',0,$tls));
	$server->start(static function(StreamSocket $client) : void {
		while(is_string($data = $client->read(null,30)) and $data !== strval(null)){
			$client->write($data);
		}
	});
	return $server;
}

function exactly(StreamSocket $socket,int $length) : int {
	for($read = 0;$read < $length;$read += strlen($chunk)){
		$chunk = $socket->read(min(1 << 16,$length - $read),30);
		if($chunk === false or $chunk === strval(null)){
			break;
		}
	}
	return $read;
}

function transfer(callable $dial,int $streams,int $bytes) : float {
	$block = str_repeat('x',1 << 16);
	$started = microtime(true);
	$moved = map(range(1,$streams),static function() use($dial,$block,$bytes) : int {
		$socket = $dial();
		$reader = async(exactly(...),$socket,$bytes);
		for($sent = 0;$sent < $bytes;$sent += strlen($block)){
			$socket->write($block);
		}
		$received = $reader->await();
		$socket->close();
		return $received;
	});
	return array_sum($moved) / 1048576 / max(1e-9,microtime(true) - $started);
}

function web(string | bool $mode) : array {
	$router = new Router;
	$router->get('/',static fn() : string => 'hello');
	$router->get('/bytes/{count:\d+}',static fn(Request $request) : Response => Response::stream((static function() use($request) : \Generator {
		for($left = intval($request->getParam('count'));$left > 0;$left -= 1 << 16){
			yield str_repeat('b',min(1 << 16,$left));
		}
	})()));
	$router->post('/upload',static fn(Request $request) : string => strval(strlen($request->text())));
	$server = keep((new HttpServer($router,maxBodySize : 1 << 28,maxStreams : 128))->listen('127.0.0.1',0));
	$client = keep(new Client(resolver : new Resolver(array('udp://127.0.0.1:9'),0.2,1,array(),hosts : array('localhost'=>array('127.0.0.1'))),timeout : 120,readTimeout : 120,base : 'http://127.0.0.1:'.$server->getPort(),http2 : $mode,maxConnections : 64,maxStreams : 128,cookies : false));
	$requests = Suite::scale(4000,50);
	$client->get('/')->read();
	$started = microtime(true);
	map(range(1,$requests),static fn() : string => $client->get('/')->read(),64);
	$results = array('requests , 64 at once'=>array(rate($requests,$started),'req/s'));
	$started = microtime(true);
	for($i = 0;$i < intdiv($requests,4);$i++){
		$client->get('/')->read();
	}
	$results['requests , one at a time'] = array(rate(intdiv($requests,4),$started),'req/s');
	$size = Suite::scale(16,1) << 20;
	$started = microtime(true);
	$received = array_sum(map(range(1,4),static fn() : int => strlen($client->get('/bytes/'.$size)->read()),4));
	$results['download , 4 bodies'] = array($received / 1048576 / max(1e-9,microtime(true) - $started),'MB/s');
	$body = str_repeat('u',$size >> 2);
	$started = microtime(true);
	$sent = array_sum(map(range(1,4),static fn() : int => intval($client->post('/upload',body : $body)->read()),4));
	$results['upload , 4 bodies'] = array($sent / 1048576 / max(1e-9,microtime(true) - $started),'MB/s');
	$results['connections used'] = array(floatval($server->getStats()['connections'] ?? 0),'count');
	return $results;
}

$benchmarks = array(
	'tasks'=>static function() : array {
		$count = Suite::scale(20000,100);
		$started = microtime(true);
		$tasks = array();
		for($i = 0;$i < $count;$i++){
			$tasks []= async(static fn() : int => $i);
		}
		await($tasks);
		$spawn = rate($count,$started);
		unset($tasks);
		gc_collect_cycles();
		$event = new Event;
		$before = memory_get_usage();
		$started = microtime(true);
		$tasks = array();
		for($i = 0;$i < $count;$i++){
			$tasks []= async(static fn() : null => $event->wait());
		}
		delay(0);
		$suspend = rate($count,$started);
		$memory = (memory_get_usage() - $before) / $count / 1024;
		$started = microtime(true);
		$event->set();
		await($tasks);
		return array('spawn and await'=>array($spawn,'tasks/s'),'spawn and suspend'=>array($suspend,'tasks/s'),'wake and finish'=>array(rate($count,$started),'tasks/s'),'memory of a suspended task'=>array($memory,'KB'));
	},
	'switch'=>static function() : array {
		$count = Suite::scale(50000,100);
		$channel = new Channel;
		$reader = async(static function() use($channel,$count) : void {
			for($i = 0;$i < $count;$i++){
				$channel->receive();
			}
		});
		$started = microtime(true);
		for($i = 0;$i < $count;$i++){
			$channel->send($i);
		}
		$reader->await();
		$channels = rate($count * 2,$started);
		$started = microtime(true);
		await(array_map(static fn() : mixed => async(static function() use($count) : void {
			for($i = 0;$i < intdiv($count,10);$i++){
				delay(0);
			}
		}),range(1,4)));
		return array('through a channel'=>array($channels,'switches/s'),'through the loop'=>array(rate(intdiv($count,10) * 4,$started),'switches/s'));
	},
	'timers'=>static function() : array {
		$count = Suite::scale(20000,100);
		$fired = 0;
		$done = new Event;
		$started = microtime(true);
		for($i = 0;$i < $count;$i++){
			Loop::delay(($i % 50) / 1000,static function() use(& $fired,$count,$done) : void {
				++$fired === $count and $done->set();
			});
		}
		$scheduled = rate($count,$started);
		$done->wait();
		return array('scheduled'=>array($scheduled,'timers/s'),'scheduled and fired'=>array(rate($count,$started),'timers/s'));
	},
	'latency'=>static function() : array {
		$samples = array();
		$until = microtime(true) + 1;
		$rounds = 0;
		$probe = async(static function() use(& $samples,$until) : void {
			while(microtime(true) < $until){
				$before = microtime(true);
				delay(0.005);
				$samples []= max(0.0,microtime(true) - $before - 0.005) * 1000;
			}
		});
		$busy = static function() use($until,& $rounds) : void {
			while(microtime(true) < $until){
				md5(str_repeat('w',256));
				delay(0.001);
				$rounds++;
			}
		};
		await(array_map(static fn() : mixed => async($busy),range(1,Suite::scale(2000,10))));
		$probe->await();
		sort($samples);
		$pick = static fn(float $share) : float => $samples[intval(min(count($samples) - 1,floor(count($samples) * $share)))] ?? 0.0;
		return array('median delay of a wake up'=>array($pick(0.5),'ms'),'99th percentile'=>array($pick(0.99),'ms'),'worst'=>array(floatval(end($samples)),'ms'),'task wake ups'=>array(floatval($rounds),'per s'));
	},
	'queue'=>static function() : array {
		$count = Suite::scale(200000,100);
		$queue = new Queue(64);
		$started = microtime(true);
		$readers = array_map(static fn() : mixed => async(static function() use($queue) : int {
			$seen = 0;
			foreach($queue as $item){
				$seen++;
			}
			return $seen;
		}),range(1,4));
		await(array_map(static fn() : mixed => async(static function() use($queue,$count) : void {
			for($i = 0;$i < intdiv($count,4);$i++){
				$queue->push($i);
			}
		}),range(1,4)));
		$queue->close();
		return array('items'=>array(rate(array_sum(await($readers)),$started),'items/s'));
	},
	'connections'=>static function() : array {
		$server = echoServer();
		$port = $server->getPort();
		$count = Suite::scale(4000,50);
		$started = microtime(true);
		map(range(1,$count),static function() use($port) : void {
			$socket = connect('127.0.0.1',$port,10);
			$socket->write('p');
			$socket->read(1,10);
			$socket->close();
		},32);
		$opened = rate($count,$started);
		$select = (Loop::name() === 'Revolt' and empty(array_filter(array('ev','event','uv'),extension_loaded(...))));
		$held = min(Suite::scale(1000,20),$select ? 400 : PHP_INT_MAX);
		gc_collect_cycles();
		$before = memory_get_usage();
		$started = microtime(true);
		$sockets = map(range(1,$held),static fn() : StreamSocket => connect('127.0.0.1',$port,10),64);
		while($server->getConnectionCount() < $held){
			delay(0.001);
		}
		$elapsed = microtime(true) - $started;
		$memory = (memory_get_usage() - $before) / $held / 1024;
		array_map(static fn(StreamSocket $socket) : bool => $socket->close(),$sockets);
		return array('connect , one byte each way , close'=>array($opened,'conn/s'),'kept open at once'=>array(floatval($held),'count'),'time to open them'=>array($elapsed * 1000,'ms'),'memory of an open pair'=>array($memory,'KB'));
	},
	'tcp'=>static function() : array {
		$port = echoServer()->getPort();
		$dial = static fn() : StreamSocket => connect('127.0.0.1',$port,10);
		$results = array('echoed over 1 connection'=>array(transfer($dial,1,Suite::scale(64,1) << 20),'MB/s'),'echoed over 8 connections'=>array(transfer($dial,8,Suite::scale(16,1) << 20),'MB/s'));
		$socket = $dial();
		$count = Suite::scale(20000,100);
		$started = microtime(true);
		for($i = 0;$i < $count;$i++){
			$socket->write('ping-pong-ping-pong-ping-pong-64');
			exactly($socket,32);
		}
		$socket->close();
		return $results + array('round trips of 32 bytes'=>array(rate($count,$started),'trips/s'));
	},
	'tls'=>static function() : array {
		$files = certificates();
		$port = echoServer(new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key']))->getPort();
		$context = new TlsContext(caFile : $files['ca']);
		$dial = static fn() : StreamSocket => connectTls('localhost',$port,$context,10);
		$count = Suite::scale(400,10);
		$started = microtime(true);
		map(range(1,$count),static function() use($dial) : void {
			$socket = $dial();
			$socket->write('p');
			$socket->read(1,10);
			$socket->close();
		},16);
		return array('handshake , one byte each way , close'=>array(rate($count,$started),'conn/s'),'echoed over 4 connections'=>array(transfer($dial,4,Suite::scale(16,1) << 20),'MB/s'));
	},
	'http1'=>static fn() : array => web(false),
	'http2'=>static fn() : array => web('prior'),
	'database'=>static function() : array {
		$results = array();
		$sqlite = keep(open('sqlite::memory:'));
		$sqlite->execute('CREATE TABLE items ( id INTEGER PRIMARY KEY , name TEXT , price REAL )');
		$rows = Suite::scale(5000,50);
		$started = microtime(true);
		$sqlite->execute('BEGIN');
		for($i = 1;$i <= $rows;$i++){
			$sqlite->execute('INSERT INTO items ( name , price ) VALUES ( ? , ? )',array('item '.$i,$i / 7));
		}
		$sqlite->execute('COMMIT');
		$results['sqlite inserts in one transaction'] = array(rate($rows,$started),'rows/s');
		$started = microtime(true);
		map(range(1,$rows),static fn(int $id) : mixed => $sqlite->query('SELECT name , price FROM items WHERE id = ?',array($id))->all(),32);
		$results['sqlite lookups , 32 tasks'] = array(rate($rows,$started),'queries/s');
		foreach(array('mysql'=>'SELECT 1','mariadb'=>'SELECT 1','postgresql'=>'SELECT 1','redis'=>null,'mongodb'=>null) as $name => $sql){
			if(Suite::reachable($dsn = Suite::service($name)) === false){
				continue;
			}
			try {
				$pool = keep(database($dsn,max : 16));
				$count = Suite::scale(4000,50);
				$started = microtime(true);
				map(range(1,$count),static fn() : mixed => is_null($sql) ? $pool->use(static fn(object $connection) : bool => $connection->ping()) : $pool->query($sql),64);
				$results[$name.' , 16 connections , 64 tasks'] = array(rate($count,$started),'queries/s');
			} catch(\Throwable $error){
				fwrite(STDERR,'The '.$name.' server was skipped : '.$error->getMessage().PHP_EOL);
			}
		}
		return $results;
	},
	'workers'=>static function() : array {
		$pool = keep(new WorkerPool(max : 4,min : 4,queueSize : 1 << 16,bootstrap : __DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'tasks.php',output : static fn(string $line) : null => null));
		$pool->map(range(1,8),'Tak\Asyncio\Tests\Tasks\square');
		$count = Suite::scale(4000,50);
		$started = microtime(true);
		$pool->map(range(1,$count),'Tak\Asyncio\Tests\Tasks\square');
		$tasks = rate($count,$started);
		$started = microtime(true);
		map(range(1,8),static fn() : int => strlen($pool->run('Tak\Asyncio\Tests\Tasks\blob',array(1 << 22))),4);
		$blobs = 32 / max(1e-9,microtime(true) - $started);
		$count = Suite::scale(60,4);
		$started = microtime(true);
		map(range(1,$count),static fn() : int => execute(array(PHP_BINARY,'-n','-r','echo 1;'))->code,8);
		return array('small tasks on 4 workers'=>array($tasks,'tasks/s'),'results of 4 MB'=>array($blobs,'MB/s'),'processes started and reaped'=>array(rate($count,$started),'proc/s'));
	},
	'messaging'=>static function() : array {
		$results = array();
		$count = Suite::scale(10000,100);
		$body = str_repeat('m',128);
		$measure = static function(string $label,int $count,callable $subscribe,callable $publish) use(& $results) : void {
			$seen = 0;
			$done = new Event;
			$subscribe(static function(Message $message) use(& $seen,$count,$done) : void {
				$message->ack();
				++$seen === $count and $done->set();
			});
			$started = microtime(true);
			$publish();
			$results[$label.' published'] = array(rate($count,$started),'msg/s');
			$done->wait(120);
			$results[$label.' delivered'] = array(rate($count,$started),'msg/s');
		};
		$nats = keep(new Nats('nats://127.0.0.1:'.keep(new NatsBroker)->getPort()))->connect();
		$measure('nats',$count,static function(\Closure $handler) use($nats) : void {
			$nats->subscribe('bench.>',$handler);
			$nats->flush();
		},static function() use($nats,$count,$body) : void {
			for($i = 0;$i < $count;$i++){
				$nats->publish('bench.'.($i & 7),$body);
			}
			$nats->flush(60);
		});
		$count = intdiv($count,4);
		$mqtt = keep(new Mqtt('mqtt://127.0.0.1:'.keep(new MqttBroker)->getPort(),clientId : 'bench'))->connect();
		$measure('mqtt qos 1',$count,static fn(\Closure $handler) : mixed => $mqtt->subscribe('bench/#',$handler,qos : 1),static fn() : array => map(range(1,$count),static fn(int $i) : mixed => $mqtt->publish('bench/'.($i & 7),$body,qos : 1),128));
		$amqp = keep(new Amqp('amqp://guest:guest@127.0.0.1:'.keep(new AmqpBroker)->getPort(),confirms : true))->connect();
		$measure('amqp confirmed',$count,static fn(\Closure $handler) : mixed => $amqp->subscribe('bench',$handler),static fn() : array => map(range(1,$count),static fn() : mixed => $amqp->publish('bench',$body),128));
		$kafka = keep(new Kafka('kafka://127.0.0.1:'.keep(new KafkaBroker)->getPort(),linger : 0.005))->connect();
		$kafka->createTopic('bench',4);
		$measure('kafka acks all',$count,static fn(\Closure $handler) : mixed => $kafka->subscribe('bench',$handler,offset : 'earliest',maxWait : 0.05),static fn() : array => map(range(1,$count),static fn(int $i) : mixed => $kafka->publish('bench',$body,key : 'key-'.($i & 31)),256));
		return $results;
	}
);

$selected = empty($names) ? $benchmarks : array_intersect_key($benchmarks,array_flip($names));

$rounds = max(1,intval($options['rounds']));

$report = array('driver'=>Loop::name(),'php'=>PHP_VERSION,'scale'=>$options['scale'],'rounds'=>$rounds,'results'=>array());

$began = microtime(true);

$failed = false;

$runner = async(static function() use($selected,$rounds,$options,$format,& $report,& $failed) : void {
	$options['json'] or printf('%s driver , PHP %s , scale %s , best of %d rounds'.PHP_EOL.PHP_EOL,Loop::name(),PHP_VERSION,$options['scale'],$rounds);
	foreach($selected as $name => $benchmark){
		$best = array();
		try {
			for($round = 0;$round < $rounds;$round++){
				foreach($benchmark() as $label => list($value,$unit)){
					$lower = in_array($unit,array('ms','KB'),true);
					$best[$label] = array(isset($best[$label]) ? ($lower ? min($best[$label][0],$value) : max($best[$label][0],$value)) : $value,$unit);
				}
				Suite::cleanup();
				gc_collect_cycles();
				delay(0.05);
			}
		} catch(\Throwable $error){
			Suite::cleanup();
			$failed = true;
			fwrite(STDERR,'The benchmark '.$name.' failed : '.get_class($error).' : '.$error->getMessage().PHP_EOL);
			continue;
		}
		$report['results'][$name] = $best;
		if($options['json'] === false){
			$title = $name;
			foreach($best as $label => list($value,$unit)){
				printf('%-13s%-40s%14s %s'.PHP_EOL,$title,$label,$format($value),$unit);
				$title = strval(null);
			}
		}
	}
});

Loop::run();

$report['memory'] = round(memory_get_peak_usage() / 1048576,1);

$report['seconds'] = round(microtime(true) - $began,1);

if($options['json']){
	echo json_encode($report,JSON_PRETTY_PRINT),PHP_EOL;
} else {
	printf(PHP_EOL.'peak memory %.1f MB , %.1f s'.PHP_EOL,$report['memory'],$report['seconds']);
}

exit(($failed or $runner->isComplete() === false) ? 1 : 0);

?>
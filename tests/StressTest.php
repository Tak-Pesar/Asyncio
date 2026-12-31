<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TaskGroup;

use Tak\Asyncio\TaskState;

use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Sync\Queue;

use Tak\Asyncio\Sync\Channel;

use Tak\Asyncio\Sync\Semaphore;

use Tak\Asyncio\Socket\Server;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Messaging\Nats;

use Tak\Asyncio\Messaging\Mqtt;

use Tak\Asyncio\Messaging\Amqp;

use Tak\Asyncio\Messaging\Kafka;

use Tak\Asyncio\Messaging\Message;

use Tak\Asyncio\Tests\Brokers\NatsBroker;

use Tak\Asyncio\Tests\Brokers\MqttBroker;

use Tak\Asyncio\Tests\Brokers\AmqpBroker;

use Tak\Asyncio\Tests\Brokers\KafkaBroker;

use Tak\Asyncio\Errors\CancelledError;

use function Tak\Asyncio\map;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\spawn;

use function Tak\Asyncio\settle;

use function Tak\Asyncio\Socket\connect;

use function Tak\Asyncio\Socket\connectTls;

use function Tak\Asyncio\Process\run as execute;

require_once __DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'tasks.php';

require_once __DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'brokers.php';

final class Latency {
	public float $worst = 0.0;
	private float $last;
	private ? string $timer;

	public function __construct(private readonly float $interval = 0.005){
		$this->last = microtime(true);
		$this->timer = Loop::repeat($interval,function() : void {
			$now = microtime(true);
			$this->worst = max($this->worst,$now - $this->last - $this->interval);
			$this->last = $now;
		});
		Suite::$servers []= $this;
	}
	public function close() : float {
		if(is_null($this->timer) === false){
			Loop::cancel($this->timer);
			$this->timer = null;
		}
		return $this->worst;
	}
}

function patience(float $seconds) : float {
	return $seconds * max(1.0,Suite::$stress);
}

test('stress : thousands of tasks and timers settle while the loop stays responsive',function() : void {
	$count = Suite::scale(5000,100);
	$watch = new Latency;
	$done = 0;
	$sum = 0;
	$tasks = array();
	$started = microtime(true);
	for($i = 0;$i < $count;$i++){
		$tasks []= async(static function() use($i,& $done,& $sum) : int {
			delay(($i % 50) / 1000);
			$done++;
			$sum += $i;
			return $i;
		});
	}
	$results = await($tasks);
	$elapsed = microtime(true) - $started;
	same($count,$done);
	same(intdiv($count * ($count - 1),2),$sum);
	same(range(0,$count - 1),$results);
	truthy($elapsed < patience(5),$count.' tasks took '.round($elapsed,3).' seconds');
	$fired = 0;
	$timers = array();
	for($i = 0;$i < $count;$i++){
		$timers []= Loop::delay(($i % 20) / 1000,static function() use(& $fired) : void {
			$fired++;
		});
	}
	foreach(array_slice($timers,0,intdiv($count,2)) as $id){
		Loop::cancel($id);
	}
	$ticks = 0;
	$repeat = Loop::repeat(0.001,static function() use(& $ticks) : void {
		$ticks++;
	});
	eventually(static function() use(& $fired,$count) : bool {
		return $fired === $count - intdiv($count,2);
	},patience(5),'The timers that were not cancelled never all fired');
	delay(0.05);
	Loop::cancel($repeat);
	same($count - intdiv($count,2),$fired);
	truthy($ticks >= (Suite::WINDOWS ? 2 : 10),'The repeating timer fired '.$ticks.' times');
	$sleepers = array();
	for($i = 0;$i < $count;$i++){
		$sleepers []= spawn(static fn() : null => delay(60));
	}
	delay(0.01);
	$started = microtime(true);
	foreach($sleepers as $task){
		$task->cancel();
	}
	list($errors,$values) = settle($sleepers);
	same(array($count,0),array(count($errors),count($values)));
	truthy(array_reduce($errors,static fn(bool $carry,\Throwable $error) : bool => ($carry and $error instanceof CancelledError),true));
	truthy(microtime(true) - $started < patience(3),'Cancelling '.$count.' sleeping tasks was slow');
	$worst = $watch->close();
	truthy($worst < patience(0.5),'The loop was held for '.round($worst * 1000).' ms');
	unset($tasks,$sleepers,$errors,$results);
	gc_collect_cycles();
	same(0,TaskState::$alive);
});

test('stress : a slow task never holds back the fast ones',function() : void {
	$count = Suite::scale(2000,50);
	$order = array();
	$slow = async(static function() use(& $order) : void {
		delay(patience(0.5));
		$order []= 'slow';
	});
	$started = microtime(true);
	$fast = map(range(1,$count),static function(int $number) : int {
		delay(0.001);
		return $number * 2;
	},64);
	$order []= 'fast';
	$elapsed = microtime(true) - $started;
	same($count * ($count + 1),array_sum($fast));
	truthy($slow->isComplete() === false,$count.' fast tasks took '.round($elapsed,3).' seconds and finished behind the slow one');
	$slow->await();
	same(array('fast','slow'),$order);
	$watch = new Latency;
	$pool = workers(max : 2);
	$blocking = $pool->submit('Tak\Asyncio\Tests\Tasks\square',array(9,300));
	$beats = 0;
	$beating = async(static function() use(& $beats,$blocking) : void {
		while($blocking->isComplete() === false){
			delay(0.005);
			$beats++;
		}
	});
	$quick = array();
	for($i = 0;$i < 200;$i++){
		$quick []= async(static fn() : int => $i);
	}
	same(19900,array_sum(await($quick)));
	truthy($blocking->isComplete() === false,'Two hundred tasks finish before a worker that sleeps for 300 ms');
	same(81,$blocking->await());
	$beating->await();
	$worst = $watch->close();
	truthy($beats >= 20,'The loop ran '.$beats.' rounds while a worker was blocked');
	truthy($worst < 0.2,'A blocked worker held the loop for '.round($worst * 1000).' ms');
	$port = serve(static function(StreamSocket $client) : void {
		$request = strval($client->read(null,5));
		str_starts_with($request,'slow') and delay(0.4);
		$client->write('echo '.$request);
	});
	$answers = array();
	$peers = array();
	foreach(array('slow','fast-1','fast-2','fast-3') as $name){
		$peers []= async(static function() use($port,$name,& $answers) : void {
			$socket = connect('127.0.0.1',$port,2);
			$socket->write($name);
			$answers []= strval($socket->read(null,5));
			$socket->close();
		});
	}
	await($peers);
	same('echo slow',end($answers));
	same(4,count($answers));
});

test('stress : queues , channels , semaphores and mutexes stay consistent under contention',function() : void {
	$producers = Suite::scale(40,4);
	$each = Suite::scale(250,10);
	$queue = new Queue(16);
	$deepest = 0;
	$sum = 0;
	$seen = 0;
	$consumers = array();
	for($i = 0;$i < 8;$i++){
		$consumers []= async(static function() use($queue,& $sum,& $seen,& $deepest) : void {
			foreach($queue as $item){
				$deepest = max($deepest,count($queue));
				$sum += $item;
				$seen++;
				$seen % 97 === 0 and delay(0);
			}
		});
	}
	$writers = array();
	for($i = 0;$i < $producers;$i++){
		$writers []= async(static function() use($queue,$each,$i) : void {
			for($j = 1;$j <= $each;$j++){
				$queue->push($i * $each + $j);
			}
		});
	}
	await($writers);
	$queue->close();
	await($consumers);
	$total = $producers * $each;
	same(array($total,intdiv($total * ($total + 1),2)),array($seen,$sum));
	truthy($deepest <= 16,'The bounded queue grew to '.$deepest.' items');
	$channel = new Channel;
	$rounds = Suite::scale(2000,50);
	$echo = async(static function() use($channel,$rounds) : int {
		$received = 0;
		for($i = 0;$i < $rounds;$i++){
			$received += $channel->receive(5);
		}
		return $received;
	});
	for($i = 0;$i < $rounds;$i++){
		$channel->send($i,5);
	}
	same(intdiv($rounds * ($rounds - 1),2),$echo->await());
	$semaphore = new Semaphore(8);
	$active = 0;
	$peak = 0;
	$jobs = Suite::scale(600,20);
	$finished = map(range(1,$jobs),static function(int $number) use($semaphore,& $active,& $peak) : int {
		return $semaphore->use(static function() use($number,& $active,& $peak) : int {
			$peak = max($peak,++$active);
			delay(0.001);
			$active--;
			return $number;
		});
	});
	same(array($jobs,8,0,8),array(count($finished),$peak,$active,$semaphore->getAvailable()));
	$mutex = new Mutex;
	$counter = 0;
	$writers = Suite::scale(300,10);
	map(range(1,$writers),static function() use($mutex,& $counter) : void {
		$mutex->synchronized(static function() use(& $counter) : void {
			$copy = $counter;
			delay(0);
			$counter = $copy + 1;
		});
	});
	same($writers,$counter);
	same(false,$mutex->isLocked());
	$group = new TaskGroup(concurrency : 10);
	$running = 0;
	$widest = 0;
	for($i = 0;$i < Suite::scale(400,20);$i++){
		$group->spawn(static function() use($i,& $running,& $widest) : int {
			$widest = max($widest,++$running);
			delay(0.001);
			$running--;
			return $i;
		});
	}
	$results = $group->join();
	$group->close();
	same(array(Suite::scale(400,20),10),array(count($results),$widest));
});

test('stress : hundreds of TCP and TLS connections echo at the same time',function() : void {
	$connections = Suite::scale(300,10);
	$payload = random_bytes(4096);
	$echo = static function(StreamSocket $client) : void {
		while(is_string($data = $client->read(null,10)) and $data !== strval(null)){
			$client->write($data);
		}
	};
	$server = Server::listen('127.0.0.1',0);
	Suite::$servers []= $server;
	$server->start($echo);
	$port = $server->getPort();
	$watch = new Latency;
	$started = microtime(true);
	$digests = map(range(1,$connections),static function(int $number) use($port,$payload) : string {
		$socket = connect('127.0.0.1',$port,10);
		$socket === false and throw new Failed('The connection '.$number.' was refused');
		$received = strval(null);
		for($round = 0;$round < 5;$round++){
			$socket->write($payload.pack('N',$number));
			$received .= readAll($socket,strlen($payload) + 4);
		}
		$socket->close();
		return md5($received);
	},Suite::WINDOWS ? 64 : 128);
	$elapsed = microtime(true) - $started;
	foreach($digests as $index => $digest){
		$digest === md5(str_repeat($payload.pack('N',$index + 1),5)) or throw new Failed('The connection '.($index + 1).' read back other bytes');
	}
	same($connections,count($digests));
	same($connections,$server->getStats()['accepted']);
	truthy($server->getStats()['peak'] >= min(64,$connections),'Only '.$server->getStats()['peak'].' connections were open at once');
	truthy($elapsed < patience(20),$connections.' connections took '.round($elapsed,3).' seconds');
	eventually(static fn() : bool => $server->getConnectionCount() === 0,5);
	$files = certificates();
	$secure = tlsServer($echo);
	$context = new TlsContext(caFile : $files['ca']);
	$encrypted = Suite::scale(60,4);
	$sizes = map(range(1,$encrypted),static function(int $number) use($secure,$context,$payload) : int {
		$socket = connectTls('localhost',$secure->getPort(),$context,10);
		$socket === false and throw new Failed('The TLS connection '.$number.' was refused');
		$socket->write($payload);
		$length = strlen(readAll($socket,strlen($payload)));
		$socket->close();
		return $length;
	},16);
	same($encrypted * strlen($payload),array_sum($sizes));
	$worst = $watch->close();
	truthy($worst < patience(0.5),'The loop was held for '.round($worst * 1000).' ms');
});

test('stress : HTTP/1.1 and HTTP/2 answer bursts of concurrent requests',function() : void {
	$requests = Suite::scale(600,20);
	$server = httpServer(demo());
	foreach(array('HTTP/1.1'=>false,'HTTP/2'=>'prior') as $label => $mode){
		$client = httpClient(base : 'http://127.0.0.1:'.$server->getPort(),http2 : $mode);
		$slow = async(static fn() : string => $client->get('/slow/400')->read());
		$started = microtime(true);
		$answers = map(range(1,$requests),static function(int $number) use($client) : int {
			$response = $client->get('/users/'.$number,query : array('n'=>$number));
			$response->getStatus() === 200 or throw new Failed('The request '.$number.' was answered with '.$response->getStatus());
			return $response->decode()['id'];
		},32);
		$elapsed = microtime(true) - $started;
		same(intdiv($requests * ($requests + 1),2),array_sum($answers));
		same(array_keys($answers),range(0,$requests - 1));
		truthy($elapsed < patience(20),$requests.' requests over '.$label.' took '.round($elapsed,3).' seconds');
		same('slept 400',$slow->await());
		$bodies = map(range(1,Suite::scale(20,2)),static fn(int $number) : int => strlen($client->post('/echo',body : str_repeat(chr(97 + $number % 26),100000 + $number))->read()),8);
		same(array_map(static fn(int $number) : int => 100000 + $number,range(1,Suite::scale(20,2))),$bodies);
		$client->close();
	}
});

test('stress : processes and workers run batches in parallel',function() : void {
	$watch = new Latency;
	$commands = Suite::scale(24,4);
	$outputs = map(range(1,$commands),static fn(int $number) : string => execute(php('usleep(20000);echo $argv[1] * 3;',strval($number)))->stdout,8);
	same(array_map(static fn(int $number) : string => strval($number * 3),range(1,$commands)),$outputs);
	$pool = workers(max : 4,queueSize : 4096);
	$tasks = Suite::scale(400,20);
	$squares = $pool->map(range(1,$tasks),'Tak\Asyncio\Tests\Tasks\square');
	same(array_map(static fn(int $number) : int => $number * $number,range(1,$tasks)),$squares);
	$stats = $pool->getStats();
	truthy($stats['workers'] <= 4,'The pool grew to '.$stats['workers'].' workers');
	$blobs = map(range(1,8),static fn(int $number) : int => strlen($pool->run('Tak\Asyncio\Tests\Tasks\blob',array($number << 16))),4);
	same(array_map(static fn(int $number) : int => $number << 16,range(1,8)),$blobs);
	$worst = $watch->close();
	truthy($worst < patience(0.5),'The loop was held for '.round($worst * 1000).' ms');
});

test('stress : the messaging clients move thousands of messages through the brokers',function() : void {
	$collect = static function(? int & $count,? int & $bytes) : \Closure {
		$count = 0;
		$bytes = 0;
		return static function(Message $message) use(& $count,& $bytes) : void {
			$count++;
			$bytes += strlen($message->body);
			$message->ack();
		};
	};
	$arrived = static function(? int & $count,int $expected) : \Closure {
		return static function() use(& $count,$expected) : bool {
			return $count >= $expected;
		};
	};
	$watch = new Latency;
	$messages = Suite::scale(3000,50);
	$nats = client(Nats::class,'nats://127.0.0.1:'.broker(NatsBroker::class)->getPort())->connect();
	$nats->subscribe('stress.>',$collect($count,$bytes));
	$nats->flush();
	map(range(1,10),static function(int $worker) use($nats,$messages) : void {
		for($i = $worker;$i <= $messages;$i += 10){
			$nats->publish('stress.'.$worker,str_repeat('n',$i % 512));
		}
	});
	$nats->flush();
	eventually($arrived($count,$messages),patience(10),'NATS delivered '.$count.' of '.$messages.' messages');
	same(array($messages,array_sum(array_map(static fn(int $i) : int => $i % 512,range(1,$messages)))),array($count,$bytes));
	$messages = Suite::scale(1000,20);
	$mqtt = client(Mqtt::class,'mqtt://127.0.0.1:'.broker(MqttBroker::class)->getPort(),clientId : 'stress')->connect();
	$mqtt->subscribe('stress/#',$collect($count,$bytes),qos : 1);
	map(range(1,$messages),static fn(int $i) : mixed => $mqtt->publish('stress/'.($i % 7),str_repeat('m',$i % 256),qos : $i % 3),64);
	eventually($arrived($count,$messages),patience(10),'MQTT delivered '.$count.' of '.$messages.' messages');
	same(array($messages,array_sum(array_map(static fn(int $i) : int => $i % 256,range(1,$messages)))),array($count,$bytes));
	$amqp = client(Amqp::class,'amqp://guest:guest@127.0.0.1:'.broker(AmqpBroker::class)->getPort(),confirms : true)->connect();
	$amqp->subscribe('stress',$collect($count,$bytes));
	map(range(1,$messages),static fn(int $i) : mixed => $amqp->publish('stress',str_repeat('a',$i % 256)),64);
	eventually($arrived($count,$messages),patience(10),'AMQP delivered '.$count.' of '.$messages.' messages');
	same(array($messages,array_sum(array_map(static fn(int $i) : int => $i % 256,range(1,$messages)))),array($count,$bytes));
	$kafka = client(Kafka::class,'kafka://127.0.0.1:'.broker(KafkaBroker::class)->getPort(),linger : 0.005)->connect();
	$kafka->createTopic('stress',4);
	$offsets = map(range(1,$messages),static fn(int $i) : array => $kafka->publish('stress',str_repeat('k',$i % 256),key : 'key-'.($i % 32)),128);
	same($messages,count($offsets));
	same($messages,array_sum($kafka->offsets('stress','latest')));
	$kafka->subscribe('stress',$collect($count,$bytes),offset : 'earliest',maxWait : 0.05);
	eventually($arrived($count,$messages),patience(10),'Kafka delivered '.$count.' of '.$messages.' messages');
	same(array($messages,array_sum(array_map(static fn(int $i) : int => $i % 256,range(1,$messages)))),array($count,$bytes));
	$worst = $watch->close();
	truthy($worst < patience(0.5),'The loop was held for '.round($worst * 1000).' ms');
});

test('stress : repeated rounds of work give their memory back',function() : void {
	$server = httpServer(demo());
	$client = httpClient(base : 'http://127.0.0.1:'.$server->getPort());
	$round = static function() use($client) : void {
		$queue = new Queue(32);
		$reader = async(static function() use($queue) : int {
			$total = 0;
			foreach($queue as $item){
				$total += strlen($item);
			}
			return $total;
		});
		map(range(1,200),static fn(int $number) : null => $queue->push(str_repeat('q',1024)),16);
		$queue->close();
		same(204800,$reader->await());
		same(20,count(map(range(1,20),static fn(int $number) : string => $client->get('/sized/2048')->read(),4)));
	};
	for($i = 0;$i < 3;$i++){
		$round();
	}
	gc_collect_cycles();
	$before = memory_get_usage();
	for($i = 0;$i < Suite::scale(20,5);$i++){
		$round();
	}
	gc_collect_cycles();
	$grown = memory_get_usage() - $before;
	truthy($grown < 1 << 20,'The rounds kept '.$grown.' bytes');
	$client->close();
});

?>
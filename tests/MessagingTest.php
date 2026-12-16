<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Messaging\Nats;

use Tak\Asyncio\Messaging\Mqtt;

use Tak\Asyncio\Messaging\Amqp;

use Tak\Asyncio\Messaging\Kafka;

use Tak\Asyncio\Messaging\Client;

use Tak\Asyncio\Messaging\Session;

use Tak\Asyncio\Messaging\Message;

use Tak\Asyncio\Messaging\Subscription;

use Tak\Asyncio\Messaging\MessagingError;

use Tak\Asyncio\Messaging\Mqtt\Packet;

use Tak\Asyncio\Messaging\Kafka\Broker as Node;

use Tak\Asyncio\Messaging\Kafka\Records;

use Tak\Asyncio\Tests\Brokers\NatsBroker;

use Tak\Asyncio\Tests\Brokers\MqttBroker;

use Tak\Asyncio\Tests\Brokers\AmqpBroker;

use Tak\Asyncio\Tests\Brokers\KafkaBroker;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\Socket\connect;

use function Tak\Asyncio\Messaging\client as make;

use function Tak\Asyncio\Messaging\connect as join;

require_once __DIR__.DIRECTORY_SEPARATOR.'fixtures'.DIRECTORY_SEPARATOR.'brokers.php';

function broker(string $class,mixed ...$arguments) : object {
	$broker = new $class(...$arguments);
	Suite::$servers []= $broker;
	return $broker;
}

function client(string $class,string $dsn,mixed ...$options) : Client {
	$session = is_subclass_of($class,Session::class) ? array('reconnectDelay'=>0.02,'maxReconnectDelay'=>0.1) : array('retryDelay'=>0.02);
	$client = new $class($dsn,...($options + $session + array('connectTimeout'=>3)));
	Suite::$servers []= $client;
	return $client;
}

function endpoint(string $name) : string {
	$defaults = array('nats'=>'nats://127.0.0.1:4222','mqtt'=>'mqtt://127.0.0.1:1883','amqp'=>'amqp://guest:guest@127.0.0.1:5672','kafka'=>'kafka://127.0.0.1:9092');
	$dsn = getenv('ASYNCIO_'.strtoupper($name)) ?: $defaults[$name];
	if(array_key_exists($dsn,Suite::$reachable) === false){
		list($endpoints) = Session::parse($dsn,0,array($name),array($name.'s','tls','ssl'));
		try {
			$socket = connect($endpoints[0]['host'],$endpoints[0]['port'],2);
			Suite::$reachable[$dsn] = $socket !== false;
			$socket === false || $socket->close();
		} catch(\Throwable){
			Suite::$reachable[$dsn] = false;
		}
	}
	Suite::$reachable[$dsn] || skip('The '.$name.' server is not reachable');
	return $dsn;
}

function bodies(array $messages) : array {
	return array_map(static fn(Message $message) : string => $message->body,$messages);
}

test('nats : publishes and subscribes with wildcards , headers , queue groups and requests',function() : void {
	$broker = broker(NatsBroker::class);
	$client = client(Nats::class,'nats://127.0.0.1:'.$broker->getPort(),name : 'tester');
	same(false,$client->isConnected());
	truthy($client->connect()->isConnected());
	same('mock',$client->getInfo()['server_name']);
	same('tester',current($broker->clients)['options']['name']);
	$exact = $client->subscribe('orders.created');
	$single = $client->subscribe('orders.*');
	$tail = $client->subscribe('orders.>');
	$client->publish('orders.created','first');
	$client->publish('orders.eu.updated','second',array('Trace'=>'abc','Tags'=>array('a','b')));
	$client->publish('invoices.created','third');
	$client->flush();
	same('first',$exact->receive(2)->body);
	same('first',$single->receive(2)->body);
	same(0,count($single));
	$messages = $tail->fetch(2,2);
	same(array('first','second'),bodies($messages));
	same('orders.eu.updated',$messages[1]->topic);
	same('abc',$messages[1]->header('trace'));
	same(array('a','b'),$messages[1]->headers['Tags']);
	same(array(),$messages[0]->headers);
	same(0,count($tail));
	$workers = array($client->subscribe('jobs',null,'workers'),$client->subscribe('jobs',null,'workers'),$client->subscribe('jobs',null,'workers'));
	$observer = $client->subscribe('jobs');
	for($i = 0;$i < 30;$i++){
		$client->publish('jobs',strval($i));
	}
	$client->flush();
	same(array(10,10,10),array_map(count(...),$workers));
	same(30,count($observer));
	$seen = array_merge(...array_map(static fn(Subscription $worker) : array => bodies($worker->fetch(10,1)),$workers));
	sort($seen,SORT_NUMERIC);
	same(array_map(strval(...),range(0,29)),$seen);
	$client->subscribe('math.double',static function(Message $message) : void {
		$message->reply(strval(intval($message->body) * 2),array('Unit'=>'points'));
	});
	$reply = $client->request('math.double','21');
	same('42',$reply->body);
	same('points',$reply->header('Unit'));
	$futures = array();
	for($i = 0;$i < 50;$i++){
		$futures []= async(static fn() : string => $client->request('math.double',strval($i))->body);
	}
	same(array_map(static fn(int $i) : string => strval($i * 2),range(0,49)),array_map(static fn(object $future) : string => $future->await(),$futures));
	$error = throws(MessagingError::class,static fn() : Message => $client->request('nobody.home','ping'),'No responders');
	same(503,$error->getCode());
	$client->subscribe('slow.service',static fn(Message $message) : null => null);
	throws(TimeoutError::class,static fn() : Message => $client->request('slow.service','ping',array(),0.1));
	$limited = $client->subscribe('limited',max : 2);
	for($i = 0;$i < 5;$i++){
		$client->publish('limited',strval($i));
	}
	$client->flush();
	same(array('0','1'),bodies($limited->fetch(5,0.2)));
	same(false,$limited->isActive());
	$count = count(current($broker->clients)['subscriptions']);
	$exact->unsubscribe();
	$client->publish('orders.created','after');
	$client->flush();
	same(null,$exact->receive(0.2));
	same($count - 1,count(current($broker->clients)['subscriptions']));
	same('after',$single->receive(1)->body);
	$quiet = client(Nats::class,'nats://127.0.0.1:'.$broker->getPort(),echo : false);
	$own = $quiet->subscribe('echo.test');
	$quiet->flush();
	$quiet->publish('echo.test','mine');
	$client->publish('echo.test','theirs');
	$client->flush();
	$quiet->flush();
	same(array('theirs'),bodies($own->fetch(2,0.2)));
	throws(MessagingError::class,static fn() : mixed => $client->publish('bad subject','x'),'is not valid');
	throws(MessagingError::class,static fn() : mixed => $client->publish('orders.*','x'),'wildcards');
	throws(MessagingError::class,static fn() : mixed => $client->publish('orders','x',array("Bad\r\nName"=>'x')),'is not valid');
	$stats = $client->getStats();
	truthy($stats['connected']);
	truthy($stats['published'] >= 90 and $stats['received'] >= 90);
	same(50 + 3,$stats['requests']);
	$closed = false;
	$client->on('close',static function() use(& $closed) : void {
		$closed = true;
	});
	$client->drain();
	truthy($closed);
	truthy($client->isClosed());
	same(false,$single->isActive());
	throws(ClosedError::class,static fn() : mixed => $client->publish('orders.created','late'));
	$small = broker(NatsBroker::class);
	$small->maxPayload = 1024;
	$limited = client(Nats::class,'nats://127.0.0.1:'.$small->getPort());
	$limited->connect();
	throws(MessagingError::class,static fn() : mixed => $limited->publish('big',str_repeat('x',2000)),'maximum payload of 1024');
	$limited->publish('big',str_repeat('x',1024));
	$limited->flush();
});

test('nats : authenticates with users and tokens and upgrades to TLS',function() : void {
	$files = certificates();
	$broker = broker(NatsBroker::class);
	$broker->users = array('alice'=>'wonder');
	$port = $broker->getPort();
	$client = client(Nats::class,'nats://alice:wonder@127.0.0.1:'.$port);
	$inbox = $client->subscribe('private');
	$client->publish('private','hello');
	same('hello',$inbox->receive(2)->body);
	$wrong = client(Nats::class,'nats://alice:nope@127.0.0.1:'.$port);
	$error = throws(MessagingError::class,static fn() : Client => $wrong->connect(),'Authorization Violation');
	same(false,$error->retryable);
	same(false,$wrong->isConnected());
	throws(MessagingError::class,static fn() : Client => client(Nats::class,'nats://127.0.0.1:'.$port)->connect(),'Authorization');
	truthy(client(Nats::class,'nats://127.0.0.1:'.$port,user : 'alice',password : 'wonder')->connect()->isConnected());
	$tokens = broker(NatsBroker::class);
	$tokens->token = 's3cr3t';
	truthy(client(Nats::class,'nats://s3cr3t@127.0.0.1:'.$tokens->getPort())->connect()->isConnected());
	truthy(client(Nats::class,'nats://127.0.0.1:'.$tokens->getPort(),token : 's3cr3t')->connect()->isConnected());
	throws(MessagingError::class,static fn() : Client => client(Nats::class,'nats://127.0.0.1:'.$tokens->getPort(),token : 'other')->connect());
	$secure = broker(NatsBroker::class,new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key']));
	$trusted = client(Nats::class,'nats://localhost:'.$secure->getPort(),tls : new TlsContext(caFile : $files['ca']));
	$inbox = $trusted->subscribe('secure.>');
	$trusted->publish('secure.one','over tls',array('Kind'=>'secret'));
	$message = $inbox->receive(2);
	same('over tls',$message->body);
	same('secret',$message->header('Kind'));
	truthy($trusted->getInfo()['tls_required']);
	same('pong',$trusted->subscribe('ping',static fn(Message $message) : null => $message->reply('pong')) instanceof Subscription ? $trusted->request('ping')->body : null);
	$rogue = client(Nats::class,'tls://localhost:'.$secure->getPort(),tls : new TlsContext(caFile : $files['rogue']),reconnect : false);
	throws(MessagingError::class,static fn() : Client => $rogue->connect());
	same(false,$rogue->isConnected());
});

test('nats : reconnects , resubscribes , discovers servers and detects dead connections',function() : void {
	$broker = broker(NatsBroker::class);
	$client = client(Nats::class,'nats://127.0.0.1:'.$broker->getPort());
	$events = array();
	foreach(array('disconnect','reconnect','close','error') as $event){
		$client->on($event,static function() use(& $events,$event) : void {
			$events []= $event;
		});
	}
	$inbox = $client->subscribe('news.*');
	$group = $client->subscribe('tasks',null,'pool');
	$client->subscribe('echo',static fn(Message $message) : null => $message->reply($message->body));
	same('one',$client->request('echo','one')->body);
	$broker->drop();
	eventually(static function() use(& $events) : bool {
		return in_array('disconnect',$events,true);
	},2);
	$client->publish('news.buffered','sent while offline');
	eventually(static function() use(& $events) : bool {
		return in_array('reconnect',$events,true);
	},3);
	same('sent while offline',$inbox->receive(2)->body);
	same('two',$client->request('echo','two')->body);
	$client->publish('tasks','job');
	same('job',$group->receive(2)->body);
	same(1,$client->getStats()['reconnects']);
	same(3,count(current($broker->clients)['subscriptions']) - 1);
	$pending = async(static fn() : Message => $client->request('news.unanswered','x',array(),5));
	delay(0.05);
	$broker->drop();
	throws(ClosedError::class,static fn() : Message => $pending->await());
	eventually(static fn() : bool => $client->isConnected(),3);
	same('three',$client->request('echo','three')->body);
	$backup = broker(NatsBroker::class);
	$primary = broker(NatsBroker::class);
	$primary->urls = array('127.0.0.1:'.$backup->getPort());
	$roaming = client(Nats::class,'nats://127.0.0.1:'.$primary->getPort());
	$feed = $roaming->subscribe('feed');
	$roaming->connect();
	same(2,count($roaming->getServers()));
	$address = '127.0.0.1:'.$primary->getPort();
	$primary->close();
	eventually(static fn() : bool => $roaming->isConnected() and $backup->getConnectionCount() === 1,3);
	$roaming->publish('feed','from the backup');
	same('from the backup',$feed->receive(2)->body);
	$static = client(Nats::class,'nats://'.$address.',127.0.0.1:'.$backup->getPort(),discover : false);
	truthy($static->connect()->isConnected());
	same(2,$backup->getConnectionCount());
	$lonely = broker(NatsBroker::class);
	$fragile = client(Nats::class,'nats://127.0.0.1:'.$lonely->getPort(),maxReconnects : 2);
	$failure = null;
	$fragile->on('close',static function(? \Throwable $error = null) use(& $failure) : void {
		$failure = $error;
	});
	$watch = $fragile->subscribe('anything');
	$fragile->flush();
	$lonely->close();
	eventually(static fn() : bool => $fragile->isClosed(),5);
	truthy($failure instanceof MessagingError);
	truthy(str_contains($failure->getMessage(),'could not be restored'));
	throws(MessagingError::class,static fn() : ? Message => $watch->receive(1));
	throws(ClosedError::class,static fn() : mixed => $fragile->publish('anything','x'));
	$pongs = 0;
	$port = serve(static function(StreamSocket $socket) use(& $pongs) : void {
		$socket->write('INFO {"server_id":"MUTE","max_payload":1048576,"headers":true}'."\r\n");
		while(is_string($data = $socket->read()) and $data !== strval(null)){
			if(str_contains($data,'PING') and $pongs++ === 0){
				$socket->write("PONG\r\n");
			}
		}
	});
	$mute = client(Nats::class,'nats://127.0.0.1:'.$port,pingInterval : 0.05,maxPings : 2,reconnect : false);
	$reason = null;
	$mute->on('disconnect',static function(\Throwable $error) use(& $reason) : void {
		$reason = $error;
	});
	$mute->connect();
	eventually(static function() use(& $reason) : bool {
		return is_null($reason) === false;
	},3);
	truthy(str_contains($reason->getMessage(),'stopped answering pings'),$reason->getMessage());
	truthy($mute->isClosed());
});

test('nats : bounds subscriptions and the reconnect buffer',function() : void {
	$broker = broker(NatsBroker::class);
	$client = client(Nats::class,'nats://127.0.0.1:'.$broker->getPort(),bufferSize : 4096);
	$lossy = $client->subscribe('ticks',capacity : 4,drop : true);
	$stop = ticker($ticks,0.002);
	for($i = 0;$i < 20;$i++){
		$client->publish('ticks',strval($i));
	}
	$client->flush();
	same(4,count($lossy));
	same(array('received'=>20,'dropped'=>16,'pending'=>4),array_intersect_key($lossy->getStats(),array('received'=>true,'dropped'=>true,'pending'=>true)));
	same(array('0','1','2','3'),bodies($lossy->fetch(10,0.1)));
	$lossy->cancel();
	$steady = $client->subscribe('steps',capacity : 4);
	$other = $client->subscribe('other',capacity : 4);
	for($i = 0;$i < 20;$i++){
		$client->publish('steps',strval($i));
	}
	$client->publish('other','independent');
	delay(0.1);
	same(4,count($steady));
	same(0,count($other));
	same(array_map(strval(...),range(0,19)),bodies($steady->fetch(20,2)));
	same('independent',$other->receive(1)->body);
	same(0,$steady->getStats()['dropped']);
	$handled = array();
	$client->subscribe('work',static function(Message $message) use(& $handled) : void {
		delay(0.01);
		$handled []= $message->body;
	});
	$fast = $client->subscribe('fast');
	for($i = 0;$i < 10;$i++){
		$client->publish('work',strval($i));
	}
	$client->publish('fast','no waiting');
	$started = microtime(true);
	same('no waiting',$fast->receive(1)->body);
	truthy(microtime(true) - $started < 0.08);
	eventually(static function() use(& $handled) : bool {
		return count($handled) === 10;
	},2);
	same(array_map(strval(...),range(0,9)),$handled);
	$errors = array();
	$client->on('error',static function(\Throwable $error) use(& $errors) : void {
		$errors []= $error->getMessage();
	});
	$client->subscribe('faulty',static fn(Message $message) : never => throw new \RuntimeException('handler failed on '.$message->body));
	$client->publish('faulty','a');
	$client->publish('faulty','b');
	eventually(static function() use(& $errors) : bool {
		return count($errors) === 2;
	},2);
	same(array('handler failed on a','handler failed on b'),$errors);
	$stop();
	truthy($ticks > 20);
	$broker->close();
	eventually(static fn() : bool => $client->isConnected() === false,2);
	$client->publish('steps',str_repeat('x',2000));
	$client->publish('steps',str_repeat('x',2000));
	$error = throws(MessagingError::class,static fn() : mixed => $client->publish('steps',str_repeat('x',2000)),'reconnect buffer of 4096 bytes is full');
	truthy($error->retryable);
});

test('nats : jetstream stores , deduplicates , delivers and acknowledges messages',function() : void {
	$plain = broker(NatsBroker::class);
	$error = throws(MessagingError::class,static fn() : array => client(Nats::class,'nats://127.0.0.1:'.$plain->getPort())->jetstream()->info(),'JetStream is not enabled');
	same(503,$error->getCode());
	$broker = broker(NatsBroker::class);
	$broker->jetstream = true;
	$client = client(Nats::class,'nats://127.0.0.1:'.$broker->getPort());
	$stream = $client->jetstream();
	same(0,$stream->info()['streams']);
	$created = $stream->createStream('ORDERS',array('orders.>'),array('storage'=>'memory','max_msgs'=>1000));
	same(array('orders.>'),$created['config']['subjects']);
	same('memory',$created['config']['storage']);
	same(array('ORDERS'),$stream->streams());
	same(10058,throws(MessagingError::class,static fn() : array => $stream->createStream('ORDERS',array('other.>')),'already in use')->getCode());
	same(10059,throws(MessagingError::class,static fn() : array => $stream->streamInfo('MISSING'),'not found')->getCode());
	throws(MessagingError::class,static fn() : array => $stream->streamInfo('bad.name'),'is not valid');
	$live = $client->subscribe('orders.*');
	same(array('stream'=>'ORDERS','sequence'=>1,'duplicate'=>false),$stream->publish('orders.new','first',array('Kind'=>'order'),'id-1'));
	same(array('stream'=>'ORDERS','sequence'=>1,'duplicate'=>true),$stream->publish('orders.new','first again',array(),'id-1'));
	same(2,$stream->publish('orders.paid','second',expectedStream : 'ORDERS',expectedSequence : 1)['sequence']);
	same(10071,throws(MessagingError::class,static fn() : array => $stream->publish('orders.paid','stale',expectedSequence : 1),'wrong last sequence')->getCode());
	same(10060,throws(MessagingError::class,static fn() : array => $stream->publish('orders.paid','elsewhere',expectedStream : 'OTHER'))->getCode());
	same(503,throws(MessagingError::class,static fn() : array => $stream->publish('unbound.subject','lost'),'No stream listens')->getCode());
	same(3,$stream->publish('orders.new','third')['sequence']);
	same(array('first','second','third'),bodies($live->fetch(3,1)));
	same(3,$stream->streamInfo('ORDERS')['state']['messages']);
	$stored = $stream->getMessage('ORDERS',1);
	same('first',$stored->body);
	same('orders.new',$stored->topic);
	same('order',$stored->header('Kind'));
	same(1,$stored->id);
	same('third',$stream->getMessage('ORDERS',lastBySubject : 'orders.new')->body);
	same(null,$stream->getMessage('ORDERS',99));
	$consumer = $stream->createConsumer('ORDERS','billing');
	same('explicit',$consumer['config']['ack_policy']);
	same(3,$consumer['num_pending']);
	$batch = $stream->fetch('ORDERS','billing',2,1);
	same(array('first','second'),bodies($batch));
	same(array(1,2),array_map(static fn(Message $message) : int => $message->id,$batch));
	same('orders.new',$batch[0]->topic);
	same('billing',$batch[0]->attribute('consumer'));
	same(1,$batch[1]->attribute('pending'));
	same(false,$batch[0]->redelivered);
	truthy($batch[0]->needsAck());
	$batch[0]->ack();
	$batch[1]->nack();
	$client->flush();
	$again = $stream->fetch('ORDERS','billing',5,0.2);
	same(array('second','third'),bodies($again));
	truthy($again[0]->redelivered);
	same(2,$again[0]->attribute('delivered'));
	$again[0]->ack();
	$again[1]->reject();
	$client->flush();
	$info = $stream->consumerInfo('ORDERS','billing');
	same(0,$info['num_ack_pending']);
	same(0,$info['num_pending']);
	same(array(),$stream->fetch('ORDERS','billing',1,0.1,true));
	$started = microtime(true);
	same(array(),$stream->fetch('ORDERS','billing',1,0.15));
	truthy(microtime(true) - $started >= 0.14);
	$waiting = async(static fn() : array => $stream->fetch('ORDERS','billing',1,2));
	delay(0.05);
	$stream->publish('orders.late','fourth');
	same(array('fourth'),bodies($waiting->await()));
	$stream->createConsumer('ORDERS','audit',array('filter_subject'=>'orders.new'));
	$received = array();
	$subscription = $stream->consume('ORDERS','audit',static function(Message $message) use(& $received) : void {
		$received []= $message->body;
		$message->ack();
	},2,0.2);
	eventually(static function() use(& $received) : bool {
		return count($received) === 2;
	},2);
	same(array('first','third'),$received);
	$stream->publish('orders.new','fifth');
	eventually(static function() use(& $received) : bool {
		return count($received) === 3;
	},2);
	$subscription->cancel();
	same(10014,throws(MessagingError::class,static fn() : array => $stream->consumerInfo('ORDERS','missing'))->getCode());
	truthy($stream->deleteConsumer('ORDERS','audit'));
	same(5,$stream->purgeStream('ORDERS'));
	same(0,$stream->streamInfo('ORDERS')['state']['messages']);
	truthy($stream->deleteStream('ORDERS'));
	same(array(),$stream->streams());
});

test('mqtt : publishes and receives with QoS 0 , 1 and 2 on MQTT 5.0 and 3.1.1',function() : void {
	foreach(array(5,4) as $version){
		$broker = broker(MqttBroker::class);
		$dsn = 'mqtt://127.0.0.1:'.$broker->getPort();
		$client = client(Mqtt::class,$dsn,version : $version,clientId : 'device-'.$version);
		same(false,$client->isConnected());
		truthy($client->connect()->isConnected());
		same('device-'.$version,$client->getClientId());
		same(false,$client->hasSession());
		truthy(in_array('CONNECT device-'.$version.' v'.$version,$broker->log,true));
		$plus = $client->subscribe('sensors/+/temperature',null,1);
		$hash = $client->subscribe('sensors/#',null,2);
		$exact = $client->subscribe('sensors/kitchen/humidity');
		foreach(array(0,1,2) as $qos){
			$client->publish('sensors/kitchen/temperature','t'.$qos,qos : $qos);
		}
		$client->publish('sensors/kitchen/humidity','h',qos : 2);
		$client->publish('alarms/fire','nobody listens',qos : 1);
		same(array('t0','t1','t2'),bodies($plus->fetch(3,2)));
		$messages = $hash->fetch(4,2);
		same(array('t0','t1','t2','h'),bodies($messages));
		same(array(0,1,2,2),array_map(static fn(Message $message) : int => $message->attribute('qos'),$messages));
		same('sensors/kitchen/temperature',$messages[0]->topic);
		same(false,$messages[0]->attribute('retained'));
		same('h',$exact->receive(2)->body);
		same(0,count($plus) + count($hash) + count($exact));
		$client->publish('status/door','open',qos : 1,retain : true);
		$client->publish('status/window','closed',retain : true);
		$late = $client->subscribe('status/#',null,1);
		$retained = $late->fetch(2,2);
		$states = array_column(array_map(static fn(Message $message) : array => array($message->topic,$message->body,$message->attribute('retained')),$retained),null,0);
		same(array('status/door','open',true),$states['status/door']);
		same(array('status/window','closed',true),$states['status/window']);
		$client->publish('status/door',strval(null),retain : true);
		same(strval(null),$late->receive(2)->body);
		same(array('status/window'),array_keys($broker->retained));
		$large = random_bytes(300000);
		$client->publish('sensors/blob',$large,qos : 1);
		same($large,$hash->receive(5)->body);
		throws(MessagingError::class,static fn() : Subscription => $client->subscribe('forbidden/zone'),'refused the subscription');
		throws(MessagingError::class,static fn() : Subscription => $client->subscribe('sensors/#'),'already subscribed');
		throws(MessagingError::class,static fn() : Subscription => $client->subscribe('sensors/#/deep'));
		throws(MessagingError::class,static fn() : mixed => $client->publish('sensors/+/temperature','x'));
		throws(MessagingError::class,static fn() : mixed => $client->publish('sensors/a','x',qos : 3),'quality of service');
		$exact->unsubscribe();
		same(false,array_key_exists('sensors/kitchen/humidity',$broker->sessions['device-'.$version]['subscriptions']));
		$client->publish('sensors/kitchen/humidity','after',qos : 1);
		same('after',$hash->receive(2)->body);
		same(null,$exact->receive(0.1));
		if($version === 5){
			$client->publish('sensors/attic/temperature','21.5',array('unit'=>'celsius','source'=>'probe'),1,false,array('contentType'=>'text/plain','responseTopic'=>'replies/attic','correlationData'=>"\x00\x01\x02",'messageExpiry'=>60));
			$message = $plus->receive(2);
			same(array('unit'=>'celsius','source'=>'probe'),$message->headers);
			same('celsius',$message->header('Unit'));
			same('replies/attic',$message->replyTo);
			same('text/plain',$message->attribute('properties')['contentType']);
			same("\x00\x01\x02",$message->attribute('properties')['correlationData']);
			same(60,$message->attribute('properties')['messageExpiry']);
			same('21.5',$hash->receive(2)->body);
			$other = client(Mqtt::class,$dsn,clientId : strval(null));
			$mine = $other->subscribe('chat/room',null,1,noLocal : true);
			same('assigned-',substr($other->getClientId(),0,9));
			$other->publish('chat/room','my own words',qos : 1);
			$client->publish('chat/room','from a friend',qos : 1);
			same(array('from a friend'),bodies($mine->fetch(2,0.2)));
			same(64,$client->getServerProperties()['receiveMaximum']);
			same('5.0',$client->getStats()['version']);
		} else {
			throws(MessagingError::class,static fn() : mixed => $client->publish('sensors/a','x',array('unit'=>'celsius')),'need MQTT 5.0');
			same('3.1.1',$client->getStats()['version']);
		}
		$stats = $client->getStats();
		same(0,$stats['inflight']);
		truthy($stats['published'] >= 9 and $stats['received'] >= 9);
		$client->close();
		truthy($client->isClosed());
		same(false,$hash->isActive());
		throws(ClosedError::class,static fn() : mixed => $client->publish('sensors/a','late'));
		eventually(static fn() : bool => array_key_exists('device-'.$version,$broker->online) === false,2);
	}
	throws(MessagingError::class,static fn() : Mqtt => new Mqtt(version : 3),'protocol version');
	throws(MessagingError::class,static fn() : Mqtt => new Mqtt(cleanSession : false),'client identifier');
});

test('mqtt : keeps sessions , queues offline messages and delivers the last will',function() : void {
	foreach(array(5,4) as $version){
		$broker = broker(MqttBroker::class);
		$dsn = 'mqtt://127.0.0.1:'.$broker->getPort();
		$watcher = client(Mqtt::class,$dsn,version : $version,clientId : 'watcher');
		$status = $watcher->subscribe('clients/+/status',null,1);
		$device = client(Mqtt::class,$dsn,version : $version,clientId : 'device',cleanSession : false,sessionExpiry : 3600,will : array('topic'=>'clients/device/status','body'=>'offline','qos'=>1,'retain'=>true),reconnect : false);
		$device->subscribe('commands/device',null,1);
		same(false,$device->hasSession());
		$broker->online['device']['connection']->close();
		$will = $status->receive(2);
		same('offline',$will->body);
		same('clients/device/status',$will->topic);
		eventually(static fn() : bool => $device->isClosed(),2);
		$watcher->publish('commands/device','reboot',qos : 1);
		$watcher->publish('commands/device','not stored',qos : 0);
		$watcher->publish('commands/device','update',qos : 2);
		same(2,count($broker->sessions['device']['queue']));
		$unhandled = array();
		$again = client(Mqtt::class,$dsn,version : $version,clientId : 'device',cleanSession : false,sessionExpiry : 3600);
		$again->on('unhandled',static function(Message $message) use(& $unhandled) : void {
			$unhandled []= $message->body;
		});
		truthy($again->connect()->hasSession());
		eventually(static function() use(& $unhandled) : bool {
			return count($unhandled) === 2;
		},2);
		same(2,$again->getStats()['orphans']);
		$inbox = $again->subscribe('commands/device',null,1);
		same(array('reboot','update'),bodies($inbox->fetch(2,2)));
		same(0,$again->getStats()['orphans']);
		eventually(static fn() : bool => empty($broker->sessions['device']['inflight']),2);
		$again->close();
		same(array(),$status->fetch(1,0.1));
		truthy(array_key_exists('device',$broker->sessions));
		$fresh = client(Mqtt::class,$dsn,version : $version,clientId : 'device');
		same(false,$fresh->connect()->hasSession());
		same(array(),$broker->sessions['device']['subscriptions']);
		$newcomer = client(Mqtt::class,$dsn,version : $version);
		same('offline',$newcomer->subscribe('clients/#')->receive(2)->body);
		$polite = client(Mqtt::class,$dsn,version : $version,clientId : 'polite',will : array('topic'=>'clients/polite/status','body'=>'crashed'));
		$polite->connect();
		$polite->close();
		same(array(),$status->fetch(1,0.15));
	}
});

test('mqtt : reconnects , resubscribes , retransmits and watches the keep alive',function() : void {
	foreach(array(5,4) as $version){
		$broker = broker(MqttBroker::class);
		$dsn = 'mqtt://127.0.0.1:'.$broker->getPort();
		$client = client(Mqtt::class,$dsn,version : $version,clientId : 'steady',cleanSession : false,sessionExpiry : 60,keepAlive : 1);
		$events = array();
		foreach(array('disconnect','reconnect') as $event){
			$client->on($event,static function(? \Throwable $error = null) use(& $events,$event) : void {
				$events []= $event.(is_null($error) ? strval(null) : ' : '.$error->getMessage());
			});
		}
		$inbox = $client->subscribe('updates/#',null,2);
		$broker->silent = true;
		$first = async(static fn() : mixed => $client->publish('updates/one','at least once',qos : 1));
		$second = async(static fn() : mixed => $client->publish('updates/two','exactly once',qos : 2));
		delay(0.05);
		same(2,$client->getStats()['inflight']);
		same(false,$first->isComplete());
		$broker->silent = false;
		$broker->drop();
		$first->await();
		$second->await();
		same(array('at least once','exactly once'),bodies($inbox->fetch(2,2)));
		$stats = $client->getStats();
		same(array(1,2,0),array($stats['reconnects'],$stats['retransmitted'],$stats['inflight']));
		truthy($client->hasSession());
		same(array('disconnect : The connection was closed by the server','reconnect'),$events);
		$fresh = client(Mqtt::class,$dsn,version : $version,clientId : 'fresh');
		$feed = $fresh->subscribe('feed/+',null,1);
		$broker->online['fresh']['connection']->close();
		eventually(static fn() : bool => $fresh->getStats()['reconnects'] === 1 and isset($broker->sessions['fresh']['subscriptions']['feed/+']),3);
		same(false,$fresh->hasSession());
		$client->publish('feed/news','still subscribed',qos : 1);
		same('still subscribed',$feed->receive(2)->body);
		if($version === 5){
			$broker->log = array();
			delay(0.8);
			truthy(in_array(Packet::PINGREQ,$broker->log,true));
			truthy($client->isConnected());
			$broker->silent = true;
			eventually(static function() use(& $events) : bool {
				return count($events) >= 3;
			},4);
			truthy(str_contains($events[2],'keep alive'),$events[2]);
			$broker->silent = false;
			eventually(static fn() : bool => $client->isConnected(),3);
			$client->publish('updates/three','back again',qos : 1);
			same('back again',$inbox->receive(2)->body);
		}
		$broker->users = array('bob'=>'builder');
		$error = throws(MessagingError::class,static fn() : Client => client(Mqtt::class,$dsn,version : $version,user : 'bob',password : 'wrong')->connect(),'refused the connection');
		same($version === 5 ? 0x86 : 4,$error->getCode());
		same(false,$error->retryable);
		truthy(client(Mqtt::class,'mqtt://bob:builder@127.0.0.1:'.$broker->getPort(),version : $version)->connect()->isConnected());
		$gone = client(Mqtt::class,$dsn,version : $version,user : 'bob',password : 'builder',maxReconnects : 2);
		$watch = $gone->subscribe('anything');
		$pending = async(static fn() : ? Message => $watch->receive(5));
		$port = $broker->getPort();
		$broker->close();
		eventually(static fn() : bool => $gone->isClosed(),5);
		throws(MessagingError::class,static fn() : ? Message => $pending->await(),'could not be restored');
	}
});

test('mqtt : limits messages in flight , acknowledges by hand and drops for slow subscribers',function() : void {
	$broker = broker(MqttBroker::class);
	$broker->properties = array('receiveMaximum'=>2,'maximumPacketSize'=>4096,'maximumQos'=>1,'retainAvailable'=>0);
	$dsn = 'mqtt://127.0.0.1:'.$broker->getPort();
	$receiver = client(Mqtt::class,$dsn,clientId : 'receiver');
	$inbox = $receiver->subscribe('jobs/#',null,1);
	foreach(array(5,4) as $version){
		$client = client(Mqtt::class,$dsn,version : $version,maxInflight : 3,clientId : 'sender-'.$version);
		$client->connect();
		$limit = $version === 5 ? 2 : 3;
		$broker->silent = true;
		$broker->log = array();
		$futures = array();
		for($i = 0;$i < 20;$i++){
			$futures []= async(static fn() : mixed => $client->publish('jobs/'.$version,strval($i),qos : 1));
		}
		delay(0.05);
		same($limit,$client->getStats()['inflight']);
		same($limit,count(array_keys($broker->log,Packet::PUBLISH,true)));
		$broker->silent = false;
		$broker->online['sender-'.$version]['connection']->close();
		foreach($futures as $future){
			$future->await();
		}
		$received = bodies($inbox->fetch(20,3));
		sort($received,SORT_NUMERIC);
		same(array_map(strval(...),range(0,19)),$received);
		$broker->silent = true;
		$error = throws(TimeoutError::class,static fn() : mixed => $client->publish('jobs/slow','x',qos : 1,timeout : 0.1),'did not acknowledge');
		same(0,$client->getStats()['inflight']);
		$broker->silent = false;
		if($version === 5){
			throws(MessagingError::class,static fn() : mixed => $client->publish('jobs/big',str_repeat('x',5000)),'maximum packet size of 4096');
			throws(MessagingError::class,static fn() : mixed => $client->publish('jobs/twice','x',qos : 2),'only supports the quality of service 1');
			throws(MessagingError::class,static fn() : mixed => $client->publish('jobs/kept','x',retain : true),'retained');
		}
	}
	$inbox->fetch(10,0.1);
	$manual = client(Mqtt::class,$dsn,clientId : 'careful');
	$tasks = $manual->subscribe('tasks/+',null,1,manualAck : true);
	$receiver->publish('tasks/a','first',qos : 1);
	$message = $tasks->receive(2);
	truthy($message->needsAck());
	delay(0.05);
	same(1,count($broker->sessions['careful']['inflight']));
	$message->ack();
	eventually(static fn() : bool => count($broker->sessions['careful']['inflight']) === 0,2);
	same(true,$message->isSettled());
	$lossy = $manual->subscribe('burst',capacity : 2,drop : true);
	for($i = 0;$i < 5;$i++){
		$receiver->publish('burst',strval($i));
	}
	eventually(static fn() : bool => $lossy->getStats()['received'] === 5,2);
	same(3,$lossy->getStats()['dropped']);
	same(array('0','1'),bodies($lossy->fetch(5,0.1)));
});

test('amqp : declares exchanges and queues , routes messages and settles deliveries',function() : void {
	$broker = broker(AmqpBroker::class);
	$broker->frameMax = 4096;
	$dsn = 'amqp://guest:guest@127.0.0.1:'.$broker->getPort().'/';
	$client = client(Amqp::class,$dsn,name : 'tester');
	same(false,$client->isConnected());
	truthy($client->connect()->isConnected());
	same('Mock',$client->getServerProperties()['product']);
	same(true,$client->getServerProperties()['capabilities']['publisher_confirms']);
	same(4096,$client->getFrameMax());
	same('tester',current($broker->clients)['properties']['connection_name']);
	same('/',current($broker->clients)['vhost']);
	truthy(in_array('login PLAIN guest',$broker->log,true));
	$channel = $client->channel();
	truthy($channel->isOpen());
	$channel->exchangeDeclare('events','topic',durable : true);
	$channel->exchangeDeclare('alerts','fanout');
	$channel->exchangeDeclare('routing','headers');
	$channel->exchangeBind('alerts','events','*.critical');
	same(array('queue'=>'all-events','messages'=>0,'consumers'=>0),$channel->queueDeclare('all-events',durable : true));
	$generated = $channel->queueDeclare(exclusive : true)['queue'];
	truthy(str_starts_with($generated,'amq.gen-'));
	$channel->queueBind('all-events','events','#');
	$channel->queueBind($generated,'alerts');
	$channel->queueDeclare('eu-orders');
	$channel->queueBind('eu-orders','events','orders.eu.*');
	$channel->queueDeclare('pdf');
	$channel->queueBind('pdf','routing',arguments : array('x-match'=>'all','format'=>'pdf','type'=>'report'));
	$headers = array('trace'=>'abc','retries'=>3,'ratio'=>0.5,'big'=>1 << 40,'nothing'=>null,'nested'=>array('flag'=>true,'list'=>array(1,'two',3.5)));
	$channel->publish('events','orders.eu.created','{"id":1}',$headers,array('contentType'=>'application/json','correlationId'=>'c-1','priority'=>5,'timestamp'=>1700000000,'messageId'=>'m-1','type'=>'order','appId'=>'tests'),persistent : true);
	$channel->publish('events','disk.critical','full');
	$channel->publish('events','orders.us.created','ignored by eu');
	$channel->publish('routing',strval(null),'report body',array('format'=>'pdf','type'=>'report'));
	$channel->publish('routing',strval(null),'wrong',array('format'=>'pdf','type'=>'invoice'));
	$channel->publish(strval(null),'eu-orders','direct to queue');
	same(3,$channel->queueDeclare('all-events',passive : true)['messages']);
	$orders = $channel->consume('eu-orders');
	same(1,$channel->getConsumerCount());
	$first = $orders->receive(2);
	same('{"id":1}',$first->body);
	same(array('id'=>1),$first->json());
	same('orders.eu.created',$first->topic);
	same('events',$first->attribute('exchange'));
	same($headers,$first->headers);
	same('abc',$first->header('Trace'));
	same(array('contentType'=>'application/json','deliveryMode'=>2,'priority'=>5,'correlationId'=>'c-1','messageId'=>'m-1','timestamp'=>1700000000,'type'=>'order','appId'=>'tests'),$first->attribute('properties'));
	same(false,$first->redelivered);
	truthy($first->needsAck());
	$first->ack();
	same(false,$first->needsAck());
	$second = $orders->receive(2);
	same('direct to queue',$second->body);
	same(strval(null),$second->attribute('exchange'));
	$second->nack();
	$again = $orders->receive(2);
	same('direct to queue',$again->body);
	truthy($again->redelivered);
	$again->reject();
	same(array('queue'=>'eu-orders','messages'=>0,'consumers'=>1),$channel->queueDeclare('eu-orders',passive : true));
	same(0,$broker->unacked());
	$alert = $channel->get($generated);
	same('full',$alert->body);
	same('disk.critical',$alert->topic);
	same(0,$alert->attribute('remaining'));
	$alert->ack();
	same(null,$channel->get($generated));
	same('report body',$channel->get('pdf',true)->body);
	same(null,$channel->get('pdf'));
	$blob = random_bytes(200000);
	$channel->publish(strval(null),'eu-orders',$blob);
	$large = $orders->receive(5);
	same($blob,$large->body);
	$large->ack();
	$auto = $channel->consume('all-events',noAck : true);
	$everything = $auto->fetch(3,2);
	same(array('{"id":1}','full','ignored by eu'),bodies($everything));
	same(false,$everything[0]->needsAck());
	$handled = array();
	$client->subscribe('work',static function(Message $message) use(& $handled) : void {
		$handled []= $message->body;
		$message->ack();
	});
	$client->publish('work','job 1');
	$client->publish('work','job 2',array('attempt'=>1));
	eventually(static function() use(& $handled) : bool {
		return count($handled) === 2;
	},2);
	same(array('job 1','job 2'),$handled);
	$channel->queueUnbind('eu-orders','events','orders.eu.*');
	$channel->publish('events','orders.eu.updated','unbound');
	same(array('unbound'),bodies($auto->fetch(5,0.1)));
	same(0,$channel->queueDeclare('eu-orders',passive : true)['messages']);
	$channel->queueDeclare('temporary');
	$channel->publish(strval(null),'temporary','purged 1');
	$channel->publish(strval(null),'temporary','purged 2');
	same(2,$channel->queuePurge('temporary'));
	$doomed = $client->channel()->consume('temporary');
	same(0,$channel->queueDelete('temporary'));
	throws(MessagingError::class,static fn() : ? Message => $doomed->receive(2),'cancelled the consumer');
	$channel->exchangeDelete('routing');
	$error = throws(MessagingError::class,static fn() : mixed => $channel->exchangeDeclare('routing','headers',passive : true),'NOT_FOUND');
	same(404,$error->getCode());
	truthy($channel->isClosed());
	same(404,$channel->getFailure()->getCode());
	throws(MessagingError::class,static fn() : ? Message => $orders->receive(1),'NOT_FOUND');
	throws(ClosedError::class,static fn() : mixed => $channel->publish(strval(null),'eu-orders','x'),'NOT_FOUND');
	$other = $client->channel();
	same(0,$other->queueDeclare('eu-orders',passive : true)['consumers']);
	same(406,throws(MessagingError::class,static fn() : mixed => $other->exchangeDeclare('events','direct'),'PRECONDITION_FAILED')->getCode());
	truthy($client->isConnected());
	$stats = $client->getStats();
	truthy($stats['channels'] >= 4 and $stats['received'] >= 8);
	$client->close();
	truthy($client->isClosed());
	throws(ClosedError::class,static fn() : mixed => $client->publish('work','late'));
	eventually(static fn() : bool => $broker->getConnectionCount() === 0,2);
	same(false,array_key_exists($generated,$broker->queues));
	$tiny = broker(AmqpBroker::class);
	$tiny->channelMax = 2;
	$tiny->mechanisms = 'AMQPLAIN';
	$limited = client(Amqp::class,'amqp://guest:guest@127.0.0.1:'.$tiny->getPort());
	$limited->channel();
	$limited->channel();
	throws(MessagingError::class,static fn() : mixed => $limited->channel(),'No channel is free');
	truthy(in_array('login AMQPLAIN guest',$tiny->log,true));
});

test('amqp : confirms publishes , returns unroutable messages and runs transactions',function() : void {
	$broker = broker(AmqpBroker::class);
	$dsn = 'amqp://guest:guest@127.0.0.1:'.$broker->getPort();
	$client = client(Amqp::class,$dsn,confirms : true);
	$client->queueDeclare('confirmed');
	$client->publish('confirmed','one');
	same(1,$broker->count('confirmed'));
	truthy($client->main()->isConfirming());
	$error = throws(MessagingError::class,static fn() : mixed => $client->publish('nowhere','lost',mandatory : true),'returned by the server : NO_ROUTE');
	same(312,$error->getCode());
	$client->publish('nowhere','dropped without a trace');
	throws(MessagingError::class,static fn() : mixed => $client->publish('refuse.this','x'),'did not accept');
	$stop = ticker($ticks,0.001);
	$futures = array();
	for($i = 0;$i < 500;$i++){
		$futures []= async(static fn() : mixed => $client->publish('confirmed',strval($i)));
	}
	foreach($futures as $future){
		$future->await();
	}
	$stop();
	same(501,$broker->count('confirmed'));
	same(array_map(strval(...),range(0,499)),array_slice(array_column($broker->queues['confirmed']['messages'],'body'),1));
	$plain = $client->channel();
	$returned = array();
	$plain->onReturn(static function(Message $message) use(& $returned) : void {
		$returned []= array($message->topic,$message->body,$message->attribute('code'),$message->attribute('reason'),$message->header('kind'));
	});
	$plain->publish(strval(null),'nowhere','bounced',array('kind'=>'test'),mandatory : true);
	eventually(static function() use(& $returned) : bool {
		return count($returned) === 1;
	},2);
	same(array('nowhere','bounced',312,'NO_ROUTE','test'),$returned[0]);
	$plain->publish('missing-exchange','key','x');
	eventually(static fn() : bool => $plain->isClosed(),2);
	truthy(str_contains($plain->getFailure()->getMessage(),'NOT_FOUND'));
	$transaction = $client->channel();
	$transaction->txSelect();
	$transaction->publish(strval(null),'confirmed','rolled back 1');
	$transaction->publish(strval(null),'confirmed','rolled back 2');
	$transaction->txRollback();
	same(501,$broker->count('confirmed'));
	$transaction->publish(strval(null),'confirmed','committed');
	$picked = $transaction->get('confirmed');
	same('one',$picked->body);
	$picked->ack();
	same(500,$transaction->queueDeclare('confirmed',passive : true)['messages']);
	same(1,$broker->unacked());
	$transaction->txCommit();
	same(501,$broker->count('confirmed'));
	same(0,$broker->unacked());
	same('committed',end($broker->queues['confirmed']['messages'])['body']);
	throws(MessagingError::class,static fn() : mixed => $client->channel()->txCommit(),'not transactional');
});

test('amqp : limits deliveries with prefetch and dead-letters rejected , expired and overflowing messages',function() : void {
	$broker = broker(AmqpBroker::class);
	$client = client(Amqp::class,'amqp://127.0.0.1:'.$broker->getPort());
	$client->exchangeDeclare('dead','fanout');
	$client->queueDeclare('graveyard');
	$client->queueBind('graveyard','dead');
	$channel = $client->channel();
	$channel->queueDeclare('work',arguments : array('x-dead-letter-exchange'=>'dead','x-dead-letter-routing-key'=>'work.failed'));
	$channel->qos(2);
	$work = $channel->consume('work');
	for($i = 1;$i <= 6;$i++){
		$channel->publish(strval(null),'work',strval($i));
	}
	same(4,$channel->queueDeclare('work',passive : true)['messages']);
	same(2,$broker->unacked());
	$one = $work->receive(1);
	$two = $work->receive(1);
	same(array('1','2'),array($one->body,$two->body));
	same(array(),$work->fetch(1,0.1));
	$one->ack();
	same('3',$work->receive(1)->body);
	$two->reject();
	same('4',$work->receive(1)->body);
	$buried = $client->get('graveyard');
	same('2',$buried->body);
	same('work.failed',$buried->topic);
	same('dead',$buried->attribute('exchange'));
	$death = $buried->headers['x-death'][0];
	same(array('count'=>1,'reason'=>'rejected','queue'=>'work','exchange'=>strval(null),'routing-keys'=>array('work')),array_diff_key($death,array('time'=>true)));
	truthy(abs($death['time'] - time()) < 5);
	same('rejected',$buried->header('x-first-death-reason'));
	$buried->ack();
	$channel->recover();
	$requeued = $work->fetch(2,1);
	same(array('3','4'),bodies($requeued));
	same(array(true,true),array_map(static fn(Message $message) : bool => $message->redelivered,$requeued));
	$channel->queueDeclare('fleeting',arguments : array('x-message-ttl'=>40,'x-dead-letter-exchange'=>'dead'));
	$channel->queueDeclare('patient',arguments : array('x-dead-letter-exchange'=>'dead'));
	$channel->publish(strval(null),'fleeting','short lived');
	$channel->publish(strval(null),'patient','with its own deadline',properties : array('expiration'=>'40'));
	$channel->publish(strval(null),'patient','stays');
	delay(0.15);
	$expired = array($client->get('graveyard',true),$client->get('graveyard',true));
	same(array('short lived','with its own deadline'),bodies($expired));
	same(array('fleeting','patient'),array_map(static fn(Message $message) : string => $message->topic,$expired));
	same('expired',$expired[0]->header('x-first-death-reason'));
	same(false,array_key_exists('expiration',$expired[1]->attribute('properties')));
	same(null,$client->get('graveyard'));
	same(1,$broker->count('patient'));
	$channel->queueDeclare('bounded',arguments : array('x-max-length'=>2,'x-dead-letter-exchange'=>'dead'));
	foreach(array('a','b','c') as $body){
		$channel->publish(strval(null),'bounded',$body);
	}
	$overflow = $client->get('graveyard',true);
	same(array('a','maxlen'),array($overflow->body,$overflow->header('x-first-death-reason')));
	same(2,$broker->count('bounded'));
	$single = client(Amqp::class,'amqp://127.0.0.1:'.$broker->getPort(),prefetch : 1);
	$order = array();
	$running = 0;
	$peak = 0;
	$single->subscribe('bounded',static function(Message $message) use(& $order,& $running,& $peak) : void {
		$peak = max($peak,++$running);
		delay(0.02);
		$order []= $message->body;
		$running--;
		$message->ack();
	},declare : false);
	eventually(static function() use(& $order) : bool {
		return count($order) === 2;
	},2);
	same(array(array('b','c'),1),array($order,$peak));
});

test('amqp : recovers the topology , channels and consumers after a reconnect',function() : void {
	$broker = broker(AmqpBroker::class);
	$dsn = 'amqp://guest:guest@127.0.0.1:'.$broker->getPort();
	$client = client(Amqp::class,$dsn,heartbeat : 1,confirms : true);
	$events = array();
	$renamed = array();
	foreach(array('disconnect','reconnect','recover','blocked','unblocked') as $event){
		$client->on($event,static function(mixed $detail = null) use(& $events,& $renamed,$event) : void {
			$events []= $event.match(true){ $detail instanceof \Throwable => ' : '.$detail->getMessage() , is_string($detail) => ' : '.$detail , default => strval(null) };
			$renamed = is_array($detail) ? $detail : $renamed;
		});
	}
	$count = static function(string $prefix) use(& $events) : int {
		return count(array_filter($events,static fn(string $event) : bool => str_starts_with($event,$prefix)));
	};
	$client->exchangeDeclare('logs','topic');
	$client->queueDeclare('audit',durable : true);
	$client->queueBind('audit','logs','audit.#');
	$temporary = $client->queueDeclare(exclusive : true)['queue'];
	$client->queueBind($temporary,'logs','#');
	$channel = $client->channel();
	$channel->qos(5);
	$inbox = $channel->consume($temporary,noAck : true);
	$audit = $channel->consume('audit');
	$client->publish('audit.login','before',exchange : 'logs');
	$stale = $audit->receive(2);
	same('before',$inbox->receive(2)->body);
	$broker->drop();
	eventually(static fn() : bool => $count('recover') === 1,3);
	same(array(1,1),array($client->getStats()['reconnects'],$client->getStats()['recoveries']));
	same(array($temporary),array_keys($renamed));
	truthy($renamed[$temporary] !== $temporary and array_key_exists($renamed[$temporary],$broker->queues));
	same(false,array_key_exists($temporary,$broker->queues));
	truthy($channel->isOpen());
	$stale->ack();
	$redelivered = $audit->receive(2);
	same(array('before',true),array($redelivered->body,$redelivered->redelivered));
	$redelivered->ack();
	$take = static function() use($audit) : string {
		$message = $audit->receive(2);
		$message->ack();
		return $message->body;
	};
	$client->publish('audit.logout','after',exchange : 'logs');
	same('after',$inbox->receive(2)->body);
	same('after',$take());
	same(5,current($broker->clients)['channels'][$channel->id]['prefetch']);
	same(0,$channel->queueDeclare('audit',passive : true)['messages'] + $broker->unacked());
	$broker->drop();
	eventually(static fn() : bool => $count('disconnect') === 2,3);
	$client->publish('audit.offline','sent while reconnecting',exchange : 'logs');
	same('sent while reconnecting',$take());
	same('sent while reconnecting',$inbox->receive(2)->body);
	same(2,$client->getStats()['recoveries']);
	$broker->block('low on memory');
	eventually(static fn() : bool => $client->isBlocked(),2);
	$held = async(static fn() : mixed => $client->publish('audit.held','held back',exchange : 'logs'));
	delay(0.05);
	same(false,$held->isComplete());
	$broker->block(null);
	$held->await();
	same('held back',$take());
	truthy(in_array('blocked : low on memory',$events,true) and in_array('unblocked',$events,true));
	$broker->flow(false);
	delay(0.05);
	$paused = async(static fn() : mixed => $client->publish('audit.paused','after the flow resumed',exchange : 'logs'));
	delay(0.05);
	same(false,$paused->isComplete());
	$broker->flow(true);
	$paused->await();
	same('after the flow resumed',$take());
	truthy(in_array('20.21',$broker->log,true));
	$broker->shut(320,'CONNECTION_FORCED - maintenance');
	eventually(static fn() : bool => $count('recover') === 3,3);
	truthy(in_array('disconnect : The server closed the connection : CONNECTION_FORCED - maintenance',$events,true));
	$broker->log = array();
	$broker->silent = true;
	eventually(static fn() : bool => $count('disconnect') === 4,5);
	truthy(str_contains(end($events),'no heartbeat') or str_contains(implode(chr(10),$events),'no heartbeat'));
	truthy(in_array('heartbeat',$broker->log,true));
	$broker->silent = false;
	eventually(static fn() : bool => $count('recover') === 4,3);
	$client->publish('audit.alive','alive again',exchange : 'logs');
	same('alive again',$take());
	$closed = null;
	$client->on('close',static function(? \Throwable $error = null) use(& $closed) : void {
		$closed = $error;
	});
	$broker->shut(530,'NOT_ALLOWED - access revoked');
	eventually(static fn() : bool => $client->isClosed(),3);
	truthy(str_contains($closed->getMessage(),'access revoked'));
	throws(MessagingError::class,static fn() : ? Message => $audit->receive(1),'access revoked');
	throws(ClosedError::class,static fn() : mixed => $client->publish('audit','x'));
	$error = throws(MessagingError::class,static fn() : Client => client(Amqp::class,'amqp://guest:wrong@127.0.0.1:'.$broker->getPort())->connect(),'ACCESS_REFUSED');
	same(array(403,false),array($error->getCode(),$error->retryable));
	same(530,throws(MessagingError::class,static fn() : Client => client(Amqp::class,$dsn.'/missing')->connect(),'vhost missing not found')->getCode());
	truthy(client(Amqp::class,'amqp://127.0.0.1:'.$broker->getPort(),user : 'guest',password : 'guest',vhost : '/')->connect()->isConnected());
	$port = serve(static function(StreamSocket $socket) : void {
		$socket->read();
		$socket->write("AMQP\x00\x00\x09\x01");
	});
	throws(MessagingError::class,static fn() : Client => client(Amqp::class,'amqp://127.0.0.1:'.$port,reconnect : false)->connect());
});

test('kafka : produces to partitions and reads records with keys , headers and offsets',function() : void {
	$broker = broker(KafkaBroker::class);
	$dsn = 'kafka://127.0.0.1:'.$broker->getPort();
	$client = client(Kafka::class,$dsn,clientId : 'tester',retries : 2);
	same(false,$client->isConnected());
	truthy($client->connect()->isConnected());
	$client->createTopic('events',3);
	same(36,throws(MessagingError::class,static fn() : mixed => $client->createTopic('events',3),'TOPIC_ALREADY_EXISTS')->getCode());
	same(array(0,1,2),array_keys($client->partitions('events')));
	$metadata = $client->metadata(array('events'));
	same(array(1=>array('127.0.0.1',$broker->getPort())),$metadata['brokers']);
	same(1,$metadata['controller']);
	same(array('events'),array_keys($metadata['topics']));
	$home = Records::murmur2('user-1') % 3;
	$first = $client->publish('events','created',array('trace'=>'abc','multi'=>array('a','b')),'user-1');
	same(array('topic'=>'events','partition'=>$home,'offset'=>0),$first);
	same(array('topic'=>'events','partition'=>$home,'offset'=>1),$client->publish('events','updated',key : 'user-1'));
	$other = ($home + 1) % 3;
	same(array('topic'=>'events','partition'=>$other,'offset'=>0),$client->publish('events','pinned',partition : $other));
	same(1,$client->publish('events',null,key : 'user-2',partition : $other)['offset']);
	$ends = array($home=>2,$other=>2,3 - $home - $other=>0);
	ksort($ends);
	same($ends,$client->offsets('events','latest'));
	same(array(0,0,0),$client->offsets('events','earliest'));
	$all = $client->subscribe('events',offset : 'earliest',maxWait : 0.05);
	$messages = array();
	foreach($all->fetch(4,3) as $message){
		$messages[$message->attribute('partition').chr(58).$message->attribute('offset')] = $message;
	}
	same(4,count($messages));
	$created = $messages[$home.':0'];
	same(array('events','created','user-1',0),array($created->topic,$created->body,$created->key,$created->id));
	same(array('trace'=>'abc','multi'=>array('a','b')),$created->headers);
	same('abc',$created->header('Trace'));
	truthy(abs($created->attribute('timestamp') / 1000 - time()) < 5);
	same(2,$created->attribute('highWatermark'));
	same(false,$created->attribute('tombstone'));
	same('updated',$messages[$home.':1']->body);
	same(array(null,array()),array($messages[$other.':0']->key,$messages[$other.':0']->headers));
	$tombstone = $messages[$other.':1'];
	same(array(strval(null),'user-2',true),array($tombstone->body,$tombstone->key,$tombstone->attribute('tombstone')));
	same(array('events'=>array(0,1,2)),$client->consumer($all)->getAssignment());
	same(array('events'=>$ends),array_map(static function(array $positions) : array {
		ksort($positions);
		return $positions;
	},$client->consumer($all)->getPositions()));
	$all->cancel();
	same(null,$client->consumer($all));
	$tail = $client->subscribe('events',partitions : array($home),offset : 1,maxWait : 0.05);
	same('updated',$tail->receive(2)->body);
	$client->publish('events','appended later',partition : $home);
	same('appended later',$tail->receive(2)->body);
	$tail->cancel();
	$latest = $client->subscribe('events',maxWait : 0.05);
	eventually(static fn() : bool => count($client->consumer($latest)->getPositions()['events'] ?? array()) === 3,2);
	$client->publish('events','fresh',partition : 2);
	same(array('fresh'),bodies($latest->fetch(2,0.3)));
	$latest->cancel();
	$batcher = client(Kafka::class,$dsn,linger : 0.02,compression : 'gzip');
	$batcher->connect()->partitions('events');
	$before = $broker->requests(Node::PRODUCE);
	$start = $broker->end('events',1);
	$futures = array();
	for($i = 0;$i < 100;$i++){
		$futures []= async(static fn() : array => $batcher->publish('events','batched '.$i,array('n'=>strval($i)),partition : 1));
	}
	same(range($start,$start + 99),array_map(static fn(object $future) : int => $future->await()['offset'],$futures));
	same(1,$broker->requests(Node::PRODUCE) - $before);
	same(array(1,100),array($batcher->getStats()['batches'],$batcher->getStats()['published']));
	same(1,unpack('n',end($broker->topics['events'][1]['batches'])['data'],21)[1] & 7);
	$broker->produce('events',1,array(array('key'=>'k','value'=>'from another producer','headers'=>array('origin'=>'elsewhere')),array('value'=>'and its neighbour')),'gzip');
	$reader = $client->subscribe('events',partitions : array(1),offset : $start,maxWait : 0.05);
	$batch = $reader->fetch(102,3);
	same(array_merge(array_map(static fn(int $i) : string => 'batched '.$i,range(0,99)),array('from another producer','and its neighbour')),bodies($batch));
	same(array('42','elsewhere'),array($batch[42]->header('n'),$batch[100]->header('origin')));
	same(range($start,$start + 101),array_map(static fn(Message $message) : int => $message->id,$batch));
	same(array('events'=>array(1=>0)),$client->consumer($reader)->getLag());
	$reader->cancel();
	$splitter = client(Kafka::class,$dsn,batchSize : 300);
	$splitter->connect()->partitions('events');
	$before = $broker->requests(Node::PRODUCE);
	$futures = array();
	for($i = 0;$i < 6;$i++){
		$futures []= async(static fn() : array => $splitter->publish('events',str_repeat('x',100),partition : 0));
	}
	array_map(static fn(object $future) : array => $future->await(),$futures);
	same(6,$broker->requests(Node::PRODUCE) - $before);
	$custom = client(Kafka::class,$dsn,partitioner : static fn(string $topic,? string $key,int $count,? string $body) : int => strlen(strval($body)) % $count);
	same(2,$custom->publish('events','12345')['partition']);
	same(0,$custom->publish('events','123456')['partition']);
	throws(MessagingError::class,static fn() : mixed => $client->publish('events','x',partition : 9),'has no partition 9');
	same(1,$client->publish('created-on-demand','x')['partition'] + 1);
	$broker->autoCreate = false;
	$error = throws(MessagingError::class,static fn() : mixed => $client->publish('missing','x'),'UNKNOWN_TOPIC_OR_PARTITION');
	same(array(3,true),array($error->getCode(),$error->retryable));
	$broker->maxMessageBytes = 2000;
	$error = throws(MessagingError::class,static fn() : mixed => $client->publish('events',str_repeat('x',5000),partition : 0),'MESSAGE_TOO_LARGE');
	same(array(10,false),array($error->getCode(),$error->retryable));
	$fire = client(Kafka::class,$dsn,acks : 0);
	$end = $broker->end('events',0);
	same(null,$fire->publish('events','fire and forget',partition : 0)['offset']);
	eventually(static fn() : bool => $broker->end('events',0) === $end + 1,2);
	$client->deleteTopic('created-on-demand');
	same(false,array_key_exists('created-on-demand',$broker->topics));
	throws(MessagingError::class,static fn() : mixed => $client->deleteTopic('created-on-demand'),'UNKNOWN_TOPIC_OR_PARTITION');
	throws(MessagingError::class,static fn() : Kafka => new Kafka($dsn,compression : 'snappy'),'not supported');
	$stats = $client->getStats();
	truthy($stats['connected'] and $stats['published'] >= 6 and $stats['received'] >= 100 and $stats['brokers'] === 1);
	$open = $client->subscribe('events',maxWait : 0.05);
	$client->close();
	truthy($client->isClosed());
	same(false,$open->isActive());
	throws(ClosedError::class,static fn() : mixed => $client->publish('events','late'));
	throws(ClosedError::class,static fn() : Subscription => $client->subscribe('events'));
});

test('kafka : consumer groups share partitions , rebalance and resume from committed offsets',function() : void {
	$broker = broker(KafkaBroker::class);
	$broker->rebalanceWindow = 0.5;
	$dsn = 'kafka://127.0.0.1:'.$broker->getPort();
	$client = client(Kafka::class,$dsn,clientId : 'first');
	$second = client(Kafka::class,$dsn,clientId : 'second');
	$client->createTopic('jobs',4);
	for($i = 0;$i < 40;$i++){
		$client->publish('jobs','job-'.$i,partition : $i % 4);
	}
	$rebalances = array();
	$client->on('rebalance',static function(array $assignment) use(& $rebalances) : void {
		$rebalances []= $assignment['jobs'] ?? array();
	});
	$options = array('group'=>'workers','offset'=>'earliest','heartbeatInterval'=>0.05,'maxWait'=>0.05,'commitInterval'=>0.05);
	$committed = static fn(string $group) : int => array_sum(array_map(static fn(int $partition) : int => max(0,$broker->committed($group,'jobs',$partition)),range(0,3)));
	$one = $client->subscribe('jobs',null,...$options);
	$batch = $one->fetch(10,3);
	same(10,count($batch));
	same(array(array(0,1,2,3)),$rebalances);
	same(array('jobs'=>array(0,1,2,3)),$client->consumer($one)->getAssignment());
	same(1,count($broker->members('workers')));
	array_map(static fn(Message $message) : mixed => $message->ack(),$batch);
	$client->commit($one);
	same(10,$committed('workers'));
	$seen = bodies($batch);
	$two = $second->subscribe('jobs',null,...$options);
	eventually(static fn() : bool => count($second->consumer($two)->getAssignment()['jobs'] ?? array()) === 2 and count($client->consumer($one)->getAssignment()['jobs'] ?? array()) === 2,5);
	$shares = array($client->consumer($one)->getAssignment()['jobs'],$second->consumer($two)->getAssignment()['jobs']);
	sort($shares);
	same(array(array(0,1),array(2,3)),$shares);
	same(2,count($broker->members('workers')));
	for($round = 0;$round < 20 and count($seen) < 40;$round++){
		foreach(array($one,$two) as $subscription){
			foreach($subscription->fetch(40,0.1) as $message){
				$seen []= $message->body;
				$message->ack();
			}
		}
	}
	natsort($seen);
	same(array_map(static fn(int $i) : string => 'job-'.$i,range(0,39)),array_values($seen));
	eventually(static fn() : bool => $committed('workers') === 40,3);
	same(array('jobs'=>array_fill_keys($shares[0],0)),array_map(static fn(array $lag) : array => array_intersect_key($lag,array_flip($shares[0])),$client->consumer($one)->getLag() + $second->consumer($two)->getLag()));
	$two->cancel();
	eventually(static fn() : bool => ($client->consumer($one)->getAssignment()['jobs'] ?? array()) === array(0,1,2,3),5);
	same(1,count($broker->members('workers')));
	for($i = 40;$i < 44;$i++){
		$client->publish('jobs','job-'.$i,partition : $i % 4);
	}
	$extra = $one->fetch(8,1);
	$bodies = bodies($extra);
	sort($bodies);
	same(array('job-40','job-41','job-42','job-43'),$bodies);
	array_map(static fn(Message $message) : mixed => $message->ack(),$extra);
	$client->commit($one);
	$stats = $client->consumer($one)->getStats();
	same(array('workers',true),array($stats['group'],$stats['generation'] >= 3 and $stats['rebalances'] >= 3));
	$broker->evict('workers');
	eventually(static fn() : bool => $client->consumer($one)->getStats()['rebalances'] > $stats['rebalances'] and count($broker->members('workers')) === 1,5);
	truthy($client->consumer($one)->getStats()['member'] !== $stats['member']);
	$client->publish('jobs','job-44',partition : 0);
	$last = $one->fetch(2,1);
	same(array('job-44'),bodies($last));
	$last[0]->ack();
	$one->cancel();
	same(45,$committed('workers'));
	same(array(),$broker->members('workers'));
	$resumed = $second->subscribe('jobs',null,...$options);
	eventually(static fn() : bool => count($second->consumer($resumed)->getPositions()['jobs'] ?? array()) === 4,3);
	$client->publish('jobs','job-45',partition : 3);
	same(array('job-45'),bodies($resumed->fetch(2,0.5)));
	$handled = array();
	$client->subscribe('jobs',static function(Message $message) use(& $handled) : void {
		$handled []= $message->body;
	},...array('group'=>'auditors') + $options);
	eventually(static function() use(& $handled) : bool {
		return count($handled) === 46;
	},5);
	eventually(static fn() : bool => $committed('auditors') === 46,3);
	same(46,count(array_unique($handled)));
	$third = client(Kafka::class,$dsn,clientId : 'third');
	$left = $client->subscribe('jobs',null,...array('group'=>'robin','assignor'=>'roundrobin') + $options);
	$right = $third->subscribe('jobs',null,...array('group'=>'robin','assignor'=>'roundrobin') + $options);
	eventually(static fn() : bool => count($client->consumer($left)->getAssignment()['jobs'] ?? array()) === 2 and count($third->consumer($right)->getAssignment()['jobs'] ?? array()) === 2,5);
	$shares = array($client->consumer($left)->getAssignment()['jobs'],$third->consumer($right)->getAssignment()['jobs']);
	sort($shares);
	same(array(array(0,2),array(1,3)),$shares);
	same('roundrobin',$broker->groups['robin']->protocol);
	throws(MessagingError::class,static fn() : Subscription => $client->subscribe('jobs',group : 'bad',assignor : 'sticky'),'range or roundrobin');
});

test('kafka : retries failed requests , survives broker faults and authenticates',function() : void {
	$files = certificates();
	$broker = broker(KafkaBroker::class);
	$dsn = 'kafka://127.0.0.1:'.$broker->getPort();
	$client = client(Kafka::class,$dsn,retries : 5);
	$errors = array();
	$client->on('error',static function(\Throwable $error) use(& $errors) : void {
		$errors []= $error->getCode();
	});
	$client->createTopic('faulty');
	$broker->fail(Node::PRODUCE,6,2);
	same(0,$client->publish('faulty','survives leader changes')['offset']);
	same(2,$client->getStats()['retries']);
	same(3,$broker->requests(Node::PRODUCE));
	$broker->fail(Node::PRODUCE,-1);
	same(1,$client->publish('faulty','survives a dropped connection')['offset']);
	$broker->fail(Node::PRODUCE,29);
	$error = throws(MessagingError::class,static fn() : mixed => $client->publish('faulty','denied'),'TOPIC_AUTHORIZATION_FAILED');
	same(array(29,false),array($error->getCode(),$error->retryable));
	$broker->fail(Node::PRODUCE,7,10);
	$error = throws(MessagingError::class,static fn() : mixed => $client->publish('faulty','never accepted'),'REQUEST_TIMED_OUT');
	same(array(7,true),array($error->getCode(),$error->retryable));
	$broker->faults = array();
	same(2,$broker->end('faulty'));
	$broker->fail(Node::METADATA,5,2);
	same(0,$client->publish('brand-new','waits for the leader')['offset']);
	$reader = $client->subscribe('faulty',offset : 'earliest',maxWait : 0.05);
	same(array('survives leader changes','survives a dropped connection'),bodies($reader->fetch(2,3)));
	$broker->fail(Node::FETCH,6,2);
	$client->publish('faulty','after fetch errors');
	same('after fetch errors',$reader->receive(3)->body);
	$broker->drop();
	$client->publish('faulty','after a restart');
	same('after a restart',$reader->receive(3)->body);
	$reader->cancel();
	$far = $client->subscribe('faulty',offset : 999,maxWait : 0.05);
	eventually(static fn() : bool => ($client->consumer($far)->getPositions()['faulty'][0] ?? null) === 4,3);
	$client->publish('faulty','after the reset');
	same(array('after the reset'),bodies($far->fetch(2,0.5)));
	$far->cancel();
	$broker->fail(Node::FIND_COORDINATOR,15,2);
	$broker->fail(Node::JOIN_GROUP,14);
	$group = $client->subscribe('faulty',null,'resilient','earliest',heartbeatInterval : 0.05,maxWait : 0.05,commitInterval : 0.05);
	$messages = $group->fetch(5,5);
	same(5,count($messages));
	truthy(in_array(14,$errors,true));
	array_map(static fn(Message $message) : mixed => $message->ack(),$messages);
	$broker->fail(Node::OFFSET_COMMIT,27);
	eventually(static function() use(& $errors) : bool {
		return in_array(27,$errors,true);
	},5);
	eventually(static fn() : bool => $broker->committed('resilient','faulty') === 5 and $client->consumer($group)->getStats()['rebalances'] === 2,5);
	$broker->fail(Node::HEARTBEAT,16);
	eventually(static fn() : bool => $client->consumer($group)->getStats()['rebalances'] === 3,5);
	$client->publish('faulty','after the group recovered');
	same(array('after the group recovered'),bodies($group->fetch(3,1)));
	$group->cancel();
	$secure = broker(KafkaBroker::class);
	$secure->users = array('admin'=>'secret');
	$address = '127.0.0.1:'.$secure->getPort();
	$trusted = client(Kafka::class,'kafka://admin:secret@'.$address);
	same(0,$trusted->publish('private','for members only')['offset']);
	$error = throws(MessagingError::class,static fn() : Client => client(Kafka::class,'kafka://admin:wrong@'.$address)->connect(),'refused the credentials');
	same(array(58,false),array($error->getCode(),$error->retryable));
	throws(MessagingError::class,static fn() : Client => client(Kafka::class,'kafka://'.$address,retries : 1)->connect());
	same(33,throws(MessagingError::class,static fn() : Client => client(Kafka::class,'kafka://'.$address,user : 'admin',password : 'secret',mechanism : 'SCRAM-SHA-256')->connect(),'does not offer the mechanism SCRAM-SHA-256 , it offers PLAIN')->getCode());
	truthy(client(Kafka::class,'kafka://'.$address,user : 'admin',password : 'secret')->connect()->isConnected());
	$old = broker(KafkaBroker::class);
	$old->versions[Node::FETCH] = array(0,3);
	same(35,throws(MessagingError::class,static fn() : Client => client(Kafka::class,'kafka://127.0.0.1:'.$old->getPort())->connect(),'it supports 0 to 3')->getCode());
	$encrypted = broker(KafkaBroker::class,new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key']));
	$private = client(Kafka::class,'kafkas://localhost:'.$encrypted->getPort(),tls : new TlsContext(caFile : $files['ca']));
	same(0,$private->publish('over-tls','encrypted')['offset']);
	same('encrypted',$private->subscribe('over-tls',offset : 'earliest',maxWait : 0.05)->receive(3)->body);
	throws(MessagingError::class,static fn() : Client => client(Kafka::class,'kafkas://localhost:'.$encrypted->getPort(),tls : new TlsContext(caFile : $files['rogue']))->connect());
	throws(MessagingError::class,static fn() : Client => client(Kafka::class,'kafka://127.0.0.1:1',connectTimeout : 1)->connect(),'Could not connect');
});

test('kafka : bounds pending records and slow consumers without blocking the loop',function() : void {
	$broker = broker(KafkaBroker::class);
	$broker->partitions = 2;
	$client = client(Kafka::class,'kafka://127.0.0.1:'.$broker->getPort(),maxPending : 100,linger : 0.001);
	$client->connect()->partitions('stream');
	$stop = ticker($ticks,0.001);
	$peak = 0;
	$futures = array();
	for($i = 0;$i < 5000;$i++){
		$futures []= async(static function() use($client,$i,& $peak) : int {
			$offset = $client->publish('stream','record '.$i,partition : $i % 2)['offset'];
			$peak = max($peak,$client->getStats()['pending']);
			return $offset;
		});
	}
	$offsets = array_map(static fn(object $future) : int => $future->await(),$futures);
	$stop();
	same(array(2500,2500),array($broker->end('stream',0),$broker->end('stream',1)));
	same(range(0,2499),array_values(array_filter($offsets,static fn(int $index) : bool => $index % 2 === 0,ARRAY_FILTER_USE_KEY)));
	truthy($peak <= 100,'pending '.$peak);
	truthy($ticks >= 3,'ticks '.$ticks);
	truthy($client->getStats()['batches'] < 2500);
	$slow = $client->subscribe('stream',partitions : array(0),offset : 'earliest',capacity : 10,maxWait : 0.05,maxBytes : 4096);
	delay(0.2);
	same(10,count($slow));
	$received = array();
	foreach($slow as $message){
		$received []= $message->body;
		if(count($received) === 2500){
			break;
		}
	}
	same(array_map(static fn(int $i) : string => 'record '.($i * 2),range(0,2499)),$received);
	$client->flush();
	same(0,$client->getStats()['pending']);
});

test('messaging : the four clients share one interface and parse server addresses',function() : void {
	$brokers = array('nats'=>broker(NatsBroker::class),'mqtt'=>broker(MqttBroker::class),'amqp'=>broker(AmqpBroker::class),'kafka'=>broker(KafkaBroker::class));
	foreach($brokers as $scheme => $broker){
		$topic = $scheme === 'mqtt' ? 'shared/topic' : 'shared-topic';
		$client = make($scheme.'://127.0.0.1:'.$broker->getPort());
		Suite::$servers []= $client;
		truthy($client instanceof Client);
		same(false,$client->isConnected());
		$closed = false;
		same($client,$client->on('close',static function() use(& $closed) : void {
			$closed = true;
		}));
		same($client,$client->connect());
		truthy($client->isConnected());
		$received = array();
		$subscription = $client->subscribe($topic,static function(Message $message,Subscription $subscription) use(& $received) : void {
			$received []= array($message->topic,$message->body,$message->header('trace'),$subscription->topic);
			$message->ack();
		});
		if($client instanceof Kafka){
			eventually(static fn() : bool => count($client->consumer($subscription)->getPositions()[$topic] ?? array()) === 1,3);
		}
		$client->publish($topic,'hello',array('trace'=>'abc'));
		eventually(static function() use(& $received) : bool {
			return count($received) === 1;
		},3);
		same(array($topic,'hello','abc',$topic),$received[0]);
		$stats = $client->getStats();
		same(array(true,1),array($stats['connected'],$stats['published']));
		truthy($stats['received'] >= 1);
		truthy($subscription->isActive());
		$subscription->cancel();
		same(false,$subscription->isActive());
		$iterated = $client->subscribe($topic);
		if($client instanceof Kafka){
			eventually(static fn() : bool => count($client->consumer($iterated)->getPositions()[$topic] ?? array()) === 1,3);
		}
		$client->publish($topic,'again');
		foreach($iterated as $message){
			same('again',$message->body);
			$message->ack();
			break;
		}
		$client->close();
		same(array(false,true),array($client->isConnected(),$closed));
		same(false,$iterated->isActive());
		throws(ClosedError::class,static fn() : mixed => $client->publish($topic,'late'));
	}
	$connected = join('nats://127.0.0.1:'.$brokers['nats']->getPort(),name : 'factory');
	Suite::$servers []= $connected;
	truthy($connected instanceof Nats and $connected->isConnected());
	truthy(make('mqtts://example.org') instanceof Mqtt and make('amqps://example.org') instanceof Amqp and make('kafka://one:9092,two:9092') instanceof Kafka);
	throws(MessagingError::class,static fn() : Client => make('http://example.org'),'does not name a messaging client');
	list($endpoints,$options) = Session::parse('nats://user:p%40ss@one.example:4333,two.example,[::1]:4444/path%20x?name=demo&verbose=1',4222,array('nats'),array('tls'));
	same(array('scheme'=>'nats','host'=>'one.example','port'=>4333,'secure'=>false,'user'=>'user','password'=>'p@ss','path'=>'path x'),$endpoints[0]);
	same(array('two.example',4222,'::1',4444),array($endpoints[1]['host'],$endpoints[1]['port'],$endpoints[2]['host'],$endpoints[2]['port']));
	same(array('name'=>'demo','verbose'=>'1'),$options);
	same(true,Session::parse('tls://secure.example',4222,array('nats'),array('tls'))[0][0]['secure']);
	same(array('mqtt','example.org',1883,null),array_values(array_intersect_key(Session::parse('example.org',1883,array('mqtt'),array('mqtts'))[0][0],array_flip(array('scheme','host','port','user')))));
	same('token',Session::parse('nats://token@host',4222,array('nats'),array('tls'))[0][0]['user']);
	throws(MessagingError::class,static fn() : array => Session::parse('http://example.org',1,array('nats'),array('tls')),'scheme http is not supported');
	throws(MessagingError::class,static fn() : Nats => new Nats(array()),'No server was given');
	same(array('one:4222','two:5000'),(new Nats('nats://one,two:5000'))->getServers());
	same(array('127.0.0.1:9000'),(new Amqp(array(array('port'=>9000))))->getServers());
});

test('nats : talks to a real server',function() : void {
	$client = client(Nats::class,endpoint('nats'));
	$prefix = 'asyncio.'.bin2hex(random_bytes(4));
	truthy(isset($client->connect()->getInfo()['server_id']));
	$inbox = $client->subscribe($prefix.'.events.>');
	$client->subscribe($prefix.'.echo',static fn(Message $message) : null => $message->reply(strrev($message->body),array('Handled'=>'yes')),'workers');
	$client->publish($prefix.'.events.plain','hello');
	$client->publish($prefix.'.events.headers','with headers',array('Trace'=>'abc'));
	$messages = $inbox->fetch(2,3);
	same(array('hello','with headers'),bodies($messages));
	same('abc',$messages[1]->header('Trace'));
	$reply = $client->request($prefix.'.echo','hello');
	same(array('olleh','yes'),array($reply->body,$reply->header('Handled')));
	same(503,throws(MessagingError::class,static fn() : Message => $client->request($prefix.'.nobody','x'),'No responders')->getCode());
	$bulk = $client->subscribe($prefix.'.bulk',capacity : 4096);
	for($i = 0;$i < 2000;$i++){
		$client->publish($prefix.'.bulk',strval($i));
	}
	$client->flush();
	same(array_map(strval(...),range(0,1999)),bodies($bulk->fetch(2000,5)));
	$stream = $client->jetstream();
	try {
		$stream->info();
	} catch(MessagingError $error){
		same(503,$error->getCode());
		return;
	}
	$name = 'ASYNCIO'.strtoupper(bin2hex(random_bytes(4)));
	$stream->createStream($name,array($name.'.>'),array('storage'=>'memory'));
	try {
		same(array('stream'=>$name,'sequence'=>1,'duplicate'=>false),$stream->publish($name.'.a','first',array('Kind'=>'test'),'id-1'));
		truthy($stream->publish($name.'.a','first again',id : 'id-1')['duplicate']);
		same(2,$stream->publish($name.'.b','second',expectedSequence : 1)['sequence']);
		throws(MessagingError::class,static fn() : array => $stream->publish($name.'.b','stale',expectedSequence : 1));
		$stream->createConsumer($name,'worker');
		$batch = $stream->fetch($name,'worker',5,1);
		same(array('first','second'),bodies($batch));
		same(array(1,2),array_map(static fn(Message $message) : int => $message->id,$batch));
		$batch[0]->ack();
		$batch[1]->nack();
		$again = $stream->fetch($name,'worker',5,1);
		same(array('second',true),array($again[0]->body,$again[0]->redelivered));
		$again[0]->ack();
		$client->flush();
		eventually(static fn() : bool => $stream->consumerInfo($name,'worker')['num_ack_pending'] === 0,3);
		$stored = $stream->getMessage($name,1);
		same(array('first','test',$name.'.a'),array($stored->body,$stored->header('Kind'),$stored->topic));
		same(null,$stream->getMessage($name,99));
		same(2,$stream->streamInfo($name)['state']['messages']);
	} finally {
		$stream->deleteStream($name);
	}
});

test('mqtt : talks to a real broker',function() : void {
	$dsn = endpoint('mqtt');
	foreach(array(5,4) as $version){
		$prefix = 'asyncio/'.bin2hex(random_bytes(4));
		$client = client(Mqtt::class,$dsn,version : $version);
		$inbox = $client->subscribe($prefix.'/#',null,2);
		foreach(array(0,1,2) as $qos){
			$client->publish($prefix.'/level','q'.$qos,qos : $qos);
		}
		$messages = $inbox->fetch(3,5);
		same(array('q0','q1','q2'),bodies($messages));
		same(array(0,1,2),array_map(static fn(Message $message) : int => $message->attribute('qos'),$messages));
		$client->publish($prefix.'/kept','retained',qos : 1,retain : true);
		same('retained',$inbox->receive(3)->body);
		$other = client(Mqtt::class,$dsn,version : $version);
		$kept = $other->subscribe($prefix.'/kept',null,1)->receive(3);
		same(array('retained',true),array($kept->body,$kept->attribute('retained')));
		$client->publish($prefix.'/kept',strval(null),qos : 1,retain : true);
		same(strval(null),$inbox->receive(3)->body);
		if($version === 5){
			$client->publish($prefix.'/props','with properties',array('unit'=>'celsius'),1,false,array('contentType'=>'text/plain'));
			$message = $inbox->receive(3);
			same(array('with properties',array('unit'=>'celsius'),'text/plain'),array($message->body,$message->headers,$message->attribute('properties')['contentType']));
		}
		$futures = array();
		for($i = 0;$i < 200;$i++){
			$futures []= async(static fn() : mixed => $client->publish($prefix.'/bulk',strval($i),qos : 1 + $i % 2));
		}
		array_map(static fn(object $future) : mixed => $future->await(),$futures);
		$bulk = bodies($inbox->fetch(200,5));
		sort($bulk,SORT_NUMERIC);
		same(array_map(strval(...),range(0,199)),$bulk);
		same(0,$client->getStats()['inflight']);
	}
});

test('amqp : talks to a real broker',function() : void {
	$client = client(Amqp::class,endpoint('amqp'),confirms : true);
	$name = 'asyncio-'.bin2hex(random_bytes(4));
	$channel = $client->channel();
	$channel->exchangeDeclare('amq.topic','topic',durable : true,passive : true);
	same(array('queue'=>$name,'messages'=>0,'consumers'=>0),$channel->queueDeclare($name));
	$channel->queueBind($name,'amq.topic',$name.'.orders.*');
	try {
		$client->publish($name.'.orders.created','{"id":7}',array('trace'=>'abc','attempt'=>2),'amq.topic',properties : array('contentType'=>'application/json','correlationId'=>'c-7'));
		$client->publish($name.'.ignored','routed nowhere',exchange : 'amq.topic');
		same(312,throws(MessagingError::class,static fn() : mixed => $client->publish($name.'.ignored','must be routed',exchange : 'amq.topic',mandatory : true),'returned by the server')->getCode());
		$channel->qos(10);
		$orders = $channel->consume($name);
		$message = $orders->receive(5);
		same(array('{"id":7}',$name.'.orders.created','abc',2),array($message->body,$message->topic,$message->header('trace'),$message->header('attempt')));
		same(array('application/json','c-7'),array($message->attribute('properties')['contentType'],$message->attribute('properties')['correlationId']));
		$message->nack();
		$again = $orders->receive(5);
		same('{"id":7}',$again->body);
		$again->ack();
		$orders->cancel();
		$client->publish($name,'through the default exchange');
		$picked = $channel->get($name);
		same('through the default exchange',$picked->body);
		$picked->ack();
		same(null,$channel->get($name));
		$blob = random_bytes(300000);
		$client->publish($name,$blob);
		$futures = array();
		for($i = 0;$i < 200;$i++){
			$futures []= async(static fn() : mixed => $client->publish($name,strval($i)));
		}
		array_map(static fn(object $future) : mixed => $future->await(),$futures);
		$reader = $channel->consume($name,noAck : true);
		same($blob,$reader->receive(5)->body);
		same(array_map(strval(...),range(0,199)),bodies($reader->fetch(200,5)));
		$reader->cancel();
	} finally {
		$client->channel()->queueDelete($name);
	}
});

test('kafka : talks to a real cluster',function() : void {
	$client = client(Kafka::class,endpoint('kafka'),retries : 8,retryDelay : 0.1);
	$topic = 'asyncio-'.bin2hex(random_bytes(4));
	$group = 'asyncio-'.bin2hex(random_bytes(4));
	$client->createTopic($topic,3);
	try {
		same(array(0,1,2),array_keys($client->partitions($topic,true)));
		$home = Records::murmur2('key-1') % 3;
		same(array('topic'=>$topic,'partition'=>$home,'offset'=>0),$client->publish($topic,'one',array('trace'=>'abc'),'key-1'));
		same(1,$client->publish($topic,'two',key : 'key-1')['offset']);
		$futures = array();
		for($i = 0;$i < 300;$i++){
			$futures []= async(static fn() : array => $client->publish($topic,'bulk '.$i,partition : $i % 3));
		}
		array_map(static fn(object $future) : array => $future->await(),$futures);
		same(302,array_sum($client->offsets($topic,'latest')));
		$options = array('heartbeatInterval'=>0.5,'maxWait'=>0.1,'commitInterval'=>0.2);
		$subscription = $client->subscribe($topic,null,$group,'earliest',...$options);
		$messages = $subscription->fetch(302,20);
		same(302,count($messages));
		$found = array_values(array_filter($messages,static fn(Message $message) : bool => $message->body === 'one'))[0];
		same(array('key-1','abc',$home,0),array($found->key,$found->header('trace'),$found->attribute('partition'),$found->attribute('offset')));
		same(302,count(array_unique(bodies($messages))));
		array_map(static fn(Message $message) : mixed => $message->ack(),$messages);
		$client->commit($subscription);
		$subscription->cancel();
		$resumed = $client->subscribe($topic,null,$group,'earliest',...$options);
		$client->publish($topic,'three',key : 'key-1');
		same(array('three'),bodies($resumed->fetch(2,10)));
		$resumed->cancel();
	} finally {
		$client->deleteTopic($topic);
	}
});

?>
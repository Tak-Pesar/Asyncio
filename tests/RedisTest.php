<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Database\Redis;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\AuthenticationError;

use Tak\Asyncio\Database\Errors\CancelledError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

function scripted(array $replies,int $chunk = 1) : int {
	return serve(static function(StreamSocket $client) use($replies,$chunk) : void {
		$buffer = strval(null);
		$requests = 0;
		$pending = $replies;
		while(empty($pending) === false){
			$data = $client->read();
			if(is_string($data) === false or $data === strval(null)){
				return;
			}
			$buffer .= $data;
			$seen = preg_match_all('/^\*\d+\r\n/m',$buffer);
			while($requests < $seen and empty($pending) === false){
				$requests++;
				foreach(str_split(array_shift($pending),$chunk) as $piece){
					$client->write($piece);
					delay(0.0005);
				}
			}
		}
		delay(0.05);
	});
}

test('redis : parses every RESP2 and RESP3 type from one byte chunks',function() : void {
	$crlf = chr(13).chr(10);
	$port = scripted(array(
		'%2'.$crlf.'$6'.$crlf.'server'.$crlf.'$5'.$crlf.'redis'.$crlf.'$5'.$crlf.'proto'.$crlf.':3'.$crlf,
		'+OK'.$crlf,
		':-42'.$crlf,
		'$-1'.$crlf,
		'$0'.$crlf.$crlf,
		'$7'.$crlf.'a'.$crlf.'b'.$crlf.'c'.$crlf,
		'*3'.$crlf.':1'.$crlf.'*2'.$crlf.'+a'.$crlf.'$-1'.$crlf.'*-1'.$crlf,
		'_'.$crlf,
		'#t'.$crlf,
		',3.25'.$crlf,
		',-inf'.$crlf,
		'(3492890328409238509324850943850943825024385'.$crlf,
		'(123'.$crlf,
		'=10'.$crlf.'txt:hello!'.$crlf,
		'%2'.$crlf.'+first'.$crlf.':1'.$crlf.'+second'.$crlf.'~2'.$crlf.'+x'.$crlf.'+y'.$crlf,
		'|1'.$crlf.'+ttl'.$crlf.':3600'.$crlf.'+value'.$crlf,
		'>2'.$crlf.'+invalidate'.$crlf.'*1'.$crlf.'+key'.$crlf.'-ERR plain failure'.$crlf,
		'!21'.$crlf.'SYNTAX invalid syntax'.$crlf,
		'*2'.$crlf.'-WRONGTYPE nested'.$crlf.':7'.$crlf
	));
	$redis = new Redis('redis://127.0.0.1:'.$port);
	$pushes = array();
	$redis->connect();
	same(3,$redis->getProtocol());
	same(array('server'=>'redis','proto'=>3),$redis->getServer());
	same('OK',$redis->call('A'));
	same(-42,$redis->call('B'));
	same(null,$redis->call('C'));
	same(strval(null),$redis->call('D'));
	same('a'.$crlf.'b'.$crlf.'c',$redis->call('E'));
	same(array(1,array('a',null),null),$redis->call('F'));
	same(null,$redis->call('G'));
	same(true,$redis->call('H'));
	same(3.25,$redis->call('I'));
	same(- INF,$redis->call('J'));
	same('3492890328409238509324850943850943825024385',$redis->call('K'));
	same(123,$redis->call('L'));
	same('hello!',$redis->call('M'));
	same(array('first'=>1,'second'=>array('x','y')),$redis->call('N'));
	same('value',$redis->call('O'));
	$redis->onPush(function(array $data) use(&$pushes) : void {
		$pushes []= $data;
	});
	$error = throws(QueryError::class,fn() : mixed => $redis->call('P'),'plain failure');
	same('ERR',$error->state);
	same(array(array('invalidate',array('key'))),$pushes);
	same('SYNTAX',throws(QueryError::class,fn() : mixed => $redis->call('Q'))->state);
	$nested = $redis->call('R');
	truthy($nested[0] instanceof QueryError and $nested[0]->state === 'WRONGTYPE' and $nested[1] === 7);
	$redis->close();
});

test('redis : falls back to RESP2 when the server has no HELLO',function() : void {
	$crlf = chr(13).chr(10);
	$port = scripted(array('-ERR unknown command `HELLO`'.$crlf,'+OK'.$crlf,'+OK'.$crlf,'*4'.$crlf.'$1'.$crlf.'a'.$crlf.'$1'.$crlf.'1'.$crlf.'$1'.$crlf.'b'.$crlf.'$1'.$crlf.'2'.$crlf),7);
	$redis = new Redis('redis://:pass@127.0.0.1:'.$port.'/3');
	same(array('a'=>'1','b'=>'2'),$redis->hgetall('h'));
	same(2,$redis->getProtocol());
	$redis->close();
});

foreach(array(3,2) as $protocol){
	test('redis : runs commands over RESP'.$protocol,function() use($protocol) : void {
		$redis = new Redis(swap(Suite::dsn('redis'),['options'=>['protocol'=>strval($protocol),'client_name'=>'asyncio-test']]));
		$redis->del('asyncio:s','asyncio:h','asyncio:l','asyncio:z','asyncio:n');
		same($protocol,$redis->getProtocol());
		same('asyncio-test',$redis->client('GETNAME'));
		same('OK',$redis->set('asyncio:s','value'));
		same('value',$redis->get('asyncio:s'));
		same(null,$redis->get('asyncio:missing'));
		$binary = random_bytes(256).chr(13).chr(10).chr(0);
		$redis->set('asyncio:s',$binary,'EX',60);
		same($binary,$redis->get('asyncio:s'));
		truthy($redis->ttl('asyncio:s') > 0);
		same(2,$redis->hset('asyncio:h',['a'=>1,'b'=>'two']));
		same(array('a'=>'1','b'=>'two'),$redis->hgetall('asyncio:h'));
		same(3,$redis->rpush('asyncio:l',['x','y','z']));
		same(array('x','y','z'),$redis->lrange('asyncio:l',0,-1));
		same(2,$redis->zadd('asyncio:z',1.5,'one',2.5,'two'));
		same(array('one','two'),$redis->zrange('asyncio:z',0,-1));
		same(11,$redis->incrby('asyncio:n',11));
		same(1,$redis->exists('asyncio:n'));
		$error = throws(QueryError::class,fn() : mixed => $redis->lpush('asyncio:s','x'));
		same('WRONGTYPE',$error->state);
		throws(QueryError::class,fn() : mixed => $redis->call('NOSUCHCOMMAND'));
		same('PONG',$redis->call('PING'));
		truthy($redis->ping());
		same(5,$redis->del('asyncio:s','asyncio:h','asyncio:l','asyncio:z','asyncio:n'));
		$redis->close();
		truthy($redis->isClosed());
		throws(ConnectionError::class,fn() : mixed => $redis->get('asyncio:s'),'closed');
	});

	test('redis : pipelines concurrent commands in order over RESP'.$protocol,function() use($protocol) : void {
		$redis = new Redis(swap(Suite::dsn('redis'),['options'=>['protocol'=>strval($protocol)]]));
		$redis->del('asyncio:counter','asyncio:list');
		$futures = array();
		for($i = 0;$i < 2000;$i++){
			$futures []= async(fn() : mixed => $redis->rpush('asyncio:list',$i));
		}
		same(range(1,2000),await($futures));
		same(array_map(strval(...),range(0,1999)),$redis->lrange('asyncio:list',0,-1));
		$replies = $redis->pipeline(array(['SET','asyncio:counter',5],['INCR','asyncio:counter'],['LPUSH','asyncio:counter','x'],['GET','asyncio:counter']));
		same('OK',$replies[0]);
		same(6,$replies[1]);
		truthy($replies[2] instanceof QueryError);
		same('6',$replies[3]);
		same(array('OK',7,'7'),$redis->multi(array(['SET','asyncio:counter',6],['INCR','asyncio:counter'],['GET','asyncio:counter'])));
		throws(QueryError::class,fn() : array => $redis->multi(array(['SET','asyncio:counter'],['GET','asyncio:counter'])));
		same('7',$redis->get('asyncio:counter'));
		$large = str_repeat(random_bytes(1 << 16),128);
		same('OK',$redis->set('asyncio:counter',$large));
		truthy($redis->get('asyncio:counter') === $large,'The large value changed on the way');
		$redis->del('asyncio:counter','asyncio:list');
		$redis->close();
	});

	test('redis : delivers published messages over RESP'.$protocol,function() use($protocol) : void {
		$dsn = swap(Suite::dsn('redis'),['options'=>['protocol'=>strval($protocol)]]);
		$redis = new Redis($dsn);
		$publisher = new Redis($dsn);
		$subscription = $redis->subscribe('asyncio:news','asyncio:other');
		$second = $redis->subscribe('asyncio:news');
		$patterns = $redis->psubscribe('asyncio:n*');
		truthy($redis->isIdle() === false);
		same(2,$publisher->publish('asyncio:news','first'));
		same(1,$publisher->publish('asyncio:other','second'));
		same(array('channel'=>'asyncio:news','payload'=>'first','pattern'=>null),$subscription->receive(2));
		same(array('channel'=>'asyncio:other','payload'=>'second','pattern'=>null),$subscription->receive(2));
		same('first',$second->receive(2)['payload']);
		same(array('channel'=>'asyncio:news','payload'=>'first','pattern'=>'asyncio:n*'),$patterns->receive(2));
		if($protocol === 3){
			same('OK',$redis->set('asyncio:while','subscribed'));
			same('subscribed',$redis->get('asyncio:while'));
			$redis->del('asyncio:while');
		} else {
			throws(QueryError::class,fn() : mixed => $redis->get('asyncio:while'));
			truthy($redis->ping());
		}
		$second->unsubscribe();
		$patterns->unsubscribe();
		same(null,$second->receive());
		delay(0.05);
		same(1,$publisher->publish('asyncio:news','third'));
		$collected = array();
		$consumer = async(function() use($subscription,&$collected) : void {
			foreach($subscription as $message){
				$collected []= $message['payload'];
			}
		});
		for($i = 0;$i < 100;$i++){
			$publisher->publish('asyncio:other','m'.$i);
		}
		delay(0.1);
		$subscription->unsubscribe();
		$consumer->await();
		same(101,count($collected));
		same('third',$collected[0]);
		same('m99',$collected[100]);
		delay(0.05);
		same(0,$publisher->publish('asyncio:news','nobody'));
		same('OK',$redis->set('asyncio:after','x'));
		same(1,$redis->del('asyncio:after'));
		truthy($redis->isIdle());
		$redis->close();
		$publisher->close();
	});
}

test('redis : authenticates with a password , an ACL user and over TLS',function() : void {
	$dsn = getenv('ASYNCIO_REDIS_AUTH') ?: 'redis://:secret@127.0.0.1:6380/2';
	$config = parse_url($dsn);
	try {
		$redis = new Redis($dsn);
		$redis->connect();
	} catch(ConnectionError){
		skip('The password protected redis server is not reachable');
	}
	same('OK',$redis->set('asyncio:auth','x'));
	same(2,$redis->client('INFO') ? intval(preg_replace('/.* db=(\d+).*/s','$1',$redis->client('INFO'))) : 2);
	$redis->del('asyncio:auth');
	$redis->close();
	throws(AuthenticationError::class,fn() : mixed => (new Redis(swap($dsn,['pass'=>'wrong'])))->get('x'));
	throws(AuthenticationError::class,fn() : mixed => (new Redis(swap($dsn,['pass'=>'wrong','options'=>['protocol'=>'2']])))->get('x'));
	throws(AuthenticationError::class,fn() : mixed => (new Redis('redis://'.$config['host'].chr(58).$config['port']))->get('x'));
	$legacy = new Redis(swap($dsn,['options'=>['protocol'=>'2']]));
	same(null,$legacy->get('asyncio:auth'));
	$legacy->close();
	$user = new Redis(swap($dsn,['user'=>'asyncio']));
	try {
		same('asyncio',$user->acl('WHOAMI'));
	} catch(AuthenticationError){
	} finally {
		$user->close();
	}
	$tls = getenv('ASYNCIO_REDIS_TLS') ?: 'rediss://:secret@127.0.0.1:6381?verify=0';
	try {
		$secure = new Redis($tls);
		$secure->connect();
	} catch(ConnectionError){
		return;
	}
	same('OK',$secure->set('asyncio:tls',str_repeat('s',100000)));
	same(100000,strlen($secure->get('asyncio:tls')));
	$secure->del('asyncio:tls');
	$secure->close();
});

test('redis : receives pushes , reads streams and cancels blocking commands',function() : void {
	$dsn = Suite::dsn('redis');
	$redis = new Redis($dsn);
	$other = new Redis($dsn);
	$pushes = array();
	$redis->onPush(function(array $data) use(&$pushes) : void {
		$pushes []= $data;
	});
	$redis->client('TRACKING','ON');
	$redis->set('asyncio:tracked','1');
	$redis->get('asyncio:tracked');
	$other->set('asyncio:tracked','2');
	delay(0.1);
	same(array(array('invalidate',array('asyncio:tracked'))),$pushes);
	$redis->onPush(null);
	$redis->client('TRACKING','OFF');
	$redis->del('asyncio:tracked','asyncio:stream','asyncio:queue');
	$id = $redis->xadd('asyncio:stream','*',['field'=>'one']);
	truthy(is_string($id) and str_contains($id,chr(45)));
	$waiting = async(fn() : mixed => $other->xread('BLOCK',2000,'STREAMS','asyncio:stream','$'));
	delay(0.05);
	$next = $redis->xadd('asyncio:stream','*','field','two');
	$entries = $waiting->await();
	same(array($next,array('field','two')),$entries['asyncio:stream'][0]);
	same(2,count($redis->xrange('asyncio:stream','-','+')));
	$ticks = 0;
	$ticker = async(function() use(&$ticks) : void {
		for($i = 0;$i < 20;$i++){
			delay(0.01);
			$ticks++;
		}
	});
	same(null,$other->blpop('asyncio:queue',0.3));
	truthy($ticks >= 10,'Only '.$ticks.' ticks ran while the command was blocking');
	$ticker->await();
	$started = microtime(true);
	throws(CancelledError::class,fn() : mixed => $other->execute(array('BLPOP','asyncio:queue',1),new TimeoutCancellation(0.1)));
	truthy(microtime(true) - $started < 0.5);
	same('PONG',$other->call('PING'));
	$redis->del('asyncio:stream');
	$redis->close();
	$other->close();
});

test('redis : survives tiny network chunks and reconnects after a drop',function() : void {
	$dsn = Suite::dsn('redis');
	$slow = new Redis(relay($dsn,2));
	same('OK',$slow->set('asyncio:slow',str_repeat('abcdefghij',300)));
	same(str_repeat('abcdefghij',300),$slow->get('asyncio:slow'));
	same(array('OK',1),$slow->pipeline(array(['SET','asyncio:slow','x'],['DEL','asyncio:slow'])));
	$slow->close();
	$redis = new Redis($dsn);
	$admin = new Redis($dsn);
	$id = $redis->client('ID');
	same(1,$admin->client('KILL','ID',$id));
	delay(0.1);
	truthy($redis->isAlive() === false);
	same('PONG',$redis->call('PING'));
	$current = $redis->client('ID');
	truthy($current !== $id);
	$blocked = async(fn() : \Throwable => throws(ConnectionError::class,fn() : mixed => $redis->blpop('asyncio:never',5)));
	$queued = async(fn() : \Throwable => throws(ConnectionError::class,fn() : mixed => $redis->get('asyncio:never')));
	delay(0.05);
	$admin->client('KILL','ID',$current);
	$blocked->await();
	$queued->await();
	same('PONG',$redis->call('PING'));
	$subscription = $redis->subscribe('asyncio:drop');
	$redis->close();
	same(null,$subscription->receive());
	throws(ConnectionError::class,fn() : object => $redis->subscribe('asyncio:drop'));
	throws(ConnectionError::class,fn() : mixed => (new Redis('redis://127.0.0.1:1?connect_timeout=2'))->get('x'));
	$admin->close();
});

?>
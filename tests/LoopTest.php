<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\DeferredCancellation;

use Tak\Asyncio\Promise\DeferredFuture;

use Tak\Asyncio\Errors\CancelledError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\delay;

function pair() : array {
	$pair = stream_socket_pair(Suite::WINDOWS ? STREAM_PF_INET : STREAM_PF_UNIX,STREAM_SOCK_STREAM,STREAM_IPPROTO_IP);
	stream_set_blocking($pair[0],false);
	stream_set_blocking($pair[1],false);
	return $pair;
}

function signals() : bool {
	return (Suite::WINDOWS === false and function_exists('posix_kill') and (Loop::name() === 'Swoole' or extension_loaded('pcntl')));
}

test('loop : timers fire once in order , repeat until they are cancelled and receive their id',function() : void {
	$log = array();
	$started = microtime(true);
	$once = Loop::delay(0.03,function(string $id) use(& $log,$started) : void {
		$log []= array($id,microtime(true) - $started);
	});
	$ticks = array();
	$repeat = Loop::repeat(0.01,function(string $id) use(& $ticks) : void {
		$ticks []= $id;
		if(count($ticks) === 3){
			Loop::cancel($id);
		}
	});
	$never = Loop::delay(0.02,function() use(& $log) : void {
		$log []= 'never';
	});
	Loop::cancel($never);
	Loop::cancel($never);
	$order = array();
	foreach(array(0.03,0.01,0.02) as $index => $seconds){
		Loop::delay($seconds,function() use(& $order,$index) : void {
			$order []= $index;
		});
	}
	delay(0.15);
	same(1,count($log),'The cancelled timer fired or the other one fired twice');
	same($once,$log[0][0],'The timer did not receive its own id');
	truthy($log[0][1] >= 0.02 and $log[0][1] < 0.14,'The timer fired after '.$log[0][1].' seconds');
	same(array($repeat,$repeat,$repeat),$ticks,'The repeating timer did not stop when it was cancelled from its callback');
	same(array(1,2,0),$order,'The timers fired out of order');
	$outside = 0;
	$repeat = Loop::repeat(0.005,function() use(& $outside) : void {
		$outside++;
	});
	delay(0.04);
	Loop::cancel($repeat);
	$seen = $outside;
	delay(0.03);
	truthy($seen >= 2 and $seen === $outside,'The repeating timer kept firing after it was cancelled');
	$started = microtime(true);
	Loop::sleep(0.03);
	delay(0.03);
	truthy(microtime(true) - $started >= 0.05,'The sleep returned too early');
});

test('loop : zero and tiny delays fire at once and huge or infinite ones never fire',function() : void {
	$fired = array();
	$ids = array();
	foreach(array('zero'=>0,'tiny'=>1e-9,'small'=>0.0004,'year'=>86400 * 365,'huge'=>1e15,'max'=>floatval(PHP_INT_MAX),'infinite'=>INF) as $name => $seconds){
		$ids []= Loop::delay($seconds,function() use(& $fired,$name) : void {
			$fired []= $name;
		});
		if($seconds > 1){
			$ids []= Loop::repeat($seconds,function() use(& $fired,$name) : void {
				$fired []= 'repeat '.$name;
			});
		}
	}
	$started = microtime(true);
	Loop::sleep(0);
	delay(0);
	delay(1e-9);
	truthy(microtime(true) - $started < 0.5,'A zero delay waited');
	delay(0.05);
	sort($fired);
	same(array('small','tiny','zero'),$fired);
	foreach($ids as $id){
		Loop::cancel($id);
	}
	$cancellation = new DeferredCancellation;
	$sleeper = async(function() use($cancellation) : string {
		delay(INF,$cancellation);
		return 'woke up';
	});
	$timeout = new TimeoutCancellation(INF);
	$short = new TimeoutCancellation(0.01);
	delay(0.05);
	same(array(false,false,true),array($sleeper->isComplete(),$timeout->isRequested(),$short->isRequested()));
	$cancellation->cancel();
	throws(CancelledError::class,fn() : mixed => $sleeper->await());
});

test('loop : cancelling a timer that already fired leaves the other tasks alone',function() : void {
	same(array_fill(0,12,true),script('collision')->json());
	$started = microtime(true);
	$tasks = array();
	for($i = 0;$i < 6;$i++){
		$tasks []= async(function() use($started) : float {
			delay(0.1);
			return microtime(true) - $started;
		});
	}
	$ids = array();
	for($i = 0;$i < 30;$i++){
		$ids []= Loop::delay(0.005,static fn() : null => null);
	}
	delay(0.03);
	foreach($ids as $id){
		Loop::cancel($id);
		Loop::cancel($id);
	}
	foreach($tasks as $task){
		$took = $task->await();
		truthy($took >= 0.09 and $took < 1,'A task waited '.$took.' seconds');
	}
});

test('loop : queued and deferred callbacks run in order with their arguments',function() : void {
	$log = array();
	Loop::defer(function() use(& $log) : void {
		$log []= 'first';
	});
	$cancelled = Loop::defer(function() use(& $log) : void {
		$log []= 'cancelled';
	});
	Loop::defer(function() use(& $log) : void {
		$log []= 'second';
	});
	Loop::cancel($cancelled);
	Loop::cancel($cancelled);
	$received = null;
	Loop::queue(function(int $number,string $text,mixed ...$rest) use(& $received) : void {
		$received = array($number,$text,$rest);
	},1,'two',3.5,null);
	$waited = false;
	Loop::queue(function() use(& $waited) : void {
		delay(0.01);
		$waited = true;
	});
	Loop::defer(function() use(& $log) : void {
		delay(0.01);
		$log []= 'third';
	});
	delay(0.05);
	same(array('first','second','third'),$log);
	same(array(1,'two',array(3.5,null)),$received);
	same(true,$waited);
});

test('loop : callbacks can be referenced , unreferenced and cancelled more than once',function() : void {
	list($reader,$writer) = pair();
	$nothing = static fn() : null => null;
	$ids = array(Loop::delay(30,$nothing),Loop::repeat(30,$nothing),Loop::onReadable($reader,$nothing),Loop::onReadable($reader,$nothing),Loop::onWritable($reader,static fn(string $id) : null => Loop::cancel($id)));
	same(count($ids),count(array_unique($ids)),'Two callbacks share an id');
	foreach(array_slice($ids,0,4) as $id){
		same(array(true,false,false,true,true),array(Loop::isReferenced($id),Loop::isReferenced(Loop::unreference($id)),Loop::isReferenced(Loop::unreference($id)),Loop::isReferenced(Loop::reference($id)),Loop::isReferenced(Loop::reference($id))));
		Loop::cancel($id);
		Loop::cancel($id);
		throws(\Error::class,fn() : bool => Loop::isReferenced($id));
	}
	$fired = Loop::delay(0.001,$nothing);
	delay(0.02);
	Loop::cancel($fired);
	Loop::cancel($ids[4]);
	Loop::cancel('unknown');
	Loop::cancel(strval(null));
	Loop::cancel('123456789');
	throws(\Error::class,fn() : bool => Loop::isReferenced('unknown'));
	fwrite($writer,'still works');
	delay(0.01);
	same('still works',fread($reader,100));
});

test('loop : a suspension that is resumed before it suspends still wakes up',function() : void {
	$suspension = Loop::getSuspension();
	Loop::queue(fn() => $suspension->resume('early'));
	same('early',$suspension->suspend());
	$suspension = Loop::getSuspension();
	Loop::queue(fn() => $suspension->throw(new \LogicException('early error')));
	throws(\LogicException::class,fn() : mixed => $suspension->suspend(),'early error');
	$cancellation = new DeferredCancellation;
	$cancellation->cancel();
	$suspension = Loop::getSuspension();
	$cancellation->subscribe(fn() => $suspension->resume('subscriber'));
	same('subscriber',$suspension->suspend());
	$deferred = new DeferredFuture;
	$deferred->complete(5);
	$suspension = Loop::getSuspension();
	$deferred->getFuture()->done(fn(? \Throwable $error,mixed $value) => $suspension->resume($value));
	same(5,$suspension->suspend());
	$suspension = Loop::getSuspension();
	Loop::delay(0.01,fn() => $suspension->resume('late'));
	same('late',$suspension->suspend());
	Loop::defer(fn() => $suspension->throw(new \DomainException('late error')));
	throws(\DomainException::class,fn() : mixed => $suspension->suspend(),'late error');
	foreach(array(1,null,false,array('x')) as $value){
		Loop::defer(fn() => $suspension->resume($value));
		same($value,$suspension->suspend(),'The same suspension was not usable again');
	}
	$results = array();
	$tasks = array();
	foreach(range(1,20) as $number){
		$tasks []= async(function() use($number,& $results) : void {
			$suspension = Loop::getSuspension();
			$number % 2 === 0 ? Loop::queue(fn() => $suspension->resume($number)) : Loop::delay(0.001 * $number,fn() => $suspension->resume($number));
			$results []= $suspension->suspend();
		});
	}
	foreach($tasks as $task){
		$task->await();
	}
	sort($results);
	same(range(1,20),$results,'Every task was woken by its own suspension');
});

test('loop : futures that are already complete or complete while a task starts to wait are received',function() : void {
	$deferred = new DeferredFuture;
	$deferred->complete('ready');
	same('ready',$deferred->getFuture()->await());
	same('ready',$deferred->getFuture()->await());
	$failed = new DeferredFuture;
	$failed->error(new \LogicException('failed before the wait'));
	throws(\LogicException::class,fn() : mixed => $failed->getFuture()->await(),'failed before the wait');
	$deferred = new DeferredFuture;
	$waiters = array();
	foreach(range(1,10) as $number){
		$waiters []= async(fn() : string => $deferred->getFuture()->await().$number);
	}
	Loop::queue(fn() => $deferred->complete('value '));
	same(array_map(static fn(int $number) : string => 'value '.$number,range(1,10)),array_map(static fn(object $waiter) : string => $waiter->await(),$waiters));
	$cancellation = new DeferredCancellation;
	$cancellation->cancel();
	$pending = new DeferredFuture;
	throws(CancelledError::class,fn() : mixed => $pending->getFuture()->await($cancellation));
	$cancellation = new DeferredCancellation;
	Loop::delay(0.01,fn() => $cancellation->cancel());
	throws(CancelledError::class,fn() : mixed => $pending->getFuture()->await($cancellation));
	same(1,async(static fn() : int => 1)->await());
	same(array(0,1,2,3,4),array_map(static fn(object $future) : int => $future->await(),array_map(static fn(int $number) : object => async(static fn() : int => $number),range(0,4))));
});

test('loop : stream watchers report readable and writable streams with their id',function() : void {
	list($reader,$writer) = pair();
	$log = array();
	$id = Loop::onReadable($reader,function(string $id,mixed $stream) use(& $log) : void {
		$log []= array($id,fread($stream,100));
	});
	fwrite($writer,'one');
	delay(0.02);
	fwrite($writer,'two');
	delay(0.02);
	Loop::cancel($id);
	fwrite($writer,'three');
	delay(0.02);
	same(array(array($id,'one'),array($id,'two')),$log);
	same('three',fread($reader,100));
	$log = array();
	Loop::onReadable($reader,function(string $id) use(& $log) : void {
		$log []= 'first reader';
		Loop::cancel($id);
	});
	Loop::onReadable($reader,function(string $id) use(& $log) : void {
		$log []= 'second reader';
		Loop::cancel($id);
	});
	Loop::onWritable($reader,function(string $id,mixed $stream) use(& $log,$reader) : void {
		$log []= $stream === $reader ? 'writer' : 'another stream';
		Loop::cancel($id);
	});
	Loop::onWritable($writer,function(string $id) use(& $log) : void {
		$log []= 'other side';
		Loop::cancel($id);
	});
	fwrite($writer,'x');
	delay(0.03);
	sort($log);
	same(array('first reader','other side','second reader','writer'),$log);
	same('x',fread($reader,100));
	$waited = array();
	fwrite($writer,'y');
	Loop::onReadable($reader,function(string $id,mixed $stream) use(& $waited) : void {
		Loop::cancel($id);
		delay(0.01);
		$waited []= fread($stream,100);
	});
	delay(0.05);
	same(array('y'),$waited,'A watcher callback could not wait');
	$quiet = 0;
	$id = Loop::onReadable($reader,function() use(& $quiet) : void {
		$quiet++;
	});
	delay(0.03);
	Loop::cancel($id);
	same(0,$quiet,'A watcher fired without data');
	fclose($writer);
	$closed = null;
	Loop::onReadable($reader,function(string $id,mixed $stream) use(& $closed) : void {
		Loop::cancel($id);
		$closed = array(fread($stream,100),feof($stream));
	});
	delay(0.03);
	same(array(strval(null),true),$closed,'The end of the stream was not reported as readable');
	fclose($reader);
});

test('loop : watchers work on files',function() : void {
	Suite::WINDOWS && skip('Files can not be watched on this platform');
	$file = tempnam(sys_get_temp_dir(),'asyncio-loop-');
	file_put_contents($file,'content of the file');
	$handle = fopen($file,'rb+');
	$log = array();
	Loop::onReadable($handle,function(string $id,mixed $stream) use(& $log) : void {
		Loop::cancel($id);
		$log []= fread($stream,7);
	});
	Loop::onWritable($handle,function(string $id) use(& $log) : void {
		Loop::cancel($id);
		$log []= 'writable';
	});
	delay(0.05);
	sort($log);
	same(array('content','writable'),$log);
	$count = 0;
	$id = Loop::onReadable($handle,function() use(& $count) : void {
		$count++;
	});
	delay(0.03);
	Loop::cancel($id);
	$seen = $count;
	delay(0.02);
	truthy($seen > 0 and $seen === $count,'The file watcher fired '.$seen.' times and then '.$count);
	fclose($handle);
	unlink($file);
});

test('loop : closing a watched stream before its watcher is cancelled keeps later watchers working',function() : void {
	foreach(range(1,Suite::scale(4,2)) as $round){
		list($reader,$writer) = pair();
		$read = Loop::onReadable($reader,static fn() : null => null);
		$write = $round % 2 === 0 ? Loop::onWritable($reader,static fn(string $id) : null => Loop::cancel($id)) : null;
		fclose($reader);
		Loop::cancel($read);
		is_null($write) || Loop::cancel($write);
		fclose($writer);
		list($reader,$writer) = pair();
		$log = array();
		$id = Loop::onReadable($reader,function(string $id,mixed $stream) use(& $log) : void {
			$log []= fread($stream,10);
			Loop::cancel($id);
		});
		fwrite($writer,'reuse '.$round);
		eventually(function() use(& $log) : bool {
			return count($log) === 1;
		},2,'The watcher of round '.$round.' never fired');
		same(array('reuse '.$round),$log);
		fclose($reader);
		fclose($writer);
	}
	if(Loop::name() === 'Swoole'){
		list($reader,$writer) = pair();
		$stale = Loop::onReadable($reader,static fn() : null => null);
		fclose($reader);
		fclose($writer);
		list($reader,$writer) = pair();
		$log = array();
		$id = Loop::onReadable($reader,function(string $id,mixed $stream) use(& $log) : void {
			$log []= fread($stream,10);
		});
		Loop::cancel($stale);
		fwrite($writer,'kept');
		eventually(function() use(& $log) : bool {
			return count($log) === 1;
		},2,'Cancelling the watcher of a closed stream removed the watcher of a new one');
		Loop::cancel($id);
		same(array('kept'),$log);
		fclose($reader);
		fclose($writer);
	}
});

test('loop : exit inside any callback stops the script with its status',function() : void {
	foreach(array('queue','defer','delay','repeat','async','spawn','nested','waited','readable','signal') as $where){
		if($where === 'signal' and signals() === false){
			continue;
		}
		$result = script('exit',array($where));
		same(array('leaving shutdown',strval(null),7),array($result->stdout,$result->stderr,$result->code),'An exit inside '.$where.' did not stop the script');
	}
	$result = script('message');
	same(array('bye',strval(null),0),array($result->stdout,$result->stderr,$result->code));
});

test('loop : runs again after it returned , inside a task and with nothing to do',function() : void {
	$result = script('twice');
	same(array('first returned second returned third returned empty',strval(null),0),array($result->stdout,$result->stderr,$result->code));
	$result = script('nested');
	same(array('calling inner outer',strval(null),0),array($result->stdout,$result->stderr,$result->code));
	$result = script('unreferenced');
	same(array('done returned',strval(null),0),array($result->stdout,$result->stderr,$result->code));
	truthy($result->duration < 5,'Unreferenced callbacks kept the loop running');
	$result = script('waiting');
	same(array(array('defer','delay','readable x','repeat','writable'),strval(null),0),array($result->json(),$result->stderr,$result->code));
});

test('loop : the error handler receives what callbacks throw and the loop goes on',function() : void {
	$result = script('handler');
	$log = $result->json();
	same('survived',array_pop($log));
	sort($log);
	same(array(array('defer','delay','queue','readable','repeat'),strval(null),0),array($log,$result->stderr,$result->code));
	foreach(array('queue','defer','delay','rethrown') as $where){
		$result = script('uncaught',array($where));
		same(array(strval(null),255),array($result->stdout,$result->code),'An error inside '.$where.' did not stop the script');
		truthy(str_contains($result->stderr,'nobody caught this'),'The error inside '.$where.' was not reported : '.$result->stderr);
	}
});

test('loop : signal callbacks fire , wait , stack and give the signal back when cancelled',function() : void {
	signals() || skip('Signals can not be handled here');
	$result = script('signals');
	$log = $result->json();
	same(array(true,false,true),array_shift($log));
	same(array(array('first 10','second 10','second 10','third 12','third waited'),strval(null),0),array($log,$result->stderr,$result->code));
	$result = script('restored');
	same(array('caught removed ',strval(null)),array($result->stdout,$result->stderr));
	truthy($result->signal === 15 or $result->code === 143,'The default action of the signal was not restored');
	if(Loop::name() === 'Swoole'){
		foreach(array(-1,99999) as $signal){
			try {
				Loop::cancel(Loop::onSignal($signal,static fn() : null => null));
			} catch(\RuntimeException $error){
				truthy(str_contains($error->getMessage(),'Could not handle the signal '.$signal));
			}
		}
	}
});

test('loop : the standard streams work with a socket , a pipe , a file and nothing behind them',function() : void {
	Suite::WINDOWS && skip('The standard streams can not be watched on this platform');
	$input = tempnam(sys_get_temp_dir(),'asyncio-loop-');
	$output = tempnam(sys_get_temp_dir(),'asyncio-loop-');
	file_put_contents($input,'abc'.PHP_EOL);
	foreach(array(true,false) as $sockets){
		$result = script('stdio',input : 'abc'.PHP_EOL,sockets : $sockets);
		same(array('first : second : third : cba',strval(null),0),array($result->stdout,$result->stderr,$result->code),$sockets ? 'A socket behind the standard streams failed' : 'A pipe behind the standard streams failed');
	}
	$result = script('stdio',stdin : array('file',$input,'r'));
	same(array('first : second : third : cba',strval(null),0),array($result->stdout,$result->stderr,$result->code),'A file behind the standard input was not read');
	$result = script('stdio');
	same(array('first : second : third : ',strval(null),0),array($result->stdout,$result->stderr,$result->code),'Nothing behind the standard input was not handled');
	$result = script('stdio',stdin : array('file',$input,'r'),stdout : array('file',$output,'w'));
	same(array('first : second : third : cba',strval(null),0),array(file_get_contents($output),$result->stderr,$result->code),'A file behind the standard output was not written');
	unlink($input);
	unlink($output);
});

?>
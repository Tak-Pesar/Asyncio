<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Flow;

use Tak\Asyncio\Task;

use Tak\Asyncio\TaskState;

use Tak\Asyncio\TaskGroup;

use Tak\Asyncio\FailurePolicy;

use Tak\Asyncio\DeferredCancellation;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\CompositeCancellation;

use Tak\Asyncio\Promise\DeferredFuture;

use Tak\Asyncio\Sync\Pipe;

use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Sync\Queue;

use Tak\Asyncio\Sync\Event;

use Tak\Asyncio\Sync\Latch;

use Tak\Asyncio\Sync\RwLock;

use Tak\Asyncio\Sync\Barrier;

use Tak\Asyncio\Sync\Channel;

use Tak\Asyncio\Sync\Semaphore;

use Tak\Asyncio\Sync\RateLimiter;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\DisposedError;

use Tak\Asyncio\Errors\CancelledError;

use Tak\Asyncio\Errors\CompositeError;

use function Tak\Asyncio\all;

use function Tak\Asyncio\any;

use function Tak\Asyncio\map;

use function Tak\Asyncio\race;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\first;

use function Tak\Asyncio\retry;

use function Tak\Asyncio\spawn;

use function Tak\Asyncio\filter;

use function Tak\Asyncio\settle;

use function Tak\Asyncio\timeout;

use function Tak\Asyncio\cancellation;

use function Tak\Asyncio\withCancellation;

function settled() : void {
	for($i = 0;$i < 50 and TaskState::$alive > 0;$i++){
		delay(0.002);
	}
	same(0,TaskState::$alive,'Some tasks are still alive');
}

test('future : completes , fails , notifies listeners and keeps the old await behaviour',function() : void {
	$deferred = new DeferredFuture;
	$seen = array();
	$deferred->getFuture()->done(function(? \Throwable $error,mixed $result) use(& $seen) : void {
		$seen []= array($error,$result);
	})->done(function(? \Throwable $error,mixed $result) use(& $seen) : void {
		$seen []= 'second';
	});
	async(fn() : null => $deferred->complete(7));
	same(7,$deferred->getFuture()->await());
	delay(0.005);
	same(array(array(null,7),'second'),$seen);
	$late = array();
	$deferred->getFuture()->done(function(? \Throwable $error,mixed $result) use(& $late) : void {
		$late []= $result;
	});
	delay(0.005);
	same(array(7),$late);
	$failing = new DeferredFuture;
	async(fn() : null => $failing->error(new \DomainException('boom')));
	throws(\DomainException::class,fn() : mixed => $failing->getFuture()->await(),'boom');
	$slow = new DeferredFuture;
	throws(TimeoutError::class,fn() : mixed => $slow->getFuture()->await(new TimeoutCancellation(0.02)));
	throws(\Error::class,fn() : mixed => $slow->getFuture()->await());
	truthy($slow->isComplete());
	same(array(1,2,3),await(array(async(fn() : int => 1),async(fn() : int => 2),async(fn() : int => 3))));
	$cancel = new DeferredCancellation;
	$cancel->cancel();
	throws(CancelledError::class,fn() : mixed => (new DeferredFuture)->getFuture()->await($cancel));
});

test('task : runs with a parent , a status and a cancellation of its own',function() : void {
	same(null,Task::current());
	$task = spawn(function(int $a,int $b) : int {
		truthy(Task::current() instanceof Task);
		truthy(cancellation() === Task::current()->getCancellation());
		delay(0.01);
		return $a + $b;
	},2,3);
	truthy(in_array($task->getStatus(),array('pending','running')));
	same(5,$task->await());
	same(array('done',true,false,null,5),array($task->getStatus(),$task->isFinished(),$task->isCancelled(),$task->getError(),$task->getResult()));
	$child = null;
	$parent = spawn(function() use(& $child) : string {
		$child = spawn(function() : string {
			delay(5);
			return 'never';
		});
		return $child->await();
	});
	delay(0.01);
	truthy($child->getParent() === $parent);
	$started = microtime(true);
	$parent->cancel();
	throws(CancelledError::class,fn() : mixed => $parent->await());
	$child->join();
	truthy(microtime(true) - $started < 1);
	same(array('cancelled','cancelled'),array($parent->getStatus(),$child->getStatus()));
	$failed = spawn(fn() : never => throw new \DomainException('broken'));
	$failed->join();
	same('failed',$failed->getStatus());
	throws(\DomainException::class,fn() : mixed => $failed->await(),'broken');
	$waiting = spawn(function() : void {
		delay(5);
	});
	throws(TimeoutError::class,fn() : mixed => $waiting->await(new TimeoutCancellation(0.02)));
	$waiting->join();
	same('cancelled',$waiting->getStatus());
	$early = spawn(fn() : int => 1);
	$early->cancel();
	$early->join();
	settled();
});

test('task : a cancelled task is interrupted inside every waiting primitive',function() : void {
	$points = array(
		'delay'=>fn() : null => delay(5),
		'future'=>fn() : mixed => (new DeferredFuture)->getFuture()->await(),
		'semaphore'=>function() : void {
			$semaphore = new Semaphore(1);
			$semaphore->acquire();
			$semaphore->acquire();
		},
		'queue'=>fn() : mixed => (new Queue)->pop(),
		'channel'=>fn() : null => (new Channel)->send(1),
		'event'=>fn() : null => (new Event)->wait(),
		'latch'=>fn() : null => (new Latch(1))->wait(),
		'limiter'=>function() : void {
			$limiter = new RateLimiter(0.01,1);
			$limiter->acquire();
			$limiter->acquire();
		},
		'rwlock'=>function() : void {
			$lock = new RwLock;
			$lock->acquireWrite();
			$lock->acquireRead();
		},
		'pipe'=>fn() : mixed => (new Pipe)->pop()
	);
	foreach($points as $name => $point){
		$cleaned = false;
		$task = spawn(function() use($point,& $cleaned) : void {
			try {
				$point();
			} finally {
				$cleaned = true;
			}
		});
		delay(0.005);
		same('running',$task->getStatus(),$name);
		$task->cancel(new CancelledError('stop '.$name));
		throws(CancelledError::class,fn() : mixed => $task->await(),'stop '.$name);
		truthy($cleaned,$name.' did not unwind');
	}
	settled();
});

test('group : joins every child and cancels the siblings of a failed task',function() : void {
	$group = new TaskGroup;
	$cleaned = 0;
	foreach(range(1,5) as $number){
		$group->spawn(function() use($number,& $cleaned) : int {
			try {
				delay(0.01 * $number);
				return $number * 10;
			} finally {
				$cleaned++;
			}
		});
	}
	same(5,count($group));
	same(array(10,20,30,40,50),$group->join());
	same(array(5,0),array($cleaned,count($group)));
	$group = new TaskGroup;
	$cleaned = 0;
	$slow = $group->spawn(function() use(& $cleaned) : void {
		try {
			delay(5);
		} finally {
			$cleaned++;
		}
	});
	$group->spawn(function() : never {
		delay(0.01);
		throw new \DomainException('first failure');
	});
	$started = microtime(true);
	throws(\DomainException::class,fn() : array => $group->join(),'first failure');
	truthy(microtime(true) - $started < 1);
	same(array(1,'cancelled',true),array($cleaned,$slow->getStatus(),$group->isCancelled()));
	same(2,count($group->getErrors()));
	settled();
});

test('group : collects or ignores failures , limits concurrency and honours deadlines',function() : void {
	$group = new TaskGroup(FailurePolicy::Collect);
	$group->spawn(fn() : never => throw new \DomainException('a'));
	$group->spawn(function() : string {
		delay(0.01);
		return 'kept';
	});
	$group->spawn(fn() : never => throw new \LengthException('c'));
	$error = throws(CompositeError::class,fn() : array => $group->join());
	same(array(\DomainException::class,\LengthException::class),array_map(get_class(...),array_values($error->getErrors())));
	same(array(1=>'kept'),$group->getResults());
	$group = new TaskGroup(FailurePolicy::Ignore);
	$group->spawn(fn() : never => throw new \DomainException('ignored'));
	$group->spawn(fn() : int => 2);
	same(array(1=>2),$group->join());
	same(1,count($group->getErrors()));
	$running = 0;
	$peak = 0;
	$group = new TaskGroup(concurrency : 3);
	foreach(range(1,12) as $number){
		$group->spawn(function() use(& $running,& $peak) : void {
			$peak = max($peak,++$running);
			delay(0.005);
			$running--;
		});
	}
	$group->join();
	same(3,$peak);
	$group = new TaskGroup(timeout : 0.03);
	$group->spawn(fn() : null => delay(5));
	$started = microtime(true);
	throws(TimeoutError::class,fn() : array => $group->join());
	truthy(microtime(true) - $started < 1);
	$group->close();
	throws(ClosedError::class,fn() : Task => $group->spawn(fn() : int => 1));
	settled();
});

test('group : scopes clean up , supervise restarts and shut down gracefully',function() : void {
	$cleaned = 0;
	throws(\DomainException::class,function() use(& $cleaned) : void {
		TaskGroup::scope(function(TaskGroup $group) use(& $cleaned) : void {
			foreach(range(1,3) as $number){
				$group->spawn(function() use(& $cleaned) : void {
					try {
						delay(5);
					} finally {
						$cleaned++;
					}
				});
			}
			delay(0.005);
			throw new \DomainException('scope failed');
		});
	},'scope failed');
	same(3,$cleaned);
	same('result',TaskGroup::scope(function(TaskGroup $group) : string {
		$group->spawn(fn() : null => delay(0.01));
		return 'result';
	}));
	$nested = array();
	$outer = spawn(function() use(& $nested) : void {
		TaskGroup::scope(function(TaskGroup $group) use(& $nested) : void {
			$group->spawn(function() use(& $nested) : void {
				TaskGroup::scope(function(TaskGroup $inner) use(& $nested) : void {
					$inner->spawn(function() use(& $nested) : void {
						try {
							delay(5);
						} catch(CancelledError $error){
							$nested []= 'grandchild';
							throw $error;
						}
					});
				});
			});
		});
	});
	delay(0.01);
	$outer->cancel();
	$outer->join();
	same(array('grandchild'),$nested);
	$attempts = 0;
	$group = new TaskGroup;
	$task = $group->supervise(function() use(& $attempts) : string {
		if(++$attempts < 4){
			throw new \DomainException('crash '.$attempts);
		}
		return 'recovered';
	},5,0.001);
	same(array('recovered',4),array($task->await(),$attempts));
	$attempts = 0;
	$group = new TaskGroup(FailurePolicy::Ignore);
	$group->supervise(function() use(& $attempts) : never {
		$attempts++;
		throw new \DomainException('always');
	},2,0.001);
	$group->join();
	same(3,$attempts);
	$group = new TaskGroup;
	$fast = $group->spawn(fn() : null => delay(0.01));
	$stuck = $group->spawn(fn() : null => delay(5));
	$started = microtime(true);
	$group->shutdown(0.05);
	truthy(microtime(true) - $started < 1);
	same(array('done','cancelled',true),array($fast->getStatus(),$stuck->getStatus(),$group->isClosed()));
	settled();
});

test('combinators : all , settle , race , any and first',function() : void {
	same(array('a'=>1,'b'=>2,'c'=>3),all(array('a'=>fn() : int => 1,'b'=>async(function() : int {
		delay(0.01);
		return 2;
	}),'c'=>spawn(fn() : int => 3))));
	same(array(),all(array()));
	$cleaned = false;
	$started = microtime(true);
	throws(\DomainException::class,function() use(& $cleaned) : void {
		all(array(function() use(& $cleaned) : void {
			try {
				delay(5);
			} finally {
				$cleaned = true;
			}
		},function() : never {
			delay(0.01);
			throw new \DomainException('all failed');
		}));
	},'all failed');
	truthy($cleaned and microtime(true) - $started < 1);
	list($errors,$results) = settle(array(fn() : int => 1,fn() : never => throw new \DomainException('x'),fn() : int => 3));
	same(array(array(1),array(0=>1,2=>3)),array(array_keys($errors),$results));
	$loser = false;
	same('fast',race(array(function() use(& $loser) : string {
		try {
			delay(5);
			return 'slow';
		} catch(CancelledError $error){
			$loser = true;
			throw $error;
		}
	},function() : string {
		delay(0.01);
		return 'fast';
	})));
	truthy($loser);
	throws(\DomainException::class,fn() : mixed => race(array(fn() : never => throw new \DomainException('race'),fn() : null => delay(1))),'race');
	same('ok',any(array(fn() : never => throw new \DomainException('no'),function() : string {
		delay(0.01);
		return 'ok';
	})));
	$error = throws(CompositeError::class,fn() : mixed => any(array(fn() : never => throw new \DomainException('a'),fn() : never => throw new \LengthException('b'))));
	same(2,count($error->getErrors()));
	same(30,first(array(fn() : int => 5,function() : int {
		delay(0.01);
		return 30;
	},function() : int {
		delay(0.5);
		return 40;
	}),fn(int $value) : bool => $value > 10));
	throws(CompositeError::class,fn() : mixed => first(array(fn() : int => 1),fn(int $value) : bool => $value > 10),'No operation');
	settled();
});

test('combinators : map , filter , timeout , retry and withCancellation',function() : void {
	$running = 0;
	$peak = 0;
	same(array('a'=>2,'b'=>4,'c'=>6,'d'=>8),map(array('a'=>1,'b'=>2,'c'=>3,'d'=>4),function(int $value,string $key) use(& $running,& $peak) : int {
		$peak = max($peak,++$running);
		delay(0.005);
		$running--;
		return $value * 2;
	},2));
	same(2,$peak);
	same(array(1=>2,3=>4),filter(array(1,2,3,4),function(int $value) : bool {
		delay(0.001);
		return $value % 2 === 0;
	}));
	same('quick',timeout(fn() : string => 'quick',1));
	$cleaned = false;
	$started = microtime(true);
	throws(TimeoutError::class,function() use(& $cleaned) : void {
		timeout(function() use(& $cleaned) : void {
			try {
				delay(5);
			} finally {
				$cleaned = true;
			}
		},0.02);
	});
	truthy($cleaned and microtime(true) - $started < 1);
	$pending = new DeferredFuture;
	throws(TimeoutError::class,fn() : mixed => timeout($pending->getFuture(),0.02));
	truthy($pending->isComplete() === false);
	same('value',timeout(async(fn() : string => 'value'),1));
	$attempts = 0;
	same('third',retry(function(int $attempt) use(& $attempts) : string {
		$attempts++;
		return $attempt < 3 ? throw new \DomainException('again') : 'third';
	},5,0.001));
	same(3,$attempts);
	$attempts = 0;
	throws(\DomainException::class,function() use(& $attempts) : void {
		retry(function() use(& $attempts) : never {
			$attempts++;
			throw new \DomainException('never works');
		},4,0.001);
	},'never works');
	same(4,$attempts);
	$attempts = 0;
	throws(\LengthException::class,function() use(& $attempts) : void {
		retry(function() use(& $attempts) : never {
			$attempts++;
			throw new \LengthException('fatal');
		},4,0.001,when : fn(\Throwable $error) : bool => $error instanceof \DomainException);
	});
	same(1,$attempts);
	throws(\InvalidArgumentException::class,fn() : mixed => retry(fn() : int => 1,0));
	$cancel = new DeferredCancellation;
	async(function() use($cancel) : void {
		delay(0.01);
		$cancel->cancel(new CancelledError('manual'));
	});
	throws(CancelledError::class,fn() : mixed => withCancellation(fn() : null => delay(5),$cancel),'manual');
	same(9,withCancellation(fn() : int => 9,new DeferredCancellation));
	$one = new DeferredCancellation;
	$composite = new CompositeCancellation($one,new DeferredCancellation);
	$one->cancel(new CancelledError('linked'));
	delay(0.005);
	truthy($composite->isRequested() and $composite->getException()->getMessage() === 'linked');
	settled();
});

test('sync : semaphore and mutex are fair , bounded and safe against cancelled waiters',function() : void {
	$semaphore = new Semaphore(2);
	$order = array();
	$running = 0;
	$peak = 0;
	$futures = array();
	foreach(range(1,6) as $number){
		$futures []= async(function() use($semaphore,$number,& $order,& $running,& $peak) : void {
			$lock = $semaphore->acquire();
			$order []= $number;
			$peak = max($peak,++$running);
			delay(0.005);
			$running--;
			$lock->release();
			$lock->release();
		});
	}
	await($futures);
	same(array(array(1,2,3,4,5,6),2,2),array($order,$peak,$semaphore->getAvailable()));
	$mutex = new Mutex;
	$lock = $mutex->acquire();
	truthy($mutex->isLocked() and is_null($mutex->tryAcquire()));
	throws(TimeoutError::class,fn() : object => $mutex->acquire(0.02));
	$waiter = spawn(fn() : object => $mutex->acquire());
	$second = async(fn() : object => $mutex->acquire());
	delay(0.005);
	same(2,$mutex->getWaitingCount());
	$waiter->cancel();
	$waiter->join();
	$lock->release();
	$second->await(new TimeoutCancellation(1))->release();
	truthy($mutex->isLocked() === false);
	same('inside',$mutex->synchronized(fn() : string => 'inside'));
	throws(\DomainException::class,fn() : mixed => $mutex->synchronized(fn() : never => throw new \DomainException('released anyway')));
	truthy($mutex->isLocked() === false);
	throws(\InvalidArgumentException::class,fn() : object => new Semaphore(0));
	$counter = 0;
	$futures = array();
	foreach(range(1,50) as $number){
		$futures []= async(function() use($mutex,& $counter) : void {
			$mutex->synchronized(function() use(& $counter) : void {
				$value = $counter;
				delay(0.001);
				$counter = $value + 1;
			});
		});
	}
	await($futures);
	same(50,$counter);
	settled();
});

test('sync : read write lock shares readers , isolates writers and keeps arrival order',function() : void {
	$lock = new RwLock;
	$log = array();
	$reader = function(string $name,float $time) use($lock,& $log) : void {
		$lock->read(function() use($name,$time,& $log) : void {
			$log []= $name.'+';
			delay($time);
			$log []= $name.'-';
		});
	};
	$writer = function(string $name) use($lock,& $log) : void {
		$lock->write(function() use($name,& $log) : void {
			$log []= $name.'+';
			delay(0.01);
			$log []= $name.'-';
		});
	};
	$futures = array(async($reader,'r1',0.01),async($reader,'r2',0.02));
	delay(0.002);
	same(2,$lock->getReaders());
	$futures []= async($writer,'w1');
	delay(0.001);
	$futures []= async($reader,'r3',0.01);
	$futures []= async($reader,'r4',0.02);
	delay(0.001);
	$futures []= async($writer,'w2');
	await($futures);
	same(array('r1+','r2+','r1-','r2-','w1+','w1-','r3+','r4+','r3-','r4-','w2+','w2-'),$log);
	$held = $lock->acquireRead();
	throws(TimeoutError::class,fn() : object => $lock->acquireWrite(0.02));
	$late = $lock->acquireRead(0.5);
	$late->release();
	$held->release();
	$lock->acquireWrite(0.5)->release();
	same(array(0,false,0),array($lock->getReaders(),$lock->isWriting(),$lock->getWaitingCount()));
});

test('sync : queues apply backpressure , hand items over in order and close cleanly',function() : void {
	$queue = new Queue(2);
	$produced = array();
	$producer = async(function() use($queue,& $produced) : void {
		foreach(range(1,6) as $number){
			$queue->push($number);
			$produced []= $number;
		}
		$queue->close();
	});
	delay(0.01);
	same(array(array(1,2),true,1),array($produced,$queue->isFull(),$queue->getProducerCount()));
	$consumed = array();
	foreach($queue as $item){
		$consumed []= $item;
		delay(0.001);
	}
	$producer->await();
	same(range(1,6),$consumed);
	throws(ClosedError::class,fn() : mixed => $queue->pop());
	throws(ClosedError::class,fn() : null => $queue->push(1));
	$queue = new Queue;
	foreach(range(1,1000) as $number){
		$queue->push($number);
	}
	same(array(1000,0,true),array(count($queue),$queue->getCapacity(),$queue->tryPop($item) and $item === 1));
	throws(TimeoutError::class,fn() : mixed => (new Queue)->pop(0.02));
	$bounded = new Queue(1);
	$bounded->push('a');
	truthy($bounded->tryPush('b') === false);
	throws(TimeoutError::class,fn() : null => $bounded->push('b',0.02));
	same(array('a',false),array($bounded->pop(),$bounded->tryPop()));
	$failing = new Queue;
	$consumer = async(fn() : mixed => $failing->pop());
	delay(0.002);
	$failing->close(new \DomainException('producer died'));
	throws(\DomainException::class,fn() : mixed => $consumer->await(),'producer died');
	$fair = new Queue;
	$winners = array();
	$consumers = array();
	foreach(range(1,3) as $number){
		$consumers []= async(function() use($fair,$number,& $winners) : void {
			$winners[$number] = $fair->pop();
		});
	}
	delay(0.002);
	foreach(array('x','y','z') as $item){
		$fair->push($item);
	}
	await($consumers);
	same(array(1=>'x',2=>'y',3=>'z'),$winners);
	$pipe = new Pipe(1);
	$pipe->push('one');
	throws(\Error::class,fn() : null => $pipe->push('two',0.02),'timed out');
	same('one',$pipe->pop());
	throws(\Error::class,fn() : mixed => $pipe->pop(0.02),'timed out');
	$pipe->close();
	same(null,$pipe->pop());
	throws(\RuntimeException::class,fn() : null => $pipe->push('late'),'closed');
});

test('sync : channels rendezvous , events , latches , barriers and rate limits',function() : void {
	$channel = new Channel;
	$log = array();
	$sender = async(function() use($channel,& $log) : void {
		foreach(array('a','b','c') as $item){
			$channel->send($item);
			$log []= 'sent '.$item;
		}
		$channel->close();
	});
	delay(0.01);
	same(array(),$log);
	same('a',$channel->receive());
	delay(0.005);
	same(array('sent a'),$log);
	same(array('b','c'),iterator_to_array($channel,false));
	$sender->await();
	throws(TimeoutError::class,fn() : null => (new Channel)->send(1,0.02));
	$buffered = new Channel(2);
	$buffered->send(1);
	$buffered->send(2);
	throws(TimeoutError::class,fn() : null => $buffered->send(3,0.02));
	same(array(2,1,2),array($buffered->getCapacity(),$buffered->receive(),$buffered->receive()));
	$event = new Event;
	$woken = 0;
	$waiters = array();
	foreach(range(1,3) as $number){
		$waiters []= async(function() use($event,& $woken) : void {
			$event->wait();
			$woken++;
		});
	}
	delay(0.005);
	same(array(0,3),array($woken,$event->getWaitingCount()));
	$event->set();
	await($waiters);
	$event->wait();
	$event->clear();
	throws(TimeoutError::class,fn() : null => $event->wait(0.02));
	same(array(3,false),array($woken,$event->isSet()));
	$latch = new Latch(3);
	$done = async(fn() : null => $latch->wait());
	foreach(range(1,3) as $number){
		truthy($done->isComplete() === false);
		$latch->countDown();
		delay(0.002);
	}
	truthy($done->isComplete() and $latch->getCount() === 0);
	$latch->wait();
	$actions = 0;
	$barrier = new Barrier(3,function() use(& $actions) : void {
		$actions++;
	});
	$arrivals = array();
	$parties = array();
	foreach(range(1,6) as $number){
		$parties []= async(function() use($barrier,& $arrivals) : void {
			$arrivals []= $barrier->wait();
		});
		delay(0.002);
	}
	await($parties);
	sort($arrivals);
	same(array(array(0,0,1,1,2,2),2),array($arrivals,$actions));
	$broken = new Barrier(2);
	throws(TimeoutError::class,fn() : int => $broken->wait(0.02));
	throws(ClosedError::class,fn() : int => $broken->wait());
	$broken->reset();
	truthy($broken->isBroken() === false);
	$limiter = new RateLimiter(100,5);
	$started = microtime(true);
	foreach(range(1,5) as $number){
		$limiter->acquire();
	}
	truthy(microtime(true) - $started < 0.02);
	$order = array();
	$futures = array();
	foreach(range(1,10) as $number){
		$futures []= async(function() use($limiter,$number,& $order) : void {
			$limiter->acquire();
			$order []= $number;
		});
	}
	await($futures);
	$elapsed = microtime(true) - $started;
	truthy($elapsed > 0.08 and $elapsed < 0.5,'The limiter took '.$elapsed.' seconds');
	same(range(1,10),$order);
	truthy($limiter->tryAcquire(5) === false);
	throws(\InvalidArgumentException::class,fn() : null => $limiter->acquire(6));
	$slow = new RateLimiter(0.1,1);
	$slow->acquire();
	throws(TimeoutError::class,fn() : null => $slow->acquire(1,0.01));
});

test('flow : streams lazily with backpressure and cleans the producer up when abandoned',function() : void {
	$produced = 0;
	$cleaned = false;
	$flow = Flow::generate(function(\Closure $emit) use(& $produced,& $cleaned) : void {
		try {
			for($i = 1;true;$i++){
				$emit($i);
				$produced = $i;
			}
		} finally {
			$cleaned = true;
		}
	});
	delay(0.005);
	same(0,$produced);
	$seen = array();
	foreach($flow as $position => $value){
		$seen[$position] = $value;
		delay(0.002);
		if($value === 4){
			break;
		}
	}
	delay(0.01);
	same(array(array(1,2,3,4),true,true),array($seen,$cleaned,$flow->isDisposed()));
	truthy($produced <= 5,'The producer ran ahead of the consumer : '.$produced);
	same(array(4,16,36),Flow::from(range(1,10))->filter(fn(int $value) : bool => $value % 2 === 0)->map(fn(int $value) : int => $value * $value)->take(3)->toArray());
	same(array(array(3,4),array(5,6),array(7)),Flow::from(range(1,7))->skip(2)->chunk(2)->toArray());
	same(15,Flow::from(new \ArrayIterator(array(1,2,3,4,5)))->reduce(fn(int $carry,int $value) : int => $carry + $value,0));
	same(array(1,null),array(Flow::from(array(1,2))->first(),Flow::from(array())->first()));
	$running = 0;
	$peak = 0;
	$started = microtime(true);
	same(range(2,40,2),Flow::from(range(1,20))->map(function(int $value) use(& $running,& $peak) : int {
		$peak = max($peak,++$running);
		delay(0.01);
		$running--;
		return $value * 2;
	},5)->toArray());
	truthy($peak === 5 and microtime(true) - $started < 0.15,'peak '.$peak);
	$merged = Flow::merge(Flow::interval(0.004,3)->map(fn(int $tick) : string => 'a'.$tick),array('b0','b1'))->toArray();
	sort($merged);
	same(array('a0','a1','a2','b0','b1'),$merged);
	$tapped = array();
	Flow::from(array(1,2))->tap(function(int $value) use(& $tapped) : void {
		$tapped []= $value;
	})->buffer(8)->each(fn(int $value,int $position) : bool => true);
	same(array(1,2),$tapped);
	$failing = Flow::generate(function(\Closure $emit) : void {
		$emit(1);
		throw new \DomainException('source failed');
	})->map(fn(int $value) : int => $value);
	$values = array();
	throws(\DomainException::class,function() use($failing,& $values) : void {
		foreach($failing as $value){
			$values []= $value;
		}
	},'source failed');
	same(array(1),$values);
	$manual = Flow::interval(0.2);
	throws(TimeoutError::class,fn() : bool => $manual->continue(0.01));
	$manual->dispose();
	truthy($manual->continue() === false);
	$consumer = spawn(fn() : array => Flow::interval(0.5)->toArray());
	delay(0.005);
	$consumer->cancel();
	$consumer->join();
	settled();
});

test('loop : a slow task never blocks unrelated tasks and many tasks stay cheap',function() : void {
	$ticks = 0;
	$ticker = spawn(function() use(& $ticks) : void {
		while(true){
			delay(0.002);
			$ticks++;
		}
	});
	$slow = spawn(function() : string {
		delay(0.1);
		return 'slow';
	});
	same('slow',$slow->await());
	$ticker->cancel();
	$ticker->join();
	truthy($ticks >= (Suite::WINDOWS ? 4 : 20),'Only '.$ticks.' ticks happened while a slow task was waiting');
	$memory = memory(function() : void {
		$group = new TaskGroup;
		foreach(range(1,2000) as $number){
			$group->spawn(function() use($number) : int {
				delay(0.001);
				return $number;
			});
		}
		same(2001000,array_sum($group->join()));
	});
	truthy($memory < 64 << 20,'2000 tasks used '.round($memory / 1048576,1).' MB');
	settled();
});

?>
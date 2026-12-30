<?php

declare(strict_types = 1);

namespace Tak\Asyncio;

use Tak\Asyncio\Promise\Future;

use Tak\Asyncio\Promise\DeferredFuture;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Sync\Semaphore;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use Tak\Asyncio\Errors\CompositeError;

use Swoole\ExitException;

function async(callable $callback,mixed ...$arguments) : Future {
	$deferred = new DeferredFuture();
	Loop::queue(static function() use($callback,$arguments,$deferred) : void {
		try {
			$result = call_user_func_array($callback,$arguments);
			$deferred->complete($result);
		} catch(\Throwable $error){
			$deferred->error($error);
			if($error instanceof ExitException){
				throw $error;
			}
		}
	});
	return $deferred->getFuture();
}

function spawn(callable $callback,mixed ...$arguments) : Task {
	return Task::create($callback,$arguments);
}

function cancellation() : ? Cancellation {
	return TaskState::current()?->getCancellation();
}

function delay(float $seconds,? Cancellation $cancellation = null) : void {
	$cancellation = TaskState::cancellation($cancellation);
	if(is_null($cancellation)){
		Loop::sleep($seconds);
	} else {
		$cancellation->throwIfCancelled();
		$suspension = Loop::getSuspension();
		$timer = Loop::delay(max($seconds,0.001),static function() use($suspension) : void {
			$suspension->resume();
		});
		$id = $cancellation->subscribe(static function(? \Throwable $exception = null) use($suspension) : void {
			$suspension->throw(is_null($exception) ? new CancelledError('The delay was cancelled') : $exception);
		});
		try {
			$suspension->suspend();
		} finally {
			Loop::cancel($timer);
			$cancellation->unsubscribe($id);
		}
	}
}

function watch(mixed $resource,bool $readable,array & $pending,float $timeout = -1,? Cancellation $cancellation = null,string $message = 'The stream operation was cancelled',float $poll = 0,bool $referenced = true) : void {
	$cancellation = TaskState::cancellation($cancellation);
	$cancellation?->throwIfCancelled();
	$suspension = Loop::getSuspension();
	$callback = static function(string $id) use($suspension) : void {
		Loop::cancel($id);
		$suspension->resume();
	};
	$id = match(true){
		is_null($resource) => Loop::delay($poll,static fn() : null => $suspension->resume()),
		$readable => Loop::onReadable($resource,$callback),
		default => Loop::onWritable($resource,$callback)
	};
	$referenced || Loop::unreference($id);
	$pending[$id] = static function(? \Throwable $exception = null) use($suspension,$id,$message) : void {
		Loop::cancel($id);
		$suspension->throw(is_null($exception) ? new CancelledError($message) : $exception);
	};
	$timer = $timeout > 0 ? Loop::delay($timeout,static function() use($suspension,$id) : void {
		Loop::cancel($id);
		$suspension->throw(new TimeoutError('Operation timed out'));
	}) : null;
	$retry = ($poll > 0 and is_null($resource) === false) ? Loop::delay($poll,static function() use($suspension,$id) : void {
		Loop::cancel($id);
		$suspension->resume();
	}) : null;
	$cancel = $cancellation?->subscribe($pending[$id]);
	try {
		$suspension->suspend();
	} finally {
		unset($pending[$id]);
		Loop::cancel($id);
		is_null($timer) || Loop::cancel($timer);
		is_null($retry) || Loop::cancel($retry);
		$cancellation?->unsubscribe($cancel);
	}
}

function await(array $futures) : array {
	return array_map(fn(Future $future) : mixed => $future->await(),$futures);
}

function gather(iterable $operations,? Cancellation $cancellation,\Closure $each) : void {
	$scope = new DeferredCancellation;
	$link = TaskState::cancellation($cancellation);
	$id = $link?->subscribe(static fn(? \Throwable $exception = null) : null => $scope->cancel($exception));
	$waiters = new Waiters;
	$finished = false;
	$entries = array();
	$tasks = array();
	foreach($operations as $key => $operation){
		$entries []= array($key,$operation);
	}
	$pending = count($entries);
	try {
		$link?->throwIfCancelled();
		foreach($entries as list($key,$operation)){
			$future = $operation instanceof Future ? $operation : $tasks []= Task::create($operation,array(),$scope);
			$future->done(static function(? \Throwable $error,mixed $result) use($key,$each,$waiters,& $finished,& $pending) : void {
				$pending--;
				if($finished === false and ($each($key,$error,$result) or $pending === 0)){
					$finished = true;
					$waiters->wake();
				}
			});
		}
		if($finished === false and $pending > 0){
			$waiters->wait(-1,$link,null,false);
		}
	} finally {
		$finished = true;
		$link?->unsubscribe(strval($id));
		$scope->cancel(new CancelledError('The operation is no longer needed'));
		foreach($tasks as $task){
			$task->ignore()->join();
		}
	}
}

function all(iterable $operations,? Cancellation $cancellation = null) : array {
	$results = array();
	$failure = null;
	$order = array();
	foreach($operations as $key => $operation){
		$order[$key] = $operation;
	}
	gather($order,$cancellation,static function(int | string $key,? \Throwable $error,mixed $result) use(& $results,& $failure) : bool {
		$results[$key] = $result;
		$failure ??= $error;
		return is_null($error) === false;
	});
	if(is_null($failure) === false){
		throw $failure;
	}
	return array_replace(array_intersect_key($order,$results),$results);
}

function settle(iterable $operations,? Cancellation $cancellation = null) : array {
	$results = array();
	$errors = array();
	gather($operations,$cancellation,static function(int | string $key,? \Throwable $error,mixed $result) use(& $results,& $errors) : bool {
		if(is_null($error)){
			$results[$key] = $result;
		} else {
			$errors[$key] = $error;
		}
		return false;
	});
	ksort($results);
	ksort($errors);
	return array($errors,$results);
}

function race(iterable $operations,? Cancellation $cancellation = null) : mixed {
	$outcome = null;
	gather($operations,$cancellation,static function(int | string $key,? \Throwable $error,mixed $result) use(& $outcome) : bool {
		$outcome ??= array($error,$result);
		return true;
	});
	if(is_null($outcome)){
		throw new \InvalidArgumentException('Nothing to race !');
	} else if(is_null($outcome[0]) === false){
		throw $outcome[0];
	}
	return $outcome[1];
}

function first(iterable $operations,? callable $predicate = null,? Cancellation $cancellation = null) : mixed {
	$outcome = null;
	$errors = array();
	gather($operations,$cancellation,static function(int | string $key,? \Throwable $error,mixed $result) use(& $outcome,& $errors,$predicate) : bool {
		if(is_null($error) === false){
			$errors[$key] = $error;
			return false;
		} else if(is_null($outcome) and (is_null($predicate) or $predicate($result,$key))){
			$outcome = array($result);
			return true;
		} else {
			return false;
		}
	});
	if(is_null($outcome)){
		ksort($errors);
		throw new CompositeError($errors,empty($errors) ? 'No operation produced an accepted result' : null);
	}
	return $outcome[0];
}

function any(iterable $operations,? Cancellation $cancellation = null) : mixed {
	return first($operations,null,$cancellation);
}

function map(iterable $items,callable $callback,int $concurrency = 0,? Cancellation $cancellation = null) : array {
	$limit = $concurrency > 0 ? new Semaphore($concurrency) : null;
	$operations = array();
	foreach($items as $key => $item){
		$operations[$key] = static function() use($callback,$item,$key,$limit) : mixed {
			$lock = $limit?->acquire();
			try {
				return $callback($item,$key);
			} finally {
				$lock?->release();
			}
		};
	}
	return all($operations,$cancellation);
}

function filter(iterable $items,callable $predicate,int $concurrency = 0,? Cancellation $cancellation = null) : array {
	$values = array();
	foreach($items as $key => $item){
		$values[$key] = $item;
	}
	return array_intersect_key($values,array_filter(map($values,$predicate,$concurrency,$cancellation)));
}

function withCancellation(callable $operation,Cancellation $cancellation) : mixed {
	$task = Task::create($operation,array(),TaskState::cancellation($cancellation));
	try {
		return $task->await();
	} catch(\Throwable $error){
		if($task->isFinished() === false){
			$task->cancel($error);
			$task->join();
		}
		throw $error;
	}
}

function timeout(callable | Future $operation,float $seconds) : mixed {
	if($operation instanceof Future){
		return race(array($operation,static function() use($seconds) : never {
			delay($seconds);
			throw new TimeoutError('Operation timed out');
		}));
	} else {
		return withCancellation($operation,new TimeoutCancellation($seconds));
	}
}

function retry(callable $operation,int $attempts = 3,float $delay = 0.1,float $factor = 2,float $limit = 30,? callable $when = null,bool $jitter = false) : mixed {
	if($attempts < 1){
		throw new \InvalidArgumentException('The number of attempts must be at least 1');
	}
	for($attempt = 1;true;$attempt++){
		try {
			return $operation($attempt);
		} catch(\Throwable $error){
			if($attempt >= $attempts or cancellation()?->isRequested() or (is_null($when) ? $error instanceof CancelledError : $when($error,$attempt) === false)){
				throw $error;
			}
		}
		delay($jitter ? $delay * (0.5 + mt_rand() / mt_getrandmax() / 2) : $delay);
		$delay = min($limit,$delay * $factor);
	}
}

?>
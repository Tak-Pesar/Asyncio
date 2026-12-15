<?php

declare(strict_types = 1);

namespace Tak\Asyncio;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Sync\Semaphore;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use Tak\Asyncio\Errors\CompositeError;

final class TaskGroup implements \Countable {
	private DeferredCancellation $cancellation;
	private Waiters $joiners;
	private ? Semaphore $limit;
	private array $tasks = array();
	private array $results = array();
	private array $errors = array();
	private ? \Throwable $failure = null;
	private ? \Closure $release = null;
	private ? string $timer = null;
	private bool $closed = false;
	private int $next = 0;

	public function __construct(private readonly FailurePolicy $policy = FailurePolicy::Cancel,int $concurrency = 0,? Cancellation $cancellation = null,float $timeout = -1){
		$this->cancellation = $own = new DeferredCancellation;
		$this->joiners = new Waiters;
		$this->limit = $concurrency > 0 ? new Semaphore($concurrency) : null;
		$link = TaskState::cancellation($cancellation);
		if(is_null($link) === false){
			$id = $link->subscribe(static fn(? \Throwable $exception = null) : null => $own->cancel($exception));
			$this->release = static fn() : null => $link->unsubscribe($id);
		}
		if($timeout > 0){
			$this->timer = Loop::delay($timeout,static fn() : null => $own->cancel(new TimeoutError('The task group timed out')));
			Loop::unreference($this->timer);
		}
	}
	public static function scope(callable $callback,FailurePolicy $policy = FailurePolicy::Cancel,int $concurrency = 0,? Cancellation $cancellation = null,float $timeout = -1) : mixed {
		$group = new self($policy,$concurrency,$cancellation,$timeout);
		try {
			$result = $callback($group);
		} catch(\Throwable $error){
			$group->cancel(new CancelledError('The scope of the task group failed',0,$error));
			$group->wait();
			$group->close();
			throw $error;
		}
		try {
			$group->join();
		} finally {
			$group->close();
		}
		return $result;
	}
	public function spawn(callable $callback,mixed ...$arguments) : Task {
		if($this->closed){
			throw new ClosedError('The task group is closed');
		}
		$lock = $this->limit?->acquire(cancellation : $this->cancellation);
		$key = $this->next++;
		$task = Task::create($callback,$arguments,$this->cancellation,null,function(Task $task,? \Throwable $error,mixed $result) use($key,$lock) : void {
			$lock?->release();
			$this->settled($key,$error,$result);
		});
		if(in_array($task->getStatus(),array('pending','running'))){
			$this->tasks[$key] = $task;
		}
		return $task;
	}
	public function supervise(callable $callback,int $restarts = -1,float $backoff = 0.1,float $limit = 30,mixed ...$arguments) : Task {
		return $this->spawn(static function() use($callback,$restarts,$backoff,$limit,$arguments) : mixed {
			while(true){
				try {
					return call_user_func_array($callback,$arguments);
				} catch(\Throwable $error){
					if(Task::current()?->isCancelled() or $restarts === 0){
						throw $error;
					}
					$restarts = $restarts > 0 ? $restarts - 1 : $restarts;
					delay($backoff);
					$backoff = min($limit,$backoff * 2);
				}
			}
		});
	}
	public function wait() : void {
		while($this->tasks){
			$this->joiners->wait(ambient : false);
		}
	}
	public function join() : array {
		$this->wait();
		ksort($this->results);
		ksort($this->errors);
		if($this->policy === FailurePolicy::Ignore){
			return $this->results;
		} else if($this->policy === FailurePolicy::Collect){
			if($this->errors){
				throw new CompositeError($this->errors);
			}
		} else if(is_null($this->failure) === false){
			throw $this->failure;
		}
		if($this->cancellation->isRequested()){
			$this->cancellation->throwIfCancelled();
		}
		return $this->results;
	}
	public function shutdown(float $grace = 0) : void {
		$this->closed = true;
		if($this->tasks and $grace > 0){
			try {
				$this->joiners->wait($grace,ambient : false);
			} catch(TimeoutError){
			}
		}
		if($this->tasks){
			$this->cancel(new CancelledError('The task group is shutting down'));
			$this->wait();
		}
		$this->close();
	}
	public function cancel(? \Throwable $exception = null) : void {
		$this->cancellation->cancel($exception ?? new CancelledError('The task group was cancelled'));
	}
	public function close() : void {
		$this->closed = true;
		if(is_null($this->release) === false){
			call_user_func($this->release);
			$this->release = null;
		}
		if(is_null($this->timer) === false){
			Loop::cancel($this->timer);
			$this->timer = null;
		}
	}
	public function getCancellation() : Cancellation {
		return $this->cancellation;
	}
	public function getTasks() : array {
		return $this->tasks;
	}
	public function getResults() : array {
		return $this->results;
	}
	public function getErrors() : array {
		return $this->errors;
	}
	public function isCancelled() : bool {
		return $this->cancellation->isRequested();
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function count() : int {
		return count($this->tasks);
	}
	private function settled(int $key,? \Throwable $error,mixed $result) : void {
		unset($this->tasks[$key]);
		if(is_null($error)){
			$this->results[$key] = $result;
		} else {
			$this->errors[$key] = $error;
			if($this->cancellation->isRequested() === false){
				$this->failure ??= $error;
				if($this->policy === FailurePolicy::Cancel){
					$this->cancellation->cancel(new CancelledError('A sibling task failed',0,$error));
				}
			}
		}
		if(empty($this->tasks)){
			$this->joiners->wakeAll();
		}
	}
	public function __destruct(){
		$this->close();
	}
}

?>
<?php

declare(strict_types = 1);

namespace Tak\Asyncio;

use Tak\Asyncio\Promise\Future;

use Tak\Asyncio\Promise\FutureState;

use Tak\Asyncio\Errors\CancelledError;

use Swoole\ExitException;

readonly class Task extends Future {
	final public function __construct(FutureState $state,private TaskState $task){
		parent::__construct($state);
	}
	public static function run(callable $callback,mixed ...$arguments) : static {
		return static::create($callback,$arguments);
	}
	public static function create(callable $callback,array $arguments = array(),? Cancellation $cancellation = null,? string $name = null,? \Closure $settled = null) : static {
		$parent = TaskState::current();
		$link = $cancellation ?? $parent?->getCancellation();
		$own = new DeferredCancellation;
		$state = new FutureState;
		$info = new TaskState($own,$name,$parent);
		$task = new static($state,$info);
		if(is_null($link) === false){
			$id = $link->subscribe(static fn(? \Throwable $exception = null) : null => $own->cancel($exception));
			$info->release = static fn() : null => $link->unsubscribe($id);
		}
		TaskState::$alive++;
		Loop::queue(static function() use($task,$state,$info,$callback,$arguments,$settled) : void {
			TaskState::enter($task);
			$info->status = 'running';
			$error = null;
			$result = null;
			try {
				$info->cancellation->throwIfCancelled();
				$result = call_user_func_array($callback,$arguments);
				$info->status = 'done';
			} catch(\Throwable $error){
				$info->status = $info->cancellation->isRequested() ? 'cancelled' : 'failed';
			} finally {
				TaskState::leave();
				TaskState::$alive--;
				if(is_null($info->release) === false){
					call_user_func($info->release);
					$info->release = null;
				}
			}
			if(is_null($settled) === false){
				$settled($task,$error,$result);
			}
			is_null($error) ? $state->complete($result) : $state->error($error);
			if($error instanceof ExitException){
				throw $error;
			}
		});
		return $task;
	}
	public static function current() : ? Task {
		return TaskState::current();
	}
	public function await(? Cancellation $cancellation = null) : mixed {
		if(is_null($cancellation) or $this->isComplete()){
			return parent::await($cancellation);
		}
		$id = $cancellation->subscribe(fn(? \Throwable $exception = null) : null => $this->cancel($exception));
		try {
			return parent::await();
		} finally {
			$cancellation->unsubscribe($id);
		}
	}
	public function join() : void {
		if($this->state->isComplete === false){
			$suspension = Loop::getSuspension();
			$this->state->done(static function() use($suspension) : void {
				$suspension->resume();
			});
			$suspension->suspend();
		}
	}
	public function cancel(? \Throwable $exception = null) : void {
		$this->task->cancellation->cancel($exception ?? new CancelledError('The task was cancelled'));
	}
	public function getCancellation() : Cancellation {
		return $this->task->cancellation;
	}
	public function getId() : int {
		return $this->task->id;
	}
	public function getName() : ? string {
		return $this->task->name;
	}
	public function getParent() : ? Task {
		return $this->task->parent;
	}
	public function getStatus() : string {
		return $this->task->status;
	}
	public function getError() : ? \Throwable {
		return $this->state->error;
	}
	public function getResult() : mixed {
		return $this->state->result;
	}
	public function isFinished() : bool {
		return $this->state->isComplete;
	}
	public function isCancelled() : bool {
		return $this->task->cancellation->isRequested();
	}
}

?>
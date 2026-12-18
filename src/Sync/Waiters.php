<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TaskState;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

final class Waiters implements \Countable {
	private array $queue = array();
	private int $next = 0;

	public function wait(float $timeout = -1,? Cancellation $cancellation = null,mixed $payload = null,bool $ambient = true) : mixed {
		$cancellation = $ambient ? TaskState::cancellation($cancellation) : $cancellation;
		$cancellation?->throwIfCancelled();
		$suspension = Loop::getSuspension();
		$key = $this->next++;
		$this->queue[$key] = array($suspension,$payload);
		$timer = $timeout > 0 ? Loop::delay($timeout,function() use($key,$suspension) : void {
			if(array_key_exists($key,$this->queue)){
				unset($this->queue[$key]);
				$suspension->throw(new TimeoutError('Operation timed out'));
			}
		}) : null;
		$id = $cancellation?->subscribe(function(? \Throwable $exception = null) use($key,$suspension) : void {
			if(array_key_exists($key,$this->queue)){
				unset($this->queue[$key]);
				$suspension->throw(is_null($exception) ? new CancelledError('The operation was cancelled') : $exception);
			}
		});
		try {
			return $suspension->suspend();
		} finally {
			unset($this->queue[$key]);
			is_null($timer) || Loop::cancel($timer);
			$cancellation?->unsubscribe($id);
		}
	}
	public function wake(mixed $value = null) : bool {
		foreach($this->queue as $key => list($suspension)){
			unset($this->queue[$key]);
			$suspension->resume($value);
			return true;
		}
		return false;
	}
	public function wakeAll(mixed $value = null) : int {
		$queue = $this->queue;
		$this->queue = array();
		foreach($queue as list($suspension)){
			$suspension->resume($value);
		}
		return count($queue);
	}
	public function fail(\Throwable $error) : int {
		$queue = $this->queue;
		$this->queue = array();
		foreach($queue as list($suspension)){
			$suspension->throw($error);
		}
		return count($queue);
	}
	public function peek() : mixed {
		foreach($this->queue as list($suspension,$payload)){
			return $payload;
		}
		return null;
	}
	public function count() : int {
		return count($this->queue);
	}
}

?>
<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Promise;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TaskState;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Errors\CancelledError;

readonly class Future {
	public function __construct(protected FutureState $state){
	}
	public function await(? Cancellation $cancellation = null) : mixed {
		$state = $this->state;
		if($state->isComplete){
			if($state->error and is_null($state->catch) and $state->ignore === false){
				throw $state->error;
			}
			return $state->result;
		}
		$cancellation?->throwIfCancelled();
		$ambient = TaskState::$alive > 0 ? TaskState::current()?->getCancellation() : null;
		$ambient?->throwIfCancelled();
		$suspension = Loop::getSuspension();
		$key = $state->next++;
		$id = $cancellation?->subscribe(static function(? \Throwable $exception = null) use($state) : void {
			$state->error(is_null($exception) ? new CancelledError('Awaiting was cancelled') : $exception);
		});
		$link = $ambient?->subscribe(static function(? \Throwable $exception = null) use($state,$key,$suspension) : void {
			if(array_key_exists($key,$state->suspensions)){
				unset($state->suspensions[$key]);
				$suspension->throw(is_null($exception) ? new CancelledError('Awaiting was cancelled') : $exception);
			}
		});
		try {
			if($state->isComplete){
				return $this->await();
			}
			$state->suspensions[$key] = $suspension;
			return $suspension->suspend();
		} finally {
			unset($state->suspensions[$key]);
			$cancellation?->unsubscribe($id);
			$ambient?->unsubscribe($link);
		}
	}
	public function isComplete() : bool {
		return $this->state->isComplete;
	}
	public function ignore() : static {
		$this->state->ignore();
		return $this;
	}
	public function catch(callable $catch) : static {
		$this->state->catch($catch(...));
		return $this;
	}
	public function finally(callable $finally) : static {
		$this->state->finally($finally(...));
		return $this;
	}
	public function done(callable $callback) : static {
		$this->state->done($callback(...));
		return $this;
	}
}

?>
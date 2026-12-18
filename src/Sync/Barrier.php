<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Errors\ClosedError;

final class Barrier {
	private Waiters $waiters;
	private bool $broken = false;

	public function __construct(private readonly int $parties,private readonly ? \Closure $action = null){
		if($parties < 1){
			throw new \InvalidArgumentException('A barrier needs at least 1 party');
		}
		$this->waiters = new Waiters;
	}
	public function wait(float $timeout = -1,? Cancellation $cancellation = null) : int {
		if($this->broken){
			throw new ClosedError('The barrier is broken');
		}
		$index = count($this->waiters);
		if($index + 1 >= $this->parties){
			if(is_null($this->action) === false){
				try {
					call_user_func($this->action);
				} catch(\Throwable $error){
					$this->break();
					throw $error;
				}
			}
			$this->waiters->wakeAll(true);
			return $index;
		}
		try {
			$this->waiters->wait($timeout,$cancellation);
		} catch(ClosedError $error){
			throw $error;
		} catch(\Throwable $error){
			$this->break();
			throw $error;
		}
		return $index;
	}
	public function break() : void {
		$this->broken = true;
		$this->waiters->fail(new ClosedError('The barrier is broken'));
	}
	public function reset() : void {
		$this->waiters->fail(new ClosedError('The barrier was reset'));
		$this->broken = false;
	}
	public function isBroken() : bool {
		return $this->broken;
	}
	public function getParties() : int {
		return $this->parties;
	}
	public function getWaitingCount() : int {
		return count($this->waiters);
	}
}

?>
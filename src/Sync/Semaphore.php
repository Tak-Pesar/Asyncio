<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Cancellation;

class Semaphore {
	private Waiters $waiters;
	private int $available;

	public function __construct(private readonly int $permits = 1){
		if($permits < 1){
			throw new \InvalidArgumentException('The number of permits must be at least 1');
		}
		$this->waiters = new Waiters;
		$this->available = $permits;
	}
	public function acquire(float $timeout = -1,? Cancellation $cancellation = null) : Lock {
		if($this->available > 0 and count($this->waiters) === 0){
			$this->available--;
		} else {
			$this->waiters->wait($timeout,$cancellation);
		}
		return new Permit($this->release(...));
	}
	public function tryAcquire() : ? Lock {
		if($this->available > 0 and count($this->waiters) === 0){
			$this->available--;
			return new Permit($this->release(...));
		} else {
			return null;
		}
	}
	public function use(callable $callback,float $timeout = -1,? Cancellation $cancellation = null) : mixed {
		$lock = $this->acquire($timeout,$cancellation);
		try {
			return $callback();
		} finally {
			$lock->release();
		}
	}
	public function getAvailable() : int {
		return $this->available;
	}
	public function getPermits() : int {
		return $this->permits;
	}
	public function getWaitingCount() : int {
		return count($this->waiters);
	}
	private function release() : void {
		if($this->waiters->wake() === false){
			$this->available++;
		}
	}
}

?>
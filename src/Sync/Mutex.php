<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Cancellation;

class Mutex {
	private Semaphore $semaphore;

	public function __construct(int $locks = 1){
		$this->semaphore = new Semaphore(max($locks,1));
	}
	public function acquire(float $timeout = -1,? Cancellation $cancellation = null) : object {
		return $this->semaphore->acquire($timeout,$cancellation);
	}
	public function tryAcquire() : ? object {
		return $this->semaphore->tryAcquire();
	}
	public function synchronized(callable $callback,float $timeout = -1,? Cancellation $cancellation = null) : mixed {
		return $this->semaphore->use($callback,$timeout,$cancellation);
	}
	public function isLocked() : bool {
		return $this->semaphore->getAvailable() === 0;
	}
	public function getWaitingCount() : int {
		return $this->semaphore->getWaitingCount();
	}
}

?>
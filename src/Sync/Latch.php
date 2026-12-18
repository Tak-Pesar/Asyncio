<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Cancellation;

final class Latch {
	private Waiters $waiters;

	public function __construct(private int $count){
		if($count < 0){
			throw new \InvalidArgumentException('The count of a latch can not be negative');
		}
		$this->waiters = new Waiters;
	}
	public function countDown(int $by = 1) : void {
		if($this->count > 0){
			$this->count = max(0,$this->count - max($by,1));
			if($this->count === 0){
				$this->waiters->wakeAll();
			}
		}
	}
	public function wait(float $timeout = -1,? Cancellation $cancellation = null) : void {
		if($this->count > 0){
			$this->waiters->wait($timeout,$cancellation);
		}
	}
	public function getCount() : int {
		return $this->count;
	}
}

?>
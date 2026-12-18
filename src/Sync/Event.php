<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Cancellation;

final class Event {
	private Waiters $waiters;
	private bool $set = false;

	public function __construct(){
		$this->waiters = new Waiters;
	}
	public function set() : void {
		if($this->set === false){
			$this->set = true;
			$this->waiters->wakeAll();
		}
	}
	public function clear() : void {
		$this->set = false;
	}
	public function isSet() : bool {
		return $this->set;
	}
	public function wait(float $timeout = -1,? Cancellation $cancellation = null) : void {
		if($this->set === false){
			$this->waiters->wait($timeout,$cancellation);
		}
	}
	public function getWaitingCount() : int {
		return count($this->waiters);
	}
}

?>
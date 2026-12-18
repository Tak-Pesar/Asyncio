<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Cancellation;

final class Channel extends Queue {
	public function __construct(int $capacity = 0){
		parent::__construct($capacity);
		$this->limit = max($capacity,0);
	}
	public function send(mixed $item,float $timeout = -1,? Cancellation $cancellation = null) : void {
		$this->push($item,$timeout,$cancellation);
	}
	public function receive(float $timeout = -1,? Cancellation $cancellation = null) : mixed {
		return $this->pop($timeout,$cancellation);
	}
	public function getCapacity() : int {
		return $this->limit;
	}
}

?>
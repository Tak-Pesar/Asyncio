<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Errors\ClosedError;

class Pipe {
	private Queue $queue;

	public function __construct(private readonly int $capacity = -1){
		$this->queue = new Queue($capacity);
	}
	public function push(mixed $data,float $timeout = -1) : void {
		try {
			$this->queue->push($data,$timeout);
		} catch(ClosedError $error){
			throw new \RuntimeException('Cannot push to a closed channel',0,$error);
		}
	}
	public function pop(float $timeout = -1) : mixed {
		try {
			return $this->queue->pop($timeout);
		} catch(ClosedError){
			return null;
		}
	}
	public function close() : void {
		$this->queue->close();
	}
	public function isClosed() : bool {
		return $this->queue->isClosed();
	}
	public function count() : int {
		return count($this->queue);
	}
}

?>
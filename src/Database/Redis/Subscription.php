<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\Redis;

use Tak\Asyncio\Sync\Pipe;

use IteratorAggregate;

use Generator;

final class Subscription implements IteratorAggregate {
	private Pipe $pipe;
	private bool $active = true;

	public function __construct(public readonly string $kind,public readonly array $channels,private ? \Closure $cancel,int $capacity = 1024){
		$this->pipe = new Pipe($capacity);
	}
	public function receive(float $timeout = -1) : ? array {
		if($this->active === false){
			return null;
		}
		$message = $this->pipe->pop($timeout);
		return is_array($message) ? $message : null;
	}
	public function deliver(array $message) : void {
		if($this->active){
			try {
				$this->pipe->push($message);
			} catch(\RuntimeException){
			}
		}
	}
	public function isActive() : bool {
		return $this->active;
	}
	public function unsubscribe() : void {
		$cancel = $this->cancel;
		$this->cancel = null;
		$this->stop();
		if(is_null($cancel) === false){
			$cancel($this);
		}
	}
	public function stop() : void {
		if($this->active){
			$this->active = false;
			$this->pipe->close();
		}
	}
	public function getIterator() : Generator {
		while(is_null($message = $this->receive()) === false){
			yield $message;
		}
	}
}

?>
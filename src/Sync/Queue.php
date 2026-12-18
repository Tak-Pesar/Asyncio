<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Errors\ClosedError;

use IteratorAggregate;

use SplQueue;

class Queue implements IteratorAggregate , \Countable {
	protected SplQueue $buffer;
	protected Waiters $consumers;
	protected Waiters $producers;
	protected int $limit;
	protected bool $closed = false;
	protected ? \Throwable $failure = null;

	public function __construct(int $capacity = 0){
		$this->buffer = new SplQueue;
		$this->consumers = new Waiters;
		$this->producers = new Waiters;
		$this->limit = $capacity > 0 ? $capacity : PHP_INT_MAX;
	}
	public function push(mixed $item,float $timeout = -1,? Cancellation $cancellation = null) : void {
		if($this->closed){
			throw $this->failure ?? new ClosedError('Cannot push to a closed queue');
		} else if($this->tryPush($item) === false){
			$box = new \stdClass;
			$box->item = $item;
			$box->taken = false;
			try {
				$this->producers->wait($timeout,$cancellation,$box);
			} catch(\Throwable $error){
				if($box->taken === false){
					throw $error;
				}
			}
		}
	}
	public function tryPush(mixed $item) : bool {
		if($this->closed){
			throw $this->failure ?? new ClosedError('Cannot push to a closed queue');
		} else if(count($this->consumers) > 0){
			$box = new \stdClass;
			$box->item = $item;
			return $this->consumers->wake($box);
		} else if($this->buffer->count() < $this->limit){
			$this->buffer->enqueue($item);
			return true;
		} else {
			return false;
		}
	}
	public function pop(float $timeout = -1,? Cancellation $cancellation = null) : mixed {
		if($this->tryPop($item)){
			return $item;
		} else if($this->closed){
			throw $this->failure ?? new ClosedError('The queue is closed');
		} else {
			$box = $this->consumers->wait($timeout,$cancellation);
			if($box instanceof \stdClass){
				return $box->item;
			} else {
				throw $this->failure ?? new ClosedError('The queue is closed');
			}
		}
	}
	public function tryPop(mixed & $item = null) : bool {
		if($this->buffer->isEmpty() === false){
			$item = $this->buffer->dequeue();
			$box = $this->producers->peek();
			if($box instanceof \stdClass){
				$box->taken = true;
				$this->buffer->enqueue($box->item);
				$this->producers->wake();
			}
			return true;
		} else {
			$box = $this->producers->peek();
			if($box instanceof \stdClass){
				$box->taken = true;
				$item = $box->item;
				$this->producers->wake();
				return true;
			} else {
				return false;
			}
		}
	}
	public function close(? \Throwable $error = null) : void {
		if($this->closed === false){
			$this->closed = true;
			$this->failure = $error;
			$this->consumers->wakeAll();
			$this->producers->fail($error ?? new ClosedError('The queue was closed'));
		}
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function isEmpty() : bool {
		return $this->buffer->isEmpty();
	}
	public function isFull() : bool {
		return $this->buffer->count() >= $this->limit;
	}
	public function count() : int {
		return $this->buffer->count();
	}
	public function getCapacity() : int {
		return $this->limit === PHP_INT_MAX ? 0 : $this->limit;
	}
	public function getConsumerCount() : int {
		return count($this->consumers);
	}
	public function getProducerCount() : int {
		return count($this->producers);
	}
	public function getIterator() : \Generator {
		while(true){
			try {
				$item = $this->pop();
			} catch(ClosedError $error){
				if($this->failure === $error){
					throw $error;
				}
				return;
			}
			yield $item;
		}
	}
}

?>
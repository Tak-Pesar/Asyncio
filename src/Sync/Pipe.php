<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TimeoutCancellation;

use Swoole\Coroutine\Channel;

use SplQueue;

class Pipe {
	private ? SplQueue $buffer = null;
	private array $consumers = array();
	private array $producers = array();
	private int $waiters = 0;
	private ? Channel $channel = null;
	private bool $closed = false;

	public function __construct(private readonly int $capacity = -1){
		switch(Loop::name()){
			case 'Swoole':
				$this->channel = new Channel($capacity > 0 ? $capacity : 1);
				break;
			case 'Revolt':
				$this->buffer = new SplQueue();
				break;
		}
	}
	public function push(mixed $data,float $timeout = -1) : void {
		if($this->closed){
			throw new \RuntimeException('Cannot push to a closed channel');
		}
		switch(Loop::name()){
			case 'Swoole':
				if($this->channel->push($data,$timeout) === false and $this->channel->errCode === SWOOLE_CHANNEL_TIMEOUT){
					throw new \Error('Operation timed out');
				}
				break;
			case 'Revolt':
				while(true){
					if($this->consumers){
						$key = array_key_first($this->consumers);
						$suspension = $this->consumers[$key];
						unset($this->consumers[$key]);
						Loop::queue($suspension->resume(...),$data);
						break;
					} else if($this->capacity <= 0 or $this->buffer->count() < $this->capacity){
						$this->buffer->enqueue($data);
						break;
					} else {
						$cancellation = $timeout > 0 ? new TimeoutCancellation($timeout) : null;
						$cancellation?->throwIfCancelled();
						$suspension = Loop::getSuspension();
						$cancel = $cancellation?->subscribe(static function(? \Throwable $exception) use($suspension) : void {
							$suspension->throw(is_null($exception) ? new \LogicException('Awaiting was cancelled') : $exception);
						});
						$key = $this->waiters++;
						$this->producers[$key] = $suspension;
						try {
							$suspension->suspend();
						} finally {
							unset($this->producers[$key]);
							$cancellation?->unsubscribe($cancel);
						}
						if($this->closed){
							throw new \RuntimeException('Cannot push to a closed channel');
						}
					}
				}
				break;
		}
	}
	public function pop(float $timeout = -1) : mixed {
		switch(Loop::name()){
			case 'Swoole':
				$data = $this->channel->pop($timeout);
				if($data === false and $this->channel->errCode === SWOOLE_CHANNEL_TIMEOUT){
					throw new \Error('Operation timed out');
				}
				return $data;
			case 'Revolt':
				if($this->buffer->isEmpty() === false){
					$data = $this->buffer->dequeue();
					if($this->producers){
						$key = array_key_first($this->producers);
						$suspension = $this->producers[$key];
						unset($this->producers[$key]);
						Loop::queue($suspension->resume(...));
					}
					return $data;
				}
				if($this->closed){
					return null;
				}
				$cancellation = $timeout > 0 ? new TimeoutCancellation($timeout) : null;
				$cancellation?->throwIfCancelled();
				$suspension = Loop::getSuspension();
				$cancel = $cancellation?->subscribe(static function(? \Throwable $exception) use($suspension) : void {
					$suspension->throw(is_null($exception) ? new \LogicException('Awaiting was cancelled') : $exception);
				});
				$key = $this->waiters++;
				$this->consumers[$key] = $suspension;
				try {
					return $suspension->suspend();
				} finally {
					unset($this->consumers[$key]);
					$cancellation?->unsubscribe($cancel);
				}
		}
	}
	public function close() : void {
		$this->closed = true;
		switch(Loop::name()){
			case 'Swoole':
				$this->channel->close();
				break;
			case 'Revolt':
				$waiters = array_merge($this->consumers,$this->producers);
				$this->consumers = array();
				$this->producers = array();
				foreach($waiters as $suspension){
					$suspension->resume();
				}
				break;
		}
	}
}

?>
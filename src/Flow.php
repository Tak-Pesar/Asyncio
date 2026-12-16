<?php

declare(strict_types = 1);

namespace Tak\Asyncio;

use Tak\Asyncio\Sync\Queue;

use Tak\Asyncio\Sync\Channel;

use Tak\Asyncio\Sync\Semaphore;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\DisposedError;

use IteratorAggregate;

final class Flow implements IteratorAggregate {
	private ? Channel $channel = null;
	private ? Task $producer = null;
	private ? DeferredCancellation $scope = null;
	private mixed $current = null;
	private int $position = -1;
	private bool $disposed = false;
	private bool $finished = false;

	private function __construct(private ? \Closure $source,private readonly int $buffer = 0){
	}
	public static function generate(callable $producer,int $buffer = 0) : self {
		return new self($producer(...),$buffer);
	}
	public static function from(iterable $source,int $buffer = 0) : self {
		return new self(static function(\Closure $emit) use($source) : void {
			foreach($source as $value){
				$emit($value);
			}
		},$buffer);
	}
	public static function merge(iterable ...$sources) : self {
		return new self(static function(\Closure $emit) use($sources) : void {
			TaskGroup::scope(static function(TaskGroup $group) use($sources,$emit) : void {
				foreach($sources as $source){
					$group->spawn(static function() use($source,$emit) : void {
						foreach($source as $value){
							$emit($value);
						}
					});
				}
			});
		});
	}
	public static function interval(float $seconds,int $count = -1) : self {
		return new self(static function(\Closure $emit) use($seconds,$count) : void {
			for($tick = 0;$count < 0 or $tick < $count;$tick++){
				delay($seconds);
				$emit($tick);
			}
		});
	}
	public function map(callable $callback,int $concurrency = 1) : self {
		if($concurrency <= 1){
			return new self(function(\Closure $emit) use($callback) : void {
				foreach($this as $value){
					$emit($callback($value));
				}
			});
		}
		return new self(function(\Closure $emit) use($callback,$concurrency) : void {
			$pending = new Queue($concurrency);
			$limit = new Semaphore($concurrency);
			TaskGroup::scope(function(TaskGroup $group) use($callback,$pending,$limit,$emit) : void {
				$group->spawn(function() use($group,$callback,$pending,$limit) : void {
					try {
						foreach($this as $value){
							$lock = $limit->acquire();
							$pending->push($group->spawn(static function() use($callback,$value,$lock) : mixed {
								try {
									return $callback($value);
								} finally {
									$lock->release();
								}
							}));
						}
						$pending->close();
					} catch(\Throwable $error){
						$pending->close($error);
						throw $error;
					}
				});
				foreach($pending as $task){
					$emit($task->await());
				}
			});
		});
	}
	public function filter(callable $predicate) : self {
		return new self(function(\Closure $emit) use($predicate) : void {
			foreach($this as $value){
				if($predicate($value)){
					$emit($value);
				}
			}
		});
	}
	public function tap(callable $callback) : self {
		return new self(function(\Closure $emit) use($callback) : void {
			foreach($this as $value){
				$callback($value);
				$emit($value);
			}
		});
	}
	public function take(int $count) : self {
		return new self(function(\Closure $emit) use($count) : void {
			if($count > 0){
				foreach($this as $value){
					$emit($value);
					if(--$count <= 0){
						break;
					}
				}
			}
		});
	}
	public function skip(int $count) : self {
		return new self(function(\Closure $emit) use($count) : void {
			foreach($this as $value){
				if($count-- <= 0){
					$emit($value);
				}
			}
		});
	}
	public function chunk(int $size) : self {
		return new self(function(\Closure $emit) use($size) : void {
			$chunk = array();
			foreach($this as $value){
				$chunk []= $value;
				if(count($chunk) >= max($size,1)){
					$emit($chunk);
					$chunk = array();
				}
			}
			if($chunk){
				$emit($chunk);
			}
		});
	}
	public function buffer(int $size) : self {
		return new self(function(\Closure $emit) : void {
			foreach($this as $value){
				$emit($value);
			}
		},$size);
	}
	public function continue(float $timeout = -1,? Cancellation $cancellation = null) : bool {
		if($this->disposed or $this->finished){
			return false;
		}
		if(is_null($this->channel)){
			$this->start();
		}
		try {
			$this->current = $this->channel->receive($timeout,$cancellation);
			$this->position++;
			return true;
		} catch(ClosedError){
			$this->finished = true;
			$this->current = null;
			$this->dispose();
			return false;
		} catch(\Throwable $error){
			if($this->channel->isClosed()){
				$this->finished = true;
				$this->current = null;
				$this->dispose();
			}
			throw $error;
		}
	}
	public function getCurrent() : mixed {
		return $this->current;
	}
	public function getPosition() : int {
		return $this->position;
	}
	public function getIterator() : \Generator {
		try {
			while($this->continue()){
				yield $this->position => $this->current;
			}
		} finally {
			$this->dispose();
		}
	}
	public function toArray() : array {
		$values = array();
		foreach($this as $value){
			$values []= $value;
		}
		return $values;
	}
	public function each(callable $callback) : void {
		foreach($this as $position => $value){
			$callback($value,$position);
		}
	}
	public function reduce(callable $callback,mixed $initial = null) : mixed {
		foreach($this as $value){
			$initial = $callback($initial,$value);
		}
		return $initial;
	}
	public function first() : mixed {
		foreach($this as $value){
			return $value;
		}
		return null;
	}
	public function isDisposed() : bool {
		return $this->disposed;
	}
	public function dispose() : void {
		if($this->disposed === false){
			$this->disposed = true;
			$this->source = null;
			$this->scope?->cancel(new DisposedError('The flow was disposed'));
			$this->channel?->close();
			$this->producer?->ignore();
		}
	}
	private function start() : void {
		$this->channel = $channel = new Channel($this->buffer);
		$this->scope = new DeferredCancellation;
		$source = $this->source;
		$this->source = null;
		$this->producer = Task::create(static function() use($channel,$source) : void {
			try {
				$source(static function(mixed $value) use($channel) : void {
					$channel->send($value);
				});
				$channel->close();
			} catch(\Throwable $error){
				$channel->close($error);
				throw $error;
			}
		},array(),$this->scope);
	}
	public function __destruct(){
		$this->dispose();
	}
}

?>
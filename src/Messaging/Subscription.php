<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Sync\Queue;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use function Tak\Asyncio\async;

final class Subscription implements \IteratorAggregate , \Countable {
	private Queue $queue;
	private bool $active = true;
	private int $received = 0;
	private int $delivered = 0;
	private int $dropped = 0;
	private int $failed = 0;

	public function __construct(public readonly string $topic,private int $capacity = 1024,private bool $drop = false,private ? \Closure $canceller = null,public readonly int | string | null $id = null,public array $state = array()){
		$this->queue = new Queue(max(1,$capacity));
	}
	public function push(Message $message) : bool {
		if($this->active === false){
			return false;
		}
		$this->received++;
		try {
			if($this->drop){
				if($this->queue->tryPush($message) === false){
					$this->dropped++;
					return false;
				}
			} else {
				$this->queue->push($message,-1,null);
			}
			return true;
		} catch(\Throwable){
			return false;
		}
	}
	public function receive(float $timeout = 0,? Cancellation $cancellation = null) : ? Message {
		try {
			$message = $this->queue->pop($timeout > 0 ? $timeout : -1,$cancellation);
			$this->delivered++;
			return $message;
		} catch(ClosedError){
			return null;
		}
	}
	public function tryReceive() : ? Message {
		if($this->queue->tryPop($message)){
			$this->delivered++;
			return $message;
		}
		return null;
	}
	public function fetch(int $count,float $timeout = 1) : array {
		$messages = array();
		$deadline = microtime(true) + $timeout;
		while(count($messages) < $count){
			$message = $this->tryReceive();
			if(is_null($message)){
				$remaining = $deadline - microtime(true);
				if($remaining <= 0 or $this->queue->isClosed()){
					break;
				}
				try {
					$message = $this->receive($remaining);
				} catch(TimeoutError){
					break;
				}
				if(is_null($message)){
					break;
				}
			}
			$messages []= $message;
		}
		return $messages;
	}
	public function clear() : int {
		$count = 0;
		while($this->queue->tryPop($message)){
			$count++;
		}
		return $count;
	}
	public function getIterator() : \Generator {
		while(is_null($message = $this->receive()) === false){
			yield $message;
		}
	}
	public function consume(callable $handler,int $concurrency = 1,? \Closure $failed = null) : static {
		for($i = 0;$i < max(1,$concurrency);$i++){
			async(function() use($handler,$failed) : void {
				while(is_null($message = $this->receive()) === false){
					try {
						$handler($message,$this);
					} catch(\Throwable $error){
						$this->failed++;
						try {
							is_null($failed) || $failed($error,$message);
						} catch(\Throwable){
						}
					}
				}
			})->ignore();
		}
		return $this;
	}
	public function cancel() : void {
		if($this->active){
			$canceller = $this->canceller;
			$this->close();
			is_null($canceller) || $canceller($this);
		}
	}
	public function unsubscribe() : void {
		$this->cancel();
	}
	public function close(? \Throwable $error = null) : void {
		if($this->active){
			$this->active = false;
			$this->canceller = null;
			$this->queue->close($error);
		}
	}
	public function isActive() : bool {
		return $this->active;
	}
	public function count() : int {
		return count($this->queue);
	}
	public function getStats() : array {
		return array('topic'=>$this->topic,'active'=>$this->active,'received'=>$this->received,'delivered'=>$this->delivered,'dropped'=>$this->dropped,'failed'=>$this->failed,'pending'=>count($this->queue));
	}
}

?>
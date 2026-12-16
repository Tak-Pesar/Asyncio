<?php

declare(strict_types = 1);

namespace Tak\Asyncio;

use Tak\Asyncio\Errors\TimeoutError;

final class TimeoutCancellation extends Cancellable implements Cancellation {
	protected readonly string $id;
	private array $subscribers = array();

	public function __construct(float $timeout){
		$reference = \WeakReference::create($this);
		$this->id = Loop::delay($timeout,static fn() : null => $reference->get()?->cancel(new TimeoutError('Operation timed out')));
		Loop::unreference($this->id);
	}
	public function subscribe(callable $callback) : string {
		$id = parent::subscribe($callback);
		if($this->isRequested() === false){
			$this->subscribers[$id] = true;
			Loop::reference($this->id);
		}
		return $id;
	}
	public function unsubscribe(string $id) : void {
		parent::unsubscribe($id);
		unset($this->subscribers[$id]);
		if(empty($this->subscribers) and $this->isRequested() === false){
			Loop::unreference($this->id);
		}
	}
	public function __destruct(){
		Loop::cancel($this->id);
	}
}

?>
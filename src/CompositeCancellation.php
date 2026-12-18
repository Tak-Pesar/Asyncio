<?php

declare(strict_types = 1);

namespace Tak\Asyncio;

final class CompositeCancellation extends Cancellable implements Cancellation {
	private array $links = array();

	public function __construct(Cancellation ...$cancellations){
		$reference = \WeakReference::create($this);
		foreach($cancellations as $cancellation){
			$this->links []= array($cancellation,$cancellation->subscribe(static fn(? \Throwable $exception = null) : null => $reference->get()?->cancel($exception)));
		}
	}
	public function __destruct(){
		foreach($this->links as list($cancellation,$id)){
			$cancellation->unsubscribe($id);
		}
	}
}

?>
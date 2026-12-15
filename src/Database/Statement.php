<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Cancellation;

final class Statement {
	private bool $closed = false;

	public function __construct(public readonly string $query,private ? \Closure $execute,private ? \Closure $stream,private ? \Closure $close = null){
	}
	public function execute(array $parameters = array(),? Cancellation $cancellation = null) : Result {
		$this->closed and throw new \LogicException('The statement is closed');
		return call_user_func($this->execute,$parameters,$cancellation);
	}
	public function stream(array $parameters = array(),? Cancellation $cancellation = null) : Cursor {
		$this->closed and throw new \LogicException('The statement is closed');
		return call_user_func($this->stream,$parameters,$cancellation);
	}
	public function getQuery() : string {
		return $this->query;
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function close() : void {
		if($this->closed === false){
			$this->closed = true;
			$close = $this->close;
			$this->execute = null;
			$this->stream = null;
			$this->close = null;
			if(is_null($close) === false){
				$close();
			}
		}
	}
}

?>
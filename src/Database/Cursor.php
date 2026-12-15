<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Loop;

use Iterator;

final class Cursor implements Iterator {
	private mixed $current = null;
	private int $index = -1;
	private bool $closed = false;

	public function __construct(private ? \Closure $fetch,private ? \Closure $close = null,public readonly array $columns = array()){
	}
	public function fetch() : mixed {
		if($this->closed){
			return null;
		}
		try {
			$item = call_user_func($this->fetch);
		} catch(\Throwable $error){
			$this->finish(false);
			throw $error;
		}
		if(is_null($item)){
			$this->finish(true);
		}
		return $item;
	}
	public function all() : array {
		$items = array();
		while(is_null($item = $this->fetch()) === false){
			$items []= $item;
		}
		return $items;
	}
	public function close() : void {
		$this->finish(false);
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	private function finish(bool $exhausted) : void {
		if($this->closed === false){
			$this->closed = true;
			$close = $this->close;
			$this->fetch = null;
			$this->close = null;
			$this->current = null;
			if(is_null($close) === false){
				$close($exhausted);
			}
		}
	}
	public function current() : mixed {
		return $this->current;
	}
	public function key() : int {
		return $this->index;
	}
	public function next() : void {
		$this->current = $this->fetch();
		$this->index++;
	}
	public function rewind() : void {
		if($this->index < 0){
			$this->next();
		}
	}
	public function valid() : bool {
		return is_null($this->current) === false;
	}
	public function __destruct(){
		if($this->closed === false){
			$this->closed = true;
			if(is_null($this->close) === false){
				Loop::queue($this->close,false);
			}
		}
	}
}

?>
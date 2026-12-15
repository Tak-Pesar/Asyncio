<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use IteratorAggregate;

use ArrayIterator;

use Countable;

final class Result implements IteratorAggregate , Countable {
	private int $pointer = 0;

	public function __construct(
		public readonly array $rows = array(),
		public readonly array $columns = array(),
		public readonly int $affectedRows = 0,
		public readonly int | string | null $insertId = null,
		public readonly ? string $info = null,
		public ? Result $next = null
	){
	}
	public function fetch() : ? array {
		return $this->rows[$this->pointer++] ?? null;
	}
	public function first() : ? array {
		return $this->rows[0] ?? null;
	}
	public function all() : array {
		return $this->rows;
	}
	public function column(int | string $column = 0) : array {
		return array_map(static fn(array $row) : mixed => is_int($column) ? array_values($row)[$column] ?? null : $row[$column] ?? null,$this->rows);
	}
	public function value(int | string $column = 0) : mixed {
		$row = $this->first();
		if(is_null($row)){
			return null;
		} else {
			return is_int($column) ? array_values($row)[$column] ?? null : $row[$column] ?? null;
		}
	}
	public function rewind() : void {
		$this->pointer = 0;
	}
	public function nextResult() : ? Result {
		return $this->next;
	}
	public function getIterator() : ArrayIterator {
		return new ArrayIterator($this->rows);
	}
	public function count() : int {
		return count($this->rows);
	}
}

?>
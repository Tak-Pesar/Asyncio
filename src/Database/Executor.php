<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Cancellation;

interface Executor {
	public function query(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Result;

	public function stream(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Cursor;

	public function prepare(string $sql,? Cancellation $cancellation = null) : Statement;

	public function begin(? string $isolation = null,? Cancellation $cancellation = null) : Transaction;
}

?>
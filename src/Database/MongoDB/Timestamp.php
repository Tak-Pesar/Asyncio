<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\MongoDB;

final class Timestamp {
	public function __construct(public readonly int $increment,public readonly int $seconds){
	}
}

?>
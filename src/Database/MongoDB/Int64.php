<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\MongoDB;

use Stringable;

final class Int64 implements Stringable {
	public function __construct(public readonly int $value){
	}
	public function __toString() : string {
		return strval($this->value);
	}
}

?>
<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\MongoDB;

final class Decimal128 {
	public function __construct(public readonly string $bytes){
		if(strlen($this->bytes) !== 16){
			throw new \InvalidArgumentException('Decimal128 needs 16 bytes !');
		}
	}
}

?>
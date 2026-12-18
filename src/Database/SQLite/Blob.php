<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\SQLite;

use Stringable;

final class Blob implements Stringable {
	public function __construct(public readonly string $data){
	}
	public function __toString() : string {
		return $this->data;
	}
}

?>
<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\MongoDB;

use Stringable;

final class Code implements Stringable {
	public function __construct(public readonly string $code,public readonly ? array $scope = null){
	}
	public function __toString() : string {
		return $this->code;
	}
}

?>
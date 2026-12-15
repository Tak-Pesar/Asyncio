<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\Redis;

final class Push {
	public function __construct(public readonly array $data){
	}
}

?>